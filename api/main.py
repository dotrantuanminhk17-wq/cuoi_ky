import json
import uuid
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
from kafka import KafkaProducer
from redis import Redis

app = FastAPI(title="Hệ Thống Đặt Vé Concert Chịu Tải Cao")

# Cấu hình thư mục chứa giao diện HTML
import os

# Dòng mới thay thế:
current_dir = os.path.dirname(os.path.realpath(__file__))
templates = Jinja2Templates(directory=os.path.join(current_dir, "templates"))

# Cấu hình CORS để giao diện Web gọi API không bị lỗi block
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Kết nối đến Kafka và Redis local bằng localhost
try:
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    redis_client = Redis(host='localhost', port=6379, decode_responses=True)
except Exception as e:
    print(f"⚠️ Cảnh báo kết nối hạ tầng: {e}")

# Định nghĩa dữ liệu client gửi lên đặt vé (Cũ)
class TicketRequest(BaseModel):
    user_id: str
    concert_id: int

# Định nghĩa dữ liệu nạp vé (Mới cho Web Admin)
class AdminSetupRequest(BaseModel):
    concert_id: int
    quota: int

# =======================================================
# 🌐 GIAO DIỆN WEB ADMIN (Sử dụng Request, HTMLResponse, Jinja2Templates)
# =======================================================

#  ĐOẠN CODE MỚI ĐÃ SỬA:
@app.get("/admin", response_class=HTMLResponse)
def get_admin_page(request: Request):
    # Trả về trang giao diện điều khiển nạp vé
    return templates.TemplateResponse(request=request, name="admin.html")

@app.get("/api/admin/get-quota/{concert_id}")
def get_current_quota(concert_id: int):
    # Lấy số lượng vé hiện tại từ đúng cấu trúc key "concert:X:quota"
    quota = redis_client.get(f"concert:{concert_id}:quota")
    if quota is None:
        return {"concert_id": concert_id, "quota": "Chưa khởi tạo (0)"}
    return {"concert_id": concert_id, "quota": int(quota)}

@app.post("/api/admin/setup-concert")
def setup_concert_quota(data: AdminSetupRequest):
    try:
        # Nạp trực tiếp số vé vào key Redis chuẩn mà Spark đang đọc
        redis_client.set(f"concert:{data.concert_id}:quota", data.quota)
        return {"status": "success", "message": f"Đã đặt {data.quota} vé cho concert {data.concert_id}"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Lỗi Redis: {str(e)}")

# =======================================================
# 🎫 CÁC API HỆ THỐNG CŨ (GIỮ NGUYÊN)
# =======================================================

@app.post("/api/buy-ticket")
def buy_ticket(request: TicketRequest):
    request_id = str(uuid.uuid4())
    payload = {
        "request_id": request_id,
        "user_id": request.user_id,
        "concert_id": request.concert_id
    }
    try:
        # 1. Đẩy yêu cầu vào hàng đợi Kafka ticket_requests
        producer.send('ticket_requests', payload)
        producer.flush()
        
        # 2. Đặt trạng thái ban đầu trong Redis là pending (đang xử lý)
        redis_client.set(f"request:{request_id}:status", "pending")
        
        return {"status": "pending", "request_id": request_id, "message": "Yêu cầu đặt vé đã được ghi nhận!"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Lỗi hệ thống: {str(e)}")

@app.get("/api/ticket-status/{request_id}")
def get_status(request_id: str):
    status = redis_client.get(f"request:{request_id}:status")
    if not status:
        raise HTTPException(status_code=404, detail="Không tìm thấy mã yêu cầu!")
    return {"request_id": request_id, "status": status}