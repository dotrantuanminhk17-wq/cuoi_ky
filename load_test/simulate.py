import asyncio
import aiohttp
import random
import time

# --- CẤU HÌNH BÀI TEST CHUẨN THEO MAIN.PY ---
BASE_URL = "http://127.0.0.1:8000"  
URL = f"{BASE_URL}/api/buy-ticket"  # Đã sửa thành đúng API mua vé của bạn

# Danh sách ID concert chạy thử nghiệm (Nhớ nạp vé trước trên trang /admin)
CONCERT_IDS = [1, 2, 3] 
NUM_REQUESTS = 500000
CONCURRENCY =400# Giữ mức 2000 để chạy an toàn trên Windows không bị nghẽn port máy khách

success_count = 0
fail_count = 0

async def buy_ticket_worker(session, worker_id, semaphore):
    global success_count, fail_count
    
    # URL chuẩn gọi tới API mua vé của bạn
    url = f"{BASE_URL}/api/buy-ticket"  
    
    # Định nghĩa cấu hình đúng định dạng dữ liệu TicketRequest (user_id: str, concert_id: int)
    payload = {
        "user_id": f"USER_{worker_id}_{random.randint(1000, 9999)}",
        "concert_id": 1  # Gửi đến concert ID số 1 (Nhớ nạp vé ở trang /admin trước nhé!)
    }
    
    async with semaphore:
        try:
            # Gửi dữ liệu bằng json=payload (Request Body) để FastAPI đọc được Pydantic
            async with session.post(url, json=payload, timeout=10) as response:
                if response.status in [200, 201]:
                    success_count += 1
                else:
                    fail_count += 1
        except Exception:
            fail_count += 1

async def main():
    print(f"🚀 [STRESS TEST] Đang chuẩn bị xả {NUM_REQUESTS} requests vào hệ thống mua vé...")
    print(f"🔥 Mức tải đồng thời thực tế (Concurrency): {CONCURRENCY}\n")
    
    start_time = time.time()
    semaphore = asyncio.Semaphore(CONCURRENCY)
    
    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
        
        # Tạo danh sách các task giả lập lượt mua
        tasks = [buy_ticket_worker(session, i, semaphore) for i in range(NUM_REQUESTS)]
        
        # Chạy đồng thời và chia nhỏ tiến trình để in log báo cáo cho scannable
        for chunk in range(0, len(tasks), 10000):
            await asyncio.gather(*tasks[chunk:chunk+10000])
            elapsed = time.time() - start_time
            print(f"📊 Tiến độ: {chunk + 10000}/{NUM_REQUESTS} requests | ✅ Thành công: {success_count} | ❌ Thất bại: {fail_count} | ⏱️ Thời gian: {elapsed:.2f}s")

    end_time = time.time()
    total_time = end_time - start_time
    rps = NUM_REQUESTS / total_time if total_time > 0 else 0
    
    print("\n" + "="*50)
    print("🏁 KẾT QUẢ KIỂM TRA CHỊU TẢI (STRESS TEST)")
    print("="*50)
    print(f"⏱️ Tổng thời gian thực hiện: {total_time:.2f} giây")
    print(f"⚡ Tốc độ xử lý thực tế (RPS): {rps:.2f} requests/giây")
    print(f"✅ Tổng kết nối thành công: {success_count}")
    print(f"❌ Tổng kết nối thất bại: {fail_count}")
    print("="*50)

if __name__ == "__main__":
    asyncio.run(main())