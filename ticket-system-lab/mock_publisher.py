import json
import time
from kafka import KafkaProducer

# Kết nối tới Kafka Broker đang chạy trong Docker
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("🎟️  Bắt đầu giả lập gửi request Mua Vé vào Kafka...")

# Giả lập 5 khách hàng mua vé cách nhau 1 giây
for i in range(1, 6):
    data = {
        "user_id": f"USER_{100 + i}",
        "ticket_id": f"TICKET_{i}"
    }
    
    # Bắn dữ liệu vào topic 'ticket-requests'
    producer.send('ticket-requests', value=data)
    print(f"✅ Đã gửi: {data}")
    time.sleep(1) # Đợi 1 giây rồi bắn tiếp

producer.flush()
print("🚀 Đã gửi xong toàn bộ dữ liệu thử nghiệm!")