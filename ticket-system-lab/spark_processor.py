import json
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# 1. Định nghĩa Schema cấu trúc dữ liệu nhận từ Kafka Topic
packet_schema = StructType([
    StructField("request_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("concert_id", IntegerType(), True)
])

def process_batch(df, batch_id):
    """
    Hàm xử lý logic cho từng Micro-batch dữ liệu đổ về từ Kafka
    """
    records = df.collect()
    if not records:
        return

    # Khởi tạo thư viện động bên trong Worker nếu chưa có
    import redis
    import psycopg2

    # ĐỔI HOST SANG MẠNG DOCKER INTERNAL
    r = redis.Redis(host="ticket_redis", port=6379, decode_responses=True)
    
    conn = psycopg2.connect(
        host="ticket_postgres",
        database="ticket_db",
        user="postgres",
        password="mysecretpassword",
        port="5432"
    )
    cursor = conn.cursor()

    for row in records:
        req_id = row["request_id"]
        user_id = row["user_id"]
        concert_id = row["concert_id"]
        
        # CHỐNG RACE CONDITION: Dùng lệnh DECR (nguyên tử) của Redis để trừ quota vé
        quota_key = f"concert:{concert_id}:quota"
        current_tickets = r.decr(quota_key)
        
        if current_tickets >= 0:
            # THÀNH CÔNG: Vé hợp lệ
            print(f"🥳 [Batch {batch_id}] Request {req_id}: ĐẶT VÉ THÀNH CÔNG! Vé còn lại trên Redis: {current_tickets}")
            sys.stdout.flush() # Ép hiển thị log ra terminal docker ngay lập tức
            r.set(f"request:{req_id}:status", "success")
            
            # Lưu lịch sử bền vững xuống PostgreSQL
            try:
                cursor.execute(
                    "INSERT INTO tickets_sold (concert_id, user_id, request_id) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING;",
                    (concert_id, user_id, req_id)
                )
                conn.commit()
            except Exception as e:
                conn.rollback()
                print(f"❌ Lỗi ghi nhận vào Postgres: {e}")
                sys.stdout.flush()
        else:
            # THẤT BẠI: Đã hết sạch vé (Bán lố)
            print(f"😭 [Batch {batch_id}] Request {req_id}: ĐẶT VÉ THẤT BẠI! Hệ thống đã hết vé.")
            sys.stdout.flush()
            r.set(f"request:{req_id}:status", "failed")

    cursor.close()
    conn.close()

def main():
    # 1. Khởi tạo Spark Session và nạp gói kết nối Kafka
    spark = SparkSession.builder \
        .appName("TicketStreamingProcessor") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    # 2. Đọc dữ liệu Real-time Stream từ Kafka nội bộ (Dùng earliest để gom toàn bộ dữ liệu)
    kafka_stream_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "ticket_kafka:29092") \
        .option("subscribe", "ticket_requests") \
        .option("startingOffsets", "earliest") \
        .load()

    # 3. Parse dữ liệu từ định dạng Binary của Kafka sang String JSON theo Schema
    parsed_df = kafka_stream_df \
        .selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), packet_schema).alias("data")) \
        .select("data.*")

    # 4. Đẩy luồng dữ liệu qua hàm xử lý batch
    query = parsed_df.writeStream \
        .foreachBatch(process_batch) \
        .start()

    print("🚀 Spark Structured Streaming đã khởi động thành công và đang lắng nghe Kafka...")
    sys.stdout.flush()
    query.awaitTermination()

if __name__ == "__main__":
    main()