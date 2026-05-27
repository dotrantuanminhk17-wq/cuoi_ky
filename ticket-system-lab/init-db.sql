-- Tạo bảng lưu thông tin các sự kiện Concert
CREATE TABLE IF NOT EXISTS concerts (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    total_tickets INT NOT NULL,
    price DECIMAL(10, 2) NOT NULL
);

-- Tạo bảng lưu lịch sử những người đã mua vé thành công
CREATE TABLE IF NOT EXISTS tickets_sold (
    id SERIAL PRIMARY KEY,
    concert_id INT NOT NULL,
    user_id VARCHAR(100) NOT NULL,
    request_id VARCHAR(100) UNIQUE NOT NULL,
    purchase_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_concert FOREIGN KEY(concert_id) REFERENCES concerts(id)
);

-- Thêm sẵn một Concert demo với 100 vé để test khả năng chịu tải
INSERT INTO concerts (name, total_tickets, price) 
VALUES ('Taylor Swift | The Eras Tour Vietnam', 100, 2000000.00)
ON CONFLICT DO NOTHING;