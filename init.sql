CREATE DATABASE IF NOT EXISTS flashsale_db;
USE flashsale_db;

-- 1. Bảng lưu trữ Trạng thái Đơn hàng Lõi
CREATE TABLE IF NOT EXISTS orders (
    order_code VARCHAR(50) PRIMARY KEY,
    trace_id VARCHAR(100) NOT NULL,
    customer_id VARCHAR(50) NOT NULL,
    total_amount DECIMAL(15, 2) NOT NULL DEFAULT 0,
    payment_method VARCHAR(20) NOT NULL,  
    payment_status VARCHAR(20) DEFAULT 'UNPAID', 
    status VARCHAR(30) NOT NULL DEFAULT 'CREATED', -- Khởi tạo luôn là CREATED
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. Bảng Chi tiết Đơn hàng (Bảo toàn Giá trị Lịch sử)
CREATE TABLE IF NOT EXISTS order_items (
    id INT AUTO_INCREMENT PRIMARY KEY,
    order_code VARCHAR(50) NOT NULL,
    sku_id VARCHAR(50) NOT NULL,
    quantity INT NOT NULL DEFAULT 1,
    locked_price DECIMAL(15, 2) NOT NULL, -- Giá chốt chết tại thời điểm mua
    FOREIGN KEY (order_code) REFERENCES orders(order_code) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. Bảng Nhật ký Kiểm toán (Audit Trail)
CREATE TABLE IF NOT EXISTS order_histories (
    id INT AUTO_INCREMENT PRIMARY KEY,
    order_code VARCHAR(50) NOT NULL,
    new_status VARCHAR(30) NOT NULL,
    action_by VARCHAR(50) NOT NULL,       
    note TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 4. BẢNG TRANSACTIONAL OUTBOX (Chống mất Event)
CREATE TABLE IF NOT EXISTS outbox_events (
    id INT AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(100) NOT NULL UNIQUE,
    event_type VARCHAR(50) NOT NULL,
    trace_id VARCHAR(100) NOT NULL,
    payload JSON NOT NULL,
    status VARCHAR(20) DEFAULT 'PENDING', -- PENDING -> PUBLISHED
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;

-- 5. BẢNG IDEMPOTENCY (Chống xử lý trùng lặp MQ)
CREATE TABLE IF NOT EXISTS processed_events (
    event_id VARCHAR(100) PRIMARY KEY,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;