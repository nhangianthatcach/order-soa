require('dotenv').config();
const express = require('express');
const amqplib = require('amqplib');
const { v4: uuidv4 } = require('uuid');
const path = require('path');

const app = express();
app.use(express.json());

// Bật thư mục 'public' để chứa file giao diện Web
app.use(express.static(path.join(__dirname, 'public')));

let channel;

// Khởi tạo kết nối RabbitMQ cho API Gateway
async function connectRabbitMQ() {
    try {
        const connection = await amqplib.connect(process.env.RABBITMQ_URL || 'amqp://localhost');
        channel = await connection.createChannel();
        await channel.assertQueue(process.env.QUEUE_NAME || 'flashsale_orders_queue', { durable: true });
        console.log("✅ API Gateway: Đã kết nối với bến cảng RabbitMQ!");
    } catch (error) {
        console.error("🔴 Lỗi kết nối RabbitMQ từ Gateway:", error.message);
    }
}
connectRabbitMQ();

// API nhận lệnh "Mua Ngay" từ giao diện Web
app.post('/api/buy', async (req, res) => {
    try {
        const { user_id, product_id } = req.body;
        
        // Tự động sinh mã đơn hàng độc nhất
        const order_code = `ORD-${uuidv4().substring(0, 8).toUpperCase()}`;
        const payload = { order_code, user_id, product_id };

        // Ném hóa đơn vào hàng đợi RabbitMQ
        channel.sendToQueue(process.env.QUEUE_NAME || 'flashsale_orders_queue', Buffer.from(JSON.stringify(payload)), { persistent: true });

        console.log(`[GATEWAY] 📨 Đã tiếp nhận và ném đơn ${order_code} vào Queue.`);
        
        // Phản hồi lại ngay cho Web mà không cần chờ DB lưu xong
        res.status(200).json({ 
            success: true, 
            message: "Giành slot thành công! Hệ thống đang xử lý đơn hàng của bạn.",
            order_code: order_code
        });

    } catch (error) {
        res.status(500).json({ success: false, message: "Lỗi hệ thống, vui lòng thử lại!" });
    }
});

// Chạy Server ở Port 3000
const PORT = 3000;
app.listen(PORT, () => {
    console.log(`🚀 API Gateway & Web UI đang chạy tại: http://localhost:${PORT}`);
});
