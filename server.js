const express = require('express');
const mysql = require('mysql2/promise');
const { v4: uuidv4 } = require('uuid');
const path = require('path');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// 1. Connection Pool
const dbPool = mysql.createPool({ 
    host: 'localhost', user: 'admin', password: 'password', database: 'flashsale_db', 
    connectionLimit: 50, waitForConnections: true, queueLimit: 0 
});

// ============================================================================
// MIDDLEWARE BẢO VỆ: KIỂM SOÁT THẨM QUYỀN (RBAC)
// ============================================================================
const requireRole = (allowedRoles) => {
    return (req, res, next) => {
        // Lấy thẻ bài từ Header (khi API gọi) hoặc Query (khi Dashboard gọi)
        const userId = req.headers['x-user-id'] || req.query.userId;
        const userRole = req.headers['x-user-role'] || req.query.userRole;

        if (!userId || !userRole) {
            return res.status(401).json({ error: "401 Unauthorized: Đứng lại! Thiếu thông tin User/Role!" });
        }
        if (!allowedRoles.includes(userRole.toUpperCase())) {
            return res.status(403).json({ error: `403 Forbidden: Quyền [${userRole}] không được phép truy cập!` });
        }

        req.user = { id: userId, role: userRole.toUpperCase() };
        next();
    };
};

// 2. ADMIN DASHBOARD STREAM
let sseClients = new Map();
setInterval(async () => {
    if (sseClients.size === 0) return;
    try {
        const [stats] = await dbPool.execute(`SELECT COUNT(*) as total, SUM(CASE WHEN status NOT IN ('CANCELLED_SYSTEM', 'REFUNDING', 'REFUNDED') THEN total_amount ELSE 0 END) as revenue FROM orders`);
        const [orders] = await dbPool.execute('SELECT * FROM orders ORDER BY created_at DESC LIMIT 20');
        const data = JSON.stringify({ metrics: stats[0], orders });
        sseClients.forEach(res => res.write(`data: ${data}\n\n`));
    } catch (e) { console.error("SSE Flow Error:", e.message); }
}, 1500);

setInterval(() => { sseClients.forEach(res => res.write(`: heartbeat\n\n`)); }, 30000);

// [ĐÃ KHÓA] - Chỉ ADMIN mới được xem luồng dữ liệu
app.get('/api/admin/stream', requireRole(['ADMIN']), (req, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    const clientId = uuidv4();
    sseClients.set(clientId, res);
    req.on('close', () => sseClients.delete(clientId));
});

// 3. API TẠO ĐƠN THỰC TẾ
// [ĐÃ KHÓA] - Yêu cầu phân quyền và lấy customer_id trực tiếp từ thẻ bài Token
app.post('/api/v1/orders', requireRole(['USER', 'ADMIN']), async (req, res) => {
    const trace_id = req.headers['x-trace-id'] || req.body.trace_id || `TRACE-${uuidv4().substring(0,8).toUpperCase()}`;
    const customer_id = req.user.id; // Chống mạo danh: Lấy ID do Gateway xác thực
    
    const { payment_method, total_amount, items } = req.body;

    if (!payment_method || !items || items.length === 0) {
        return res.status(400).json({ error: "Dữ liệu không hợp lệ." });
    }

    const dbConn = await dbPool.getConnection();
    try {
        const order_code = `ORD-${Date.now().toString().slice(-6)}`;
        const event_id = `EVT-${uuidv4()}`;
        
        const eventPayload = {
            event_id, event_type: "ORDER_CREATED_EVENT", trace_id, timestamp: new Date().toISOString(),
            payload: { order_code, customer_id, payment_method, items }
        };

        await dbConn.beginTransaction();
        
        await dbConn.execute(
            `INSERT INTO orders (order_code, trace_id, customer_id, total_amount, payment_method, status) VALUES (?, ?, ?, ?, ?, 'CREATED')`, 
            [order_code, trace_id, customer_id, total_amount, payment_method]
        );
            
        for (const item of items) {
            await dbConn.execute(
                `INSERT INTO order_items (order_code, sku_id, quantity, locked_price) VALUES (?, ?, ?, ?)`, 
                [order_code, item.sku_id, item.quantity, item.locked_price]
            );
        }
            
        await dbConn.execute(
            `INSERT INTO order_histories (order_code, new_status, action_by, note) VALUES (?, 'CREATED', 'OMS_GATEWAY', 'Khởi tạo từ Payload đối tác')`, 
            [order_code]
        );

        // Ghi Transactional Outbox
        await dbConn.execute(
            `INSERT INTO outbox_events (event_id, event_type, trace_id, payload) VALUES (?, ?, ?, ?)`, 
            [event_id, 'ORDER_CREATED_EVENT', trace_id, JSON.stringify(eventPayload)]
        );

        await dbConn.commit();
        console.log(`[${trace_id}] 🟢 Đơn hàng ${order_code} đã tạo thành công (bởi ${customer_id}).`);
        res.status(201).json({ success: true, order_code, trace_id, status: 'CREATED' });

    } catch (e) {
        await dbConn.rollback();
        console.error(`[${trace_id}] ❌ Lỗi tạo đơn:`, e.message);
        res.status(500).json({ error: "Lỗi nội bộ hệ thống OMS." });
    } finally { 
        dbConn.release(); 
    }
});

app.listen(8080, () => console.log(`[OMS GATEWAY] Sẵn sàng tại cổng 8080. Đã bật lá chắn RBAC!`));