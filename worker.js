const amqp = require('amqplib');
const mysql = require('mysql2/promise');

const dbPool = mysql.createPool({ 
    host: 'localhost', user: 'admin', password: 'password', database: 'flashsale_db', connectionLimit: 50 
});

dbPool.on('error', (err) => console.error('[DB POOL ERROR]', err.message));

async function startOrchestrator() {
    try {
        const conn = await amqp.connect('amqp://localhost:5672');
        conn.on('error', (err) => { console.error('[MQ CONNECTION LOST]', err.message); setTimeout(startOrchestrator, 5000); });
        
        const channel = await conn.createChannel();
        await channel.prefetch(20); 
        
        // Cấu hình mạng lưới Event Bus phân tán toàn hệ thống của nhóm
        const EXCHANGE_NAME = 'enterprise_event_bus';
        await channel.assertExchange(EXCHANGE_NAME, 'topic', { durable: true });

        // Queue tiếp nhận Event ngoại cảnh từ các phân hệ khác của thành viên trong nhóm
        const omsQueue = await channel.assertQueue('oms_incoming_events', { durable: true });
        const routingKeys = ['inventory.*', 'payment.*', 'fulfillment.*', 'shipping.*', 'oms.internal.*'];
        for (const rk of routingKeys) await channel.bindQueue(omsQueue.queue, EXCHANGE_NAME, rk);
        
        // Cỗ máy thời gian kiểm soát thanh toán - Cưỡng chế TTL 15 phút (900000ms) theo đúng tài liệu đặc tả
        await channel.assertQueue('oms_delay_queue', { 
            durable: true, 
            arguments: { 
                'x-message-ttl': 900000, 
                'x-dead-letter-exchange': EXCHANGE_NAME, 
                'x-dead-letter-routing-key': 'oms.internal.payment_expired' 
            } 
        });

        console.log(`[OMS SAGA ORCHESTRATOR] Đã kích hoạt hệ thống điều phối liên dịch vụ.`);

        // =========================================================================
        // TIẾN TRÌNH 1: TRANSACTIONAL OUTBOX RELAY (BẢO ĐẢM KHÔNG MẤT EVENT GỬI ĐI)
        // =========================================================================
        setInterval(async () => {
            let dbConn;
            try {
                dbConn = await dbPool.getConnection();
                await dbConn.beginTransaction();
                
                // Khóa dòng và cô lập tác vụ chống tranh chấp khi scale nhiều bản sao Worker
                const [events] = await dbConn.execute(`SELECT * FROM outbox_events WHERE status = 'PENDING' FOR UPDATE SKIP LOCKED LIMIT 50`);
                
                for (const evt of events) {
                    let routingKey = `oms.${evt.event_type.toLowerCase().replace('_event', '')}`;
                    
                    // Phát sóng thông điệp chuẩn xác ra Bus chung để team Kho/Thanh toán bắt được
                    channel.publish(EXCHANGE_NAME, routingKey, Buffer.from(JSON.stringify(evt.payload)), { persistent: true });
                    
                    await dbConn.execute(`UPDATE outbox_events SET status = 'PUBLISHED' WHERE id = ?`, [evt.id]);
                    console.log(`[${evt.trace_id}] 📤 Outbox Relay đã phát sự kiện thực: ${evt.event_type}`);
                }
                await dbConn.commit();
            } catch (e) { 
                if (dbConn) await dbConn.rollback(); 
            } finally { 
                if (dbConn) dbConn.release(); 
            }
        }, 1000);

        // =========================================================================
        // TIẾN TRÌNH 2: MA TRẬN TRẠNG THÁI SAGA CHOREOGRAPHY (ĐÓN NHẬN EVENT TỪ NHÓM)
        // =========================================================================
        channel.consume(omsQueue.queue, async (msg) => {
            if (!msg) return;
            const data = JSON.parse(msg.content.toString());
            const { event_id, event_type, trace_id, payload } = data;
            const { order_code } = payload;

            let dbConn = await dbPool.getConnection();
            try {
                await dbConn.beginTransaction();

                // Chốt chặn Lũy đẳng (Idempotency Filter): Chống xử lý trùng tin nhắn từ mạng lưới
                const [processed] = await dbConn.execute(`SELECT event_id FROM processed_events WHERE event_id = ?`, [event_id]);
                if (processed.length > 0) {
                    channel.ack(msg); await dbConn.rollback(); dbConn.release(); return;
                }

                // Kiểm tra và Khóa dòng Đơn hàng mục tiêu (Pessimistic Locking)
                const [orderRows] = await dbConn.execute(`SELECT status FROM orders WHERE order_code = ? FOR UPDATE`, [order_code]);
                if (orderRows.length === 0) {
                    channel.ack(msg); await dbConn.rollback(); dbConn.release(); return;
                }
                const currentStatus = orderRows[0].status;

                let newStatus = null;
                let sagaOutboxPayload = null;
                console.log(`[${trace_id}] 📥 Tiếp nhận tín hiệu từ nhóm: Event [${event_type}] -> Đơn hiện tại: [${currentStatus}]`);

                // ĐIỀU PHỐI VÒNG ĐỜI THEO ĐÚNG MA TRẬN TRẠNG THÁI MỤC 3 CỦA ĐẶC TẢ
                switch (event_type) {
                    case 'INVENTORY_RESERVED_EVENT': // Team Kho báo: Đã khóa hàng vật lý thành công trong DB của kho
                        if (currentStatus === 'CREATED') {
                            newStatus = 'PENDING_PAYMENT';
                            // Kích nổ trái bom hẹn giờ 15 phút chờ khách trả tiền
                            const delayPayload = { event_id: `EVT-${uuidv4()}`, event_type: "PAYMENT_EXPIRED_EVENT", trace_id, payload: { order_code } };
                            channel.sendToQueue('oms_delay_queue', Buffer.from(JSON.stringify(delayPayload)), { persistent: true });
                        }
                        break;

                    case 'PAYMENT_CONFIRMED_EVENT': // Team Thanh toán báo: Webhook thực bảo đảm tiền đã vào ví/tài khoản công ty
                        if (currentStatus === 'PENDING_PAYMENT') {
                            newStatus = 'PAID';
                            await dbConn.execute(`UPDATE orders SET payment_status = 'PAID' WHERE order_code = ?`, [order_code]);
                            
                            // Phát tín hiệu ra ngoài báo team Kho chuyển từ luồng "Giữ chỗ" sang luồng "Đóng gói nhặt hàng"
                            sagaOutboxPayload = { event_id: `EVT-${uuidv4()}`, event_type: "ORDER_PAID_SUCCESS_EVENT", trace_id, payload: { order_code } };
                        }
                        break;

                    case 'ORDER_PACKED_EVENT': // Team Fulfillment báo: Đã đóng thùng xong hàng hóa
                        if (currentStatus === 'PAID') newStatus = 'PACKING';
                        break;

                    case 'HANDED_OVER_TO_CARRIER_EVENT': // Team Shipping báo: Shipper đã đến lấy hàng đi giao
                        if (currentStatus === 'PACKING') newStatus = 'OUT_FOR_DELIVERY';
                        break;

                    case 'DELIVERY_COMPLETED_EVENT': // Team Shipping báo: Đã giao tận tay khách, thu tiền thành công
                        if (currentStatus === 'OUT_FOR_DELIVERY') newStatus = 'COMPLETED';
                        break;

                    // ==========================================
                    // LUỒNG BÙ TRỪ GIAO DỊCH (SAGA COMPENSATION)
                    // ==========================================
                    case 'PAYMENT_EXPIRED_EVENT': // Bom hẹn giờ 15 phút nổ, khách bùng không trả tiền
                        if (currentStatus === 'PENDING_PAYMENT') {
                            newStatus = 'CANCELLED_SYSTEM';
                            // Viết Outbox phát lệnh ép team Kho nhả lại slot hàng hóa vật lý về kệ
                            sagaOutboxPayload = { event_id: `EVT-${uuidv4()}`, event_type: "ORDER_CANCELLED_EVENT", trace_id, payload: { order_code } };
                        }
                        break;

                    case 'FULFILLMENT_FAILED_EVENT': // Đơn đã trả tiền, nhưng khi team Kho đi nhặt thì phát hiện hàng vỡ/hỏng/thất thoát
                        if (currentStatus === 'PAID') {
                            newStatus = 'REFUNDING';
                            // Viết Outbox phát lệnh tối hậu thư ép team Thanh toán chạy API hoàn tiền (Refund API) trả lại cho khách
                            sagaOutboxPayload = { event_id: `EVT-${uuidv4()}`, event_type: "REFUND_REQUESTED_EVENT", trace_id, payload: { order_code, reason: "Sự cố hao hụt tại kho vật lý" } };
                        }
                        break;
                }

                // Thực thi ghi nhận trạng thái mới
                if (newStatus) {
                    await dbConn.execute(`UPDATE orders SET status = ? WHERE order_code = ?`, [newStatus, order_code]);
                    await dbConn.execute(`INSERT INTO order_histories (order_code, new_status, action_by, note) VALUES (?, ?, ?, ?)`, 
                        [order_code, newStatus, 'SAGA_ORCHESTRATOR', `Xử lý tự động chuyển trạng thái bởi hệ thống từ sự kiện ${event_type}`]);
                    console.log(`[${trace_id}] 🔄 Thực thi State Machine: Đổi trạng thái sang [${newStatus}]`);
                }

                // Lưu vết sự kiện bù trừ liên dịch vụ vào Outbox
                if (sagaOutboxPayload) {
                    await dbConn.execute(`INSERT INTO outbox_events (event_id, event_type, trace_id, payload) VALUES (?, ?, ?, ?)`, 
                        [sagaOutboxPayload.event_id, sagaOutboxPayload.event_type, trace_id, JSON.stringify(sagaOutboxPayload)]);
                }

                // Đóng dấu kiểm soát Idempotency bảo vệ luồng
                await dbConn.execute(`INSERT INTO processed_events (event_id) VALUES (?)`, [event_id]);
                
                await dbConn.commit();
                channel.ack(msg);
            } catch (error) {
                await dbConn.rollback();
                console.error(`[${trace_id}] ❌ Lỗi xử lý giao dịch liên dịch vụ:`, error.message);
                channel.nack(msg, false, true); // Requeue để tự động phục hồi khi hệ thống ổn định lại
            } finally {
                dbConn.release();
            }
        });

    } catch (e) { console.error("[BOOT ERROR]", e.message); setTimeout(startOrchestrator, 5000); }
}

startOrchestrator();