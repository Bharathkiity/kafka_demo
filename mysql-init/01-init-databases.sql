-- ==============================================================================
-- ShopSphere Microservices Database-per-Service Initialization
-- Each microservice owns its own isolated MySQL schema:
--   - auth_db         (auth-service: users, addresses, refresh_tokens)
--   - product_db      (product-service: products)
--   - cart_db         (cart-service: cart_items)
--   - order_db        (order-service: orders, order_items, outbox_events)
--   - payment_db      (payment-service: payments)
--   - inventory_db    (inventory-service: inventory, processed_events, failed_events)
--   - notification_db (notification-service: notification_logs)
-- ==============================================================================

CREATE DATABASE IF NOT EXISTS auth_db;
CREATE DATABASE IF NOT EXISTS product_db;
CREATE DATABASE IF NOT EXISTS cart_db;
CREATE DATABASE IF NOT EXI STS order_db;
CREATE DATABASE IF NOT EXISTS payment_db;
CREATE DATABASE IF NOT EXISTS inventory_db;
CREATE DATABASE IF NOT EXISTS notification_db;

USE inventory_db;

CREATE TABLE IF NOT EXISTS inventory (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    product_id VARCHAR(64) NOT NULL UNIQUE,
    product_name VARCHAR(120) NOT NULL,
    price DECIMAL(12, 2) NOT NULL DEFAULT 100.00,
    quantity INT NOT NULL,
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO inventory (product_id, product_name, price, quantity, version)
VALUES
    ('LAPTOP-101', 'Pro Gaming Laptop 16"', 1000.00, 100, 0),
    ('MOUSE-202', 'Wireless Ergonomic Mouse', 25.00, 50, 0),
    ('KEYBOARD-303', 'Mechanical Keyboard RGB', 80.00, 30, 0),
    ('MONITOR-404', '4K UltraSharp Monitor 27"', 450.00, 20, 0),
    ('HEADSET-505', 'Noise Cancelling Headset', 150.00, 40, 0)
ON DUPLICATE KEY UPDATE
    product_name = VALUES(product_name),
    price = VALUES(price);
