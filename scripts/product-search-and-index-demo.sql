-- ==============================================================================
-- Runnable Script: Product Seeding, Composite Indexing & EXPLAIN Verification
-- Connect MySQL Workbench / DBeaver to 127.0.0.1:3308 (user: root / pass: root)
-- ==============================================================================

USE product_db;

-- 1. Bulk seed sample products safely (INSERT IGNORE skips existing product_id rows)
INSERT IGNORE INTO products (product_id, name, description, category, price, active, created_at, updated_at)
VALUES
    ('LAPTOP-102', 'Developer Ultrabook 14"', 'Lightweight Linux-ready ultrabook 32GB RAM', 'Laptops', 1350.00, 1, NOW(), NOW()),
    ('LAPTOP-103', 'Budget Student Laptop 15"', 'Everyday 15-inch SSD laptop for coding', 'Laptops', 599.00, 1, NOW(), NOW()),
    ('MOUSE-203', 'Vertical Comfort Mouse', 'Bluetooth ergonomic vertical mouse', 'Accessories', 45.00, 1, NOW(), NOW()),
    ('KEYBOARD-304', 'Low Profile Wireless Keyboard', 'Quiet scissor-switch aluminum keyboard', 'Accessories', 95.00, 1, NOW(), NOW()),
    ('MONITOR-405', 'Ultrawide Curved Monitor 34"', 'WQHD 144Hz USB-C docking monitor', 'Monitors', 680.00, 1, NOW(), NOW()),
    ('HEADSET-506', 'USB-C Conference Headset', 'Clear boom mic headset for standups', 'Audio', 89.00, 1, NOW(), NOW()),
    ('DOCK-701', 'Thunderbolt 4 Docking Station', 'Dual 4K display 96W PD charging hub', 'Accessories', 220.00, 1, NOW(), NOW()),
    ('MIC-801', 'Studio USB Condenser Mic', 'Cardioid podcast & streaming microphone', 'Audio', 110.00, 1, NOW(), NOW());

-- 2. Inspect Hibernate-created B-Tree indexes on product_db.products
SHOW INDEX FROM products;

-- 3. Verify Index Usage with EXPLAIN:
--    Look at column `type` (expect 'range' or 'ref', NOT 'ALL') and `key` (idx_products_active_category_price)
EXPLAIN
SELECT id, product_id, name, category, price
FROM products
WHERE active = 1
  AND category = 'Accessories'
  AND price BETWEEN 20.00 AND 150.00
ORDER BY price ASC
LIMIT 10;

-- 4. Compare leading wildcard search (B-Tree index cannot optimize '%laptop%', uses table/index scan)
EXPLAIN
SELECT id, product_id, name, category, price
FROM products
WHERE active = 1
  AND LOWER(name) LIKE '%laptop%'
ORDER BY price ASC
LIMIT 10;

-- 5. Inspect uploaded product image metadata (only keys + URLs stored in MySQL, never image BLOBs!)
SELECT p.product_id, p.name, f.storage_provider, f.object_key, f.image_url, f.size_bytes, f.sort_order
FROM products p
LEFT JOIN product_file_metadata f ON f.product_fk = p.id
ORDER BY p.id, f.sort_order;
