CREATE KEYSPACE IF NOT EXISTS lab5_shop
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS lab5_shop.items (
    category text,
    price decimal,
    item_id int,
    name text,
    producer text,
    properties map<text, text>,
    PRIMARY KEY (category, price, item_id)
) WITH CLUSTERING ORDER BY (price ASC, item_id ASC);

CREATE CUSTOM INDEX IF NOT EXISTS items_properties_idx
ON lab5_shop.items (ENTRIES(properties)) USING 'StorageAttachedIndex';

CREATE MATERIALIZED VIEW IF NOT EXISTS lab5_shop.items_by_name AS
SELECT category, price, item_id, name, producer, properties
FROM lab5_shop.items
WHERE category IS NOT NULL AND price IS NOT NULL
  AND item_id IS NOT NULL AND name IS NOT NULL
PRIMARY KEY (category, name, price, item_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS lab5_shop.items_by_producer AS
SELECT category, price, item_id, name, producer, properties
FROM lab5_shop.items
WHERE category IS NOT NULL AND price IS NOT NULL
  AND item_id IS NOT NULL AND producer IS NOT NULL
PRIMARY KEY (category, producer, price, item_id);

CREATE TABLE IF NOT EXISTS lab5_shop.orders (
    customer text,
    ordered_at timestamp,
    order_id int,
    item_ids list<int>,
    total decimal,
    PRIMARY KEY (customer, ordered_at, order_id)
) WITH CLUSTERING ORDER BY (ordered_at DESC, order_id ASC);

INSERT INTO lab5_shop.items (category, price, item_id, name, producer, properties)
VALUES ('laptop', 28999.00, 1, 'ThinkBook', 'Lenovo', {'ram_gb': '16', 'ssd_gb': '512'});
INSERT INTO lab5_shop.items (category, price, item_id, name, producer, properties)
VALUES ('laptop', 36999.00, 2, 'ThinkBook', 'Lenovo', {'ram_gb': '32', 'ssd_gb': '1024'});
INSERT INTO lab5_shop.items (category, price, item_id, name, producer, properties)
VALUES ('laptop', 32999.00, 3, 'Vivobook', 'ASUS', {'ram_gb': '16', 'screen_in': '15.6'});
INSERT INTO lab5_shop.items (category, price, item_id, name, producer, properties)
VALUES ('laptop', 45999.00, 4, 'Zenbook', 'ASUS', {'ram_gb': '32', 'screen_in': '14'});
INSERT INTO lab5_shop.items (category, price, item_id, name, producer, properties)
VALUES ('monitor', 8499.00, 5, 'UltraSharp', 'Dell', {'refresh_hz': '60', 'resolution': '2560x1440'});
INSERT INTO lab5_shop.items (category, price, item_id, name, producer, properties)
VALUES ('monitor', 4999.00, 6, 'ThinkVision', 'Lenovo', {'refresh_hz': '75', 'screen_in': '24'});

INSERT INTO lab5_shop.orders (customer, ordered_at, order_id, item_ids, total)
VALUES ('Олена', '2026-12-01T09:30:00Z', 101, [1, 5], 37498.00);
INSERT INTO lab5_shop.orders (customer, ordered_at, order_id, item_ids, total)
VALUES ('Олена', '2026-12-04T16:45:00Z', 102, [6], 4999.00);
INSERT INTO lab5_shop.orders (customer, ordered_at, order_id, item_ids, total)
VALUES ('Андрій', '2026-12-02T12:00:00Z', 103, [3], 32999.00);
INSERT INTO lab5_shop.orders (customer, ordered_at, order_id, item_ids, total)
VALUES ('Андрій', '2026-12-05T11:20:00Z', 104, [2, 5], 45498.00);
