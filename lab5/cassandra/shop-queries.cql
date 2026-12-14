DESCRIBE TABLE lab5_shop.items;

SELECT category, price, item_id, name, producer FROM lab5_shop.items
WHERE category = 'laptop' ORDER BY price ASC;

SELECT name, price, producer FROM lab5_shop.items_by_name
WHERE category = 'laptop' AND name = 'ThinkBook';

SELECT name, price, producer FROM lab5_shop.items
WHERE category = 'laptop' AND price >= 30000 AND price <= 40000;

SELECT name, price, producer FROM lab5_shop.items_by_producer
WHERE category = 'laptop' AND producer = 'Lenovo' AND price >= 30000 AND price <= 40000;

SELECT name, price, properties FROM lab5_shop.items
WHERE category = 'laptop' AND properties['ram_gb'] = '16';

DESCRIBE TABLE lab5_shop.orders;

SELECT customer, ordered_at, order_id, item_ids, total FROM lab5_shop.orders
WHERE customer = 'Олена' ORDER BY ordered_at DESC;

SELECT customer, SUM(total) AS total_spent FROM lab5_shop.orders
GROUP BY customer;

SELECT customer, order_id, total, WRITETIME(total) AS total_written_at_us FROM lab5_shop.orders;
