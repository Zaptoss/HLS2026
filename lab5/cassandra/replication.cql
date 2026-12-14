CREATE KEYSPACE IF NOT EXISTS lab5_rf1
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE KEYSPACE IF NOT EXISTS lab5_rf2
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2};

CREATE KEYSPACE IF NOT EXISTS lab5_rf3
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};

CREATE TABLE IF NOT EXISTS lab5_rf1.samples (id int PRIMARY KEY, value text);
CREATE TABLE IF NOT EXISTS lab5_rf2.samples (id int PRIMARY KEY, value text);
CREATE TABLE IF NOT EXISTS lab5_rf3.samples (id int PRIMARY KEY, value text);

CREATE TABLE IF NOT EXISTS lab5_rf3.likes (
    counter_id text PRIMARY KEY,
    likes counter
);
