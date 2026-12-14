CREATE TABLE IF NOT EXISTS user_counter (
    user_id BIGINT PRIMARY KEY CHECK (user_id > 0),
    counter BIGINT NOT NULL DEFAULT 0 CHECK (counter >= 0)
);
