CREATE TABLE IF NOT EXISTS accounts (
    user_id uuid PRIMARY KEY CHECK (uuid_extract_version(user_id) IS NOT DISTINCT FROM 7),
    balance bigint NOT NULL CHECK (balance >= 0)
);

CREATE TABLE IF NOT EXISTS transfer_receipts (
    user_id uuid NOT NULL REFERENCES accounts (user_id) ON DELETE CASCADE,
    worker_id integer NOT NULL CHECK (worker_id >= 0),
    sequence bigint NOT NULL CHECK (sequence >= 0),
    PRIMARY KEY (user_id, worker_id)
);
