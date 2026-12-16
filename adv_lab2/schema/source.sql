CREATE TABLE IF NOT EXISTS accounts (
    user_id uuid PRIMARY KEY CHECK (uuid_extract_version(user_id) IS NOT DISTINCT FROM 7),
    balance bigint NOT NULL CHECK (balance >= 0)
);

CREATE TABLE IF NOT EXISTS outbox (
    worker_id integer PRIMARY KEY CHECK (worker_id >= 0),
    last_sequence bigint NOT NULL DEFAULT 0 CHECK (last_sequence >= 0),
    pending boolean NOT NULL DEFAULT false,
    CHECK (NOT pending OR last_sequence > 0)
);

CREATE OR REPLACE FUNCTION next_unit(
    p_worker_id integer, acknowledged bigint, source_user_id uuid
)
RETURNS TABLE (sequence bigint)
LANGUAGE plpgsql AS $$
DECLARE
    slot outbox%ROWTYPE;
BEGIN
    SELECT * INTO STRICT slot FROM outbox WHERE worker_id = p_worker_id FOR UPDATE;

    IF slot.pending AND slot.last_sequence IS DISTINCT FROM acknowledged THEN
        RETURN QUERY SELECT slot.last_sequence;
        RETURN;
    END IF;

    UPDATE accounts AS a SET balance = a.balance - 1
    WHERE a.user_id = source_user_id AND a.balance > 0;

    IF FOUND THEN
        -- Replace the acknowledged event with one new event for exactly one unit.
        UPDATE outbox SET last_sequence = slot.last_sequence + 1, pending = true WHERE worker_id = p_worker_id;
        RETURN QUERY SELECT slot.last_sequence + 1;
    ELSE
        IF slot.pending THEN
            UPDATE outbox SET pending = false WHERE worker_id = p_worker_id;
        END IF;
        RETURN QUERY SELECT NULL::bigint
        FROM accounts AS a WHERE a.user_id = source_user_id;
    END IF;
END;
$$;
