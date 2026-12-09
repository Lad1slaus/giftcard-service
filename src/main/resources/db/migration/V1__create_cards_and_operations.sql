CREATE TABLE gift_card (
    id uuid PRIMARY KEY,
    balance bigint NOT NULL CHECK (balance >= 0)
);

CREATE TABLE card_operation (
    id uuid PRIMARY KEY,
    position bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    card_id uuid NOT NULL REFERENCES gift_card(id),
    type varchar(8) NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    balance_after bigint NOT NULL CHECK (balance_after >= 0),
    idempotency_key varchar(128),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (
        (type = 'ISSUED' AND idempotency_key IS NULL AND balance_after = amount)
        OR (type = 'REDEEMED' AND idempotency_key IS NOT NULL)
    ),
    UNIQUE (card_id, idempotency_key)
);

CREATE INDEX card_operation_history_idx ON card_operation (card_id, position DESC);
