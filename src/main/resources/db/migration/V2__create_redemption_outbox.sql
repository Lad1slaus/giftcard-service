CREATE TABLE redemption_outbox (
    event_id uuid PRIMARY KEY REFERENCES card_operation(id),
    position bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    card_id uuid NOT NULL REFERENCES gift_card(id),
    payload jsonb NOT NULL,
    published_at timestamptz
);

CREATE INDEX redemption_outbox_pending_idx ON redemption_outbox (position)
    WHERE published_at IS NULL;
