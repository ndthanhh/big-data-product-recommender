CREATE TABLE IF NOT EXISTS recommendation_impressions (
    impression_id BIGSERIAL PRIMARY KEY,
    rec_request_id UUID NOT NULL,
    run_id TEXT NOT NULL,
    user_id TEXT,
    session_id TEXT,
    ab_group TEXT NOT NULL DEFAULT 'treatment' CHECK (ab_group IN ('treatment', 'control')),
    placement TEXT NOT NULL CHECK (placement IN ('home', 'pdp', 'cart')),
    product_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 1),
    method TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS rec_impressions_request_idx
    ON recommendation_impressions(rec_request_id, product_id);

CREATE INDEX IF NOT EXISTS rec_impressions_user_time_idx
    ON recommendation_impressions(user_id, product_id, created_at DESC);

CREATE INDEX IF NOT EXISTS rec_impressions_ab_idx
    ON recommendation_impressions(ab_group, created_at DESC);

ALTER TABLE events
    ADD COLUMN IF NOT EXISTS rec_request_id UUID,
    ADD COLUMN IF NOT EXISTS rec_position INTEGER,
    ADD COLUMN IF NOT EXISTS ab_group TEXT NOT NULL DEFAULT 'treatment';

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS ab_group TEXT NOT NULL DEFAULT 'treatment';

ALTER TABLE order_items
    ADD COLUMN IF NOT EXISTS rec_request_id UUID,
    ADD COLUMN IF NOT EXISTS rec_position INTEGER;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'events_rec_position_check') THEN
        ALTER TABLE events ADD CONSTRAINT events_rec_position_check
            CHECK (rec_position IS NULL OR rec_position >= 1);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'events_ab_group_check') THEN
        ALTER TABLE events ADD CONSTRAINT events_ab_group_check
            CHECK (ab_group IN ('treatment', 'control'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'orders_ab_group_check') THEN
        ALTER TABLE orders ADD CONSTRAINT orders_ab_group_check
            CHECK (ab_group IN ('treatment', 'control'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'order_items_rec_position_check') THEN
        ALTER TABLE order_items ADD CONSTRAINT order_items_rec_position_check
            CHECK (rec_position IS NULL OR rec_position >= 1);
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS events_ab_group_idx
    ON events(ab_group, event_type);

CREATE INDEX IF NOT EXISTS orders_ab_group_idx
    ON orders(ab_group, created_at DESC);
