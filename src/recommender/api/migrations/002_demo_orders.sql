ALTER TABLE events DROP CONSTRAINT IF EXISTS events_event_type_check;
ALTER TABLE events ADD CONSTRAINT events_event_type_check
    CHECK (event_type IN ('view', 'click', 'add_to_cart', 'purchase'));
ALTER TABLE events DROP CONSTRAINT IF EXISTS events_cart_id_check;
ALTER TABLE events ADD CONSTRAINT events_cart_id_check
    CHECK (event_type NOT IN ('add_to_cart', 'purchase') OR cart_id IS NOT NULL);

CREATE TABLE orders (
    order_id UUID PRIMARY KEY,
    user_id business_id NOT NULL,
    session_id business_id NOT NULL,
    cart_id business_id NOT NULL UNIQUE,
    catalog_run_id path_id NOT NULL REFERENCES batch_runs(run_id),
    status TEXT NOT NULL CHECK(status = 'completed'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX orders_user ON orders(user_id, created_at DESC);
CREATE TABLE order_items (
    order_id UUID NOT NULL REFERENCES orders(order_id),
    catalog_run_id path_id NOT NULL,
    product_id business_id NOT NULL,
    PRIMARY KEY(order_id, product_id),
    FOREIGN KEY(catalog_run_id, product_id) REFERENCES products(run_id, product_id)
);
