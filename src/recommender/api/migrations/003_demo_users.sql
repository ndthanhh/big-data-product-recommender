CREATE TABLE users (
    user_id business_id PRIMARY KEY,
    name TEXT NOT NULL CHECK (length(name) BETWEEN 1 AND 128),
    gender TEXT NOT NULL CHECK (gender IN ('male', 'female', 'other')),
    age SMALLINT NOT NULL CHECK (age BETWEEN 13 AND 100),
    city TEXT NOT NULL,
    primary_interest business_id NOT NULL,
    secondary_interest business_id,
    created_at TIMESTAMPTZ NOT NULL,
    imported_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
