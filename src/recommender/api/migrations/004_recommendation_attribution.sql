ALTER TABLE order_items
    ADD COLUMN IF NOT EXISTS recommendation_source TEXT NOT NULL DEFAULT 'organic',
    ADD COLUMN IF NOT EXISTS recommendation_method TEXT;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'order_items_recommendation_source_check') THEN
        ALTER TABLE order_items ADD CONSTRAINT order_items_recommendation_source_check
            CHECK (recommendation_source IN ('organic', 'personalized', 'substitute', 'complement', 'popular'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'order_items_recommendation_method_check') THEN
        ALTER TABLE order_items ADD CONSTRAINT order_items_recommendation_method_check
            CHECK (recommendation_method IS NULL OR recommendation_method IN ('popularity', 'tfidf', 'als', 'als_mmr', 'session', 'fpgrowth'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'order_items_attribution_consistency') THEN
        ALTER TABLE order_items ADD CONSTRAINT order_items_attribution_consistency
            CHECK (
                (recommendation_source = 'organic' AND recommendation_method IS NULL)
                OR (recommendation_source <> 'organic')
            );
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS order_items_attribution
    ON order_items(catalog_run_id, recommendation_source, recommendation_method);
