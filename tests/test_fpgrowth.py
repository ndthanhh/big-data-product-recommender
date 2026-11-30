from datetime import UTC, datetime, timedelta

import pytest

from recommender.ranking.fpgrowth import FpGrowthParams, fit_rules, recent_baskets

pytestmark = pytest.mark.spark


def test_support_uses_only_multi_item_baskets(spark, tmp_path):
    baskets = spark.createDataFrame(
        [
            ("run1", ["fixture:a", "fixture:b", "fixture:b"]),
            ("run1", ["fixture:a", "fixture:b"]),
            ("run1", ["fixture:a", "fixture:c"]),
            ("run1", ["fixture:d"]),
        ],
        "run_id string, product_ids array<string>",
    )
    rules = fit_rules(baskets, min_support=0.1, min_confidence=0.1)
    rows = rules.collect()
    row = next(
        row
        for row in rows
        if row.antecedent_ids == ["fixture:a"] and row.consequent_id == "fixture:b"
    )
    assert row.support == pytest.approx(2 / 3)
    assert row.confidence == pytest.approx(2 / 3)
    assert row.lift == pytest.approx(1.0)


def test_empty_and_single_item_baskets(spark):
    for data in ([], [("run1", ["fixture:a"])]):
        frame = spark.createDataFrame(data, "run_id string, product_ids array<string>")
        assert fit_rules(frame, min_support=0.1, min_confidence=0.1).count() == 0


def test_recent_baskets_limit_keeps_newest_with_deterministic_ties(spark):
    now = datetime(2026, 12, 1, tzinfo=UTC)
    baskets = spark.createDataFrame(
        [
            ("old", now - timedelta(hours=1), ["a", "b"]),
            ("new-b", now, ["a", "c"]),
            ("new-a", now, ["a", "d"]),
        ],
        "cart_id string, last_event_at timestamp, product_ids array<string>",
    )
    assert {row.cart_id for row in recent_baskets(baskets, 2).collect()} == {
        "new-a", "new-b"
    }
    assert [row.cart_id for row in recent_baskets(baskets, 1).collect()] == [
        "new-a"
    ]


def test_default_fpgrowth_support_suits_large_continuous_stream():
    assert FpGrowthParams().min_support <= 0.0002
