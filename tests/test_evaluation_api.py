from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from recommender.api.routes import evaluations
from recommender.pipeline.lake import LocalLakeStore
from recommender.schemas import OrderCreate


def test_latest_evaluation_is_read_only_report(tmp_path, monkeypatch):
    store = LocalLakeStore(tmp_path)
    store.write_json(
        "gold", "eval_demo", "evaluation", "summary.json",
        value={"run_id": "eval_demo", "created_at": "2026-11-01T00:00:00Z", "metrics": []},
    )
    monkeypatch.setattr(evaluations, "evaluation_store", lambda: store)
    assert evaluations.latest(object())["run_id"] == "eval_demo"


def test_latest_evaluation_returns_404_when_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(evaluations, "evaluation_store", lambda: LocalLakeStore(tmp_path))
    try:
        evaluations.latest(object())
    except HTTPException as exc:
        assert exc.status_code == 404
    else:
        raise AssertionError("missing evaluation should return 404")


def test_order_attribution_schema_validation():
    order = OrderCreate(
        order_id=str(uuid4()),
        user_id="u1",
        session_id="s1",
        cart_id="c1",
        product_ids=["fixture:a", "fixture:b"],
        item_attributions=[
            {
                "product_id": "fixture:a",
                "recommendation_source": "personalized",
                "recommendation_method": "als_mmr",
            }
        ],
    )
    assert order.attribution_map() == {
        "fixture:a": ("personalized", "als_mmr"),
        "fixture:b": ("organic", None),
    }

    with pytest.raises(ValidationError):
        OrderCreate(
            order_id=str(uuid4()),
            user_id="u1",
            session_id="s1",
            cart_id="c1",
            product_ids=["fixture:a"],
            item_attributions=[
                {
                    "product_id": "fixture:a",
                    "recommendation_source": "organic",
                    "recommendation_method": "als_mmr",
                }
            ],
        )

    with pytest.raises(ValidationError):
        OrderCreate(
            order_id=str(uuid4()),
            user_id="u1",
            session_id="s1",
            cart_id="c1",
            product_ids=["fixture:a"],
            item_attributions=[
                {
                    "product_id": "fixture:missing",
                    "recommendation_source": "popular",
                    "recommendation_method": "popularity",
                }
            ],
        )


def test_conversion_endpoint_computes_rates_and_breakdowns(monkeypatch):
    class FakeResult:
        def __init__(self, one=None, rows=None):
            self._one = one
            self._rows = rows or []

        def fetchone(self):
            return self._one

        def fetchall(self):
            return self._rows

    class FakeConn:
        def __init__(self):
            self.calls = 0

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params=()):
            self.calls += 1
            if self.calls == 1:
                return FakeResult(one=(10, 7, 5, 4))
            if self.calls == 2:
                return FakeResult(one=(3, 2, 2, 1, 4, 3, 2, 150.0, 120.0))
            if self.calls == 3:
                return FakeResult(
                    rows=[("als_mmr", 5, 3), ("fpgrowth", 2, 1), ("organic", 3, 1)]
                )
            if self.calls == 4:
                return FakeResult(
                    rows=[
                        ("als_mmr", 2, 1, 2, 80.0),
                        ("fpgrowth", 1, 1, 1, 40.0),
                        ("organic", 1, 1, 1, 30.0),
                    ]
                )
            if self.calls == 5:
                return FakeResult(
                    rows=[
                        ("personalized", 5, 3),
                        ("complement", 2, 1),
                        ("organic", 3, 1),
                    ]
                )
            if self.calls == 6:
                return FakeResult(
                    rows=[
                        ("personalized", 2, 1, 2, 80.0),
                        ("complement", 1, 1, 1, 40.0),
                        ("organic", 1, 1, 1, 30.0),
                    ]
                )
            if self.calls == 7:
                return FakeResult(one=(20,))
            if self.calls == 8:
                return FakeResult(one=(2, 1, 3, 120.0, 1, 1, 1, 30.0, 0, 0.0))
            if self.calls == 9:
                return FakeResult(rows=[("#1", 10), ("#2–3", 10)])
            if self.calls == 10:
                return FakeResult(rows=[("#1", 5), ("#2–3", 2)])
            if self.calls == 11:
                return FakeResult(rows=[("#1", 2, 80.0), ("#2–3", 1, 40.0)])
            if self.calls == 12:
                return FakeResult(rows=[("treatment", 100), ("control", 100)])
            if self.calls == 13:
                return FakeResult(rows=[("treatment", 30, 35, 50, 2000.0), ("control", 12, 13, 15, 700.0)])
            if self.calls == 14:
                return FakeResult(rows=[("treatment", 400), ("control", 300)])
            return FakeResult(rows=[("treatment", 80), ("control", 24)])

    monkeypatch.setattr(evaluations, "connect", lambda _url: FakeConn())
    req = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(database_url="postgresql://unused")))
    res = evaluations.conversion(req)
    assert res.total_views == 10
    assert res.attributed_views == 7
    assert res.view_attribution_rate == pytest.approx(0.7)
    assert res.total_impressions == 20
    assert res.ctr == pytest.approx(0.35)
    assert res.total_add_to_carts == 5
    assert res.attributed_add_to_carts == 4
    assert res.add_to_cart_attribution_rate == pytest.approx(0.8)
    assert res.total_orders == 3
    assert res.attributed_orders == 2
    assert res.order_attribution_rate == pytest.approx(2 / 3)
    assert res.total_buyers == 2
    assert res.attributed_buyers == 1
    assert res.buyer_conversion_rate == pytest.approx(0.5)
    assert res.total_items_sold == 4
    assert res.attributed_items_sold == 3
    assert res.item_attribution_rate == pytest.approx(0.75)
    assert res.distinct_attributed_products == 2
    assert res.total_gmv_usd == pytest.approx(150.0)
    assert res.attributed_gmv_usd == pytest.approx(120.0)
    assert res.gmv_attribution_rate == pytest.approx(0.8)
    assert res.avg_order_value_usd == pytest.approx(50.0)
    assert res.direct_items_sold == 3
    assert res.direct_gmv_usd == pytest.approx(120.0)
    assert res.view_through_items_sold == 1
    assert res.view_through_gmv_usd == pytest.approx(30.0)
    assert [row.position_bucket for row in res.by_position] == ["#1", "#2–3"]
    assert res.by_position[0].ctr == pytest.approx(0.5)
    assert res.ab_test is not None
    assert res.ab_test.treatment.conversion_rate == pytest.approx(0.3)
    assert res.ab_test.control.conversion_rate == pytest.approx(0.12)
    assert res.ab_test.conversion_lift_pct == pytest.approx(1.5)
    assert res.ab_test.statistically_significant is True
    assert res.ab_test.p_value is not None and res.ab_test.p_value < 0.01
    assert [row.key for row in res.by_method] == ["als_mmr", "fpgrowth", "organic"]
    assert res.by_method[0].views == 5
    assert res.by_method[0].add_to_carts == 3
    assert res.by_method[0].gmv_usd == pytest.approx(80.0)
    assert [row.key for row in res.by_source] == ["personalized", "complement", "organic"]


def test_ab_assignment_and_z_test():
    from recommender.api.ab import assign_ab_group, relative_lift, two_proportion_z_test

    groups = [assign_ab_group(f"u_syn_{i:04d}") for i in range(500)]
    controls = sum(g == "control" for g in groups)
    assert 60 <= controls <= 140
    assert assign_ab_group("u_syn_0001") == assign_ab_group("u_syn_0001")
    z, p = two_proportion_z_test(30, 100, 10, 100)
    assert z is not None and z > 3.0
    assert p is not None and p < 0.005
    assert two_proportion_z_test(0, 0, 1, 10) == (None, None)
    assert relative_lift(0.3, 0.15) == pytest.approx(1.0)
    assert relative_lift(0.3, 0.0) is None
