"""A demo checkout commits one order and one purchase per product."""

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

from fastapi.testclient import TestClient
from gold_fixture import make_gold_fixture

from recommender.api.db import connect
from recommender.api.main import create_app
from recommender.pipeline.importer import import_snapshot


def checkout(**changes):
    return {
        "order_id": str(uuid4()),
        "user_id": "u_order",
        "session_id": "s_order",
        "cart_id": "c_order",
        "product_ids": ["fixture:a", "fixture:b"],
        **changes,
    }


def test_checkout_creates_purchase_events_atomically_and_retries(db_url, tmp_path):
    import_snapshot(make_gold_fixture(tmp_path), db_url)
    client = TestClient(create_app(db_url))
    payload = checkout()
    first = client.post("/api/v1/orders", json=payload)
    assert first.status_code == 201, first.text
    assert first.json()["status"] == "completed"
    assert first.json()["product_ids"] == payload["product_ids"]
    second = client.post("/api/v1/orders", json=payload)
    assert second.status_code == 200
    assert second.json() == first.json()
    late_cart_event = {"event_id": str(uuid4()), "user_id": payload["user_id"],
                       "session_id": payload["session_id"], "cart_id": payload["cart_id"],
                       "product_id": "fixture:a", "event_type": "add_to_cart",
                       "event_at": "2026-11-29T00:00:00Z", "source": "demo"}
    assert client.post("/api/v1/events", json=late_cart_event).status_code == 409
    assert (
        client.post(
            "/api/v1/orders", json={**payload, "product_ids": ["fixture:a"]}
        ).status_code
        == 409
    )
    assert client.post("/api/v1/orders", json=checkout()).status_code == 409
    with connect(db_url) as conn:
        assert conn.execute("SELECT count(*) FROM orders").fetchone()[0] == 1
        assert conn.execute("SELECT count(*) FROM order_items").fetchone()[0] == 2
        assert conn.execute(
            "SELECT product_id FROM events WHERE event_type='purchase' ORDER BY product_id"
        ).fetchall() == [("fixture:a",), ("fixture:b",)]


def test_missing_product_rolls_back_order_and_direct_purchase_is_rejected(
    db_url, tmp_path
):
    import_snapshot(make_gold_fixture(tmp_path), db_url)
    client = TestClient(create_app(db_url))
    payload = checkout(product_ids=["fixture:a", "fixture:missing"])
    assert client.post("/api/v1/orders", json=payload).status_code == 404
    with connect(db_url) as conn:
        assert conn.execute("SELECT count(*) FROM orders").fetchone()[0] == 0
        assert (
            conn.execute(
                "SELECT count(*) FROM events WHERE event_type='purchase'"
            ).fetchone()[0]
            == 0
        )
    direct = {
        "event_id": str(uuid4()),
        "user_id": "u_order",
        "session_id": "s_order",
        "cart_id": "c_order",
        "product_id": "fixture:a",
        "event_type": "purchase",
        "event_at": "2026-11-29T00:00:00Z",
        "source": "demo",
    }
    assert client.post("/api/v1/events", json=direct).status_code == 422


def test_simultaneous_retry_creates_one_order(db_url, tmp_path):
    import_snapshot(make_gold_fixture(tmp_path), db_url)
    client = TestClient(create_app(db_url))
    payload = checkout()
    with ThreadPoolExecutor(max_workers=2) as pool:
        statuses = list(pool.map(lambda _: client.post("/api/v1/orders", json=payload).status_code, range(2)))
    assert sorted(statuses) == [200, 201]
    with connect(db_url) as conn:
        assert conn.execute("SELECT count(*) FROM orders").fetchone()[0] == 1
        assert conn.execute("SELECT count(*) FROM events WHERE event_type='purchase'").fetchone()[0] == 2


def test_order_attribution_and_online_conversion_endpoint(db_url, tmp_path):
    import_snapshot(make_gold_fixture(tmp_path), db_url)
    client = TestClient(create_app(db_url))

    empty = client.get("/api/v1/evaluations/conversion")
    assert empty.status_code == 200
    assert empty.json()["total_orders"] == 0
    assert empty.json()["buyer_conversion_rate"] is None
    assert empty.json()["item_attribution_rate"] is None

    # User 1 buys 1 personalized (als_mmr) + 1 organic item
    order1 = checkout(
        user_id="u_conv_1",
        session_id="s_conv_1",
        cart_id="c_conv_1",
        product_ids=["fixture:a", "fixture:b"],
        item_attributions=[
            {
                "product_id": "fixture:a",
                "recommendation_source": "personalized",
                "recommendation_method": "als_mmr",
            },
            {
                "product_id": "fixture:b",
                "recommendation_source": "organic",
                "recommendation_method": None,
            },
        ],
    )
    res1 = client.post("/api/v1/orders", json=order1)
    assert res1.status_code == 201, res1.text
    # Idempotent retry with identical attributions -> 200
    assert client.post("/api/v1/orders", json=order1).status_code == 200
    # Conflict if same order_id sent with different attribution -> 409
    conflict = {
        **order1,
        "item_attributions": [
            {
                "product_id": "fixture:a",
                "recommendation_source": "popular",
                "recommendation_method": "popularity",
            }
        ],
    }
    assert client.post("/api/v1/orders", json=conflict).status_code == 409

    # User 2 buys 1 organic item only (omitting item_attributions defaults to organic)
    order2 = checkout(
        user_id="u_conv_2",
        session_id="s_conv_2",
        cart_id="c_conv_2",
        product_ids=["fixture:b"],
    )
    assert client.post("/api/v1/orders", json=order2).status_code == 201

    # User 3 buys 1 complement (fpgrowth) item (same product fixture:a)
    order3 = checkout(
        user_id="u_conv_3",
        session_id="s_conv_3",
        cart_id="c_conv_3",
        product_ids=["fixture:a"],
        item_attributions=[
            {
                "product_id": "fixture:a",
                "recommendation_source": "complement",
                "recommendation_method": "fpgrowth",
            }
        ],
    )
    assert client.post("/api/v1/orders", json=order3).status_code == 201

    # Reject invalid attribution: organic with non-null method
    bad = checkout(
        user_id="u_bad",
        session_id="s_bad",
        cart_id="c_bad",
        product_ids=["fixture:a"],
        item_attributions=[
            {
                "product_id": "fixture:a",
                "recommendation_source": "organic",
                "recommendation_method": "als_mmr",
            }
        ],
    )
    assert client.post("/api/v1/orders", json=bad).status_code == 422

    stats = client.get("/api/v1/evaluations/conversion")
    assert stats.status_code == 200
    body = stats.json()
    assert body["total_orders"] == 3
    assert body["total_buyers"] == 3
    assert body["attributed_buyers"] == 2
    assert body["buyer_conversion_rate"] == 2 / 3
    assert body["total_items_sold"] == 4
    assert body["attributed_items_sold"] == 2
    assert body["item_attribution_rate"] == 0.5
    assert body["distinct_attributed_products"] == 1
    by_method = {row["key"]: row for row in body["by_method"]}
    assert by_method["als_mmr"]["items_sold"] == 1
    assert by_method["als_mmr"]["buyers"] == 1
    assert by_method["als_mmr"]["orders"] == 1
    assert by_method["fpgrowth"]["items_sold"] == 1
    assert by_method["organic"]["items_sold"] == 2
    assert body["attributed_orders"] == 2
