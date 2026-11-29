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
