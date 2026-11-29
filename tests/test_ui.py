from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from gold_fixture import make_gold_fixture
from streamlit.testing.v1 import AppTest

from recommender.api.db import connect
from recommender.api.main import create_app
from recommender.pipeline.importer import import_snapshot
from recommender.ui.client import ApiClient, ApiError
from recommender.ui.state import StoreState


def test_add_from_catalog_keeps_current_selection_and_creates_only_cart_event():
    state = StoreState("u1", selected="fixture:viewing")
    state.add_to_cart("bestbuy:1005118")
    assert state.selected == "fixture:viewing"
    assert state.cart == {"bestbuy:1005118"}
    event = next(iter(state.pending.values()))
    assert len(state.pending) == 1
    assert event["product_id"] == "bestbuy:1005118"
    assert event["event_type"] == "add_to_cart"
    assert event["cart_id"] == state.cart_id
    state.add_to_cart("bestbuy:1005118")
    assert len(state.pending) == 1


@pytest.mark.parametrize(
    "value, expected",
    [
        ("28.99", "US$ 28.99"),
        ("0", "Chưa có giá"),
        ("NaN", "Chưa có giá"),
        ("Infinity", "Chưa có giá"),
        ("-1", "Chưa có giá"),
        (None, "Chưa có giá"),
    ],
)
def test_product_price_from_catalog(value, expected):
    from recommender.ui.presentation import price_label

    assert (
        price_label({"source": "bestbuy", "attributes": {"price": value}}) == expected
    )


def test_price_does_not_assume_currency_for_unknown_sources():
    from recommender.ui.presentation import price_label

    assert (
        price_label({"source": "other", "attributes": {"price": "12"}}) == "Chưa có giá"
    )


def test_catalog_cart_button_sends_one_event_without_opening_details(monkeypatch):
    product = {
        "product_id": "bestbuy:1010004",
        "name": "DisplayPort adapter",
        "source": "bestbuy",
        "category_id": "computers_tablets",
        "attributes": {"price": "28.99"},
        "image_url": None,
    }
    sent = []
    monkeypatch.setattr(ApiClient, "products", lambda *a, **kw: [product])
    monkeypatch.setattr(ApiClient, "product", lambda *a, **kw: product)
    monkeypatch.setattr(
        ApiClient,
        "recommendation_products",
        lambda *a, **kw: ({"run_id": "sample", "items": []}, []),
    )

    def request(self, method, path, **kwargs):
        assert method == "POST" and path == "/api/v1/events"
        sent.append(kwargs["json"])
        return {"event_id": kwargs["json"]["event_id"]}

    monkeypatch.setattr(ApiClient, "request", request)
    app = AppTest.from_file(
        str(Path("src/recommender/ui/app.py").resolve()), default_timeout=20
    ).run()
    app.button(key="cart-catalog-bestbuy:1010004").click().run()
    assert not app.exception
    assert app.session_state.store.cart == {"bestbuy:1010004"}
    assert app.session_state.store.selected is None
    assert len(sent) == 1 and sent[0]["event_type"] == "add_to_cart"
    assert app.button(key="cart-catalog-bestbuy:1010004").disabled
    app.run()
    assert not app.exception and len(sent) == 1
    assert any("US$ 28.99" in element.value for element in app.markdown)


def test_user_session_cart_and_retry_uuid():
    state = StoreState("u1")
    session, cart = state.session_id, state.cart_id
    state.open_product("fixture:a")
    pending = list(state.pending)
    assert len(pending) == 1
    assert state.session_id == session and state.cart_id == cart
    state.change_user("u1")
    assert list(state.pending) == pending
    state.change_user("u2")
    assert state.session_id != session and state.cart_id != cart
    assert state.selected is None and not state.cart
    assert list(state.pending) == pending


def test_client_timeout_preserves_pending(monkeypatch):
    state = StoreState("u1")
    state.open_product("fixture:a")
    expected = list(state.pending)

    def failed(*args, **kwargs):
        raise ApiError("Kết nối thất bại")

    monkeypatch.setattr(ApiClient, "request", failed)
    with pytest.raises(ApiError):
        state.flush(ApiClient("http://127.0.0.1:1"))
    assert list(state.pending) == expected


@pytest.mark.parametrize("rejected", [False, True])
def test_overlapping_flushes_acknowledge_same_event_safely(rejected):
    state = StoreState("u1")
    state.open_product("fixture:a")
    original = dict(state.pending)

    class Client:
        nested = False

        def request(self, method, path, json):
            if not self.nested:
                self.nested = True
                # Một lượt gửi khác hoàn tất trong khi lượt đầu đang chờ API.
                state.flush(self)
            if rejected:
                raise ApiError("Removed product", status_code=404, code="NOT_FOUND")
            return {"event_id": json["event_id"]}

    state.flush(Client())
    assert not state.pending
    assert set(state.failed_events) == (set(original) if rejected else set())


def test_flush_preserves_new_events_queued_during_request():
    state = StoreState("u1")
    state.open_product("fixture:a")
    original = dict(state.pending)

    class Client:
        queued = False

        def request(self, method, path, json):
            if not self.queued:
                self.queued = True
                state.open_product("fixture:b")
            return {"event_id": json["event_id"]}

    state.flush(Client())
    assert len(state.pending) == 1
    assert set(state.pending).isdisjoint(original)
    assert all(row["product_id"] == "fixture:b" for row in state.pending.values())


def test_app_rerun_navigation_and_events(db_url, tmp_path, monkeypatch):
    import_snapshot(make_gold_fixture(tmp_path), db_url)
    tc = TestClient(create_app(db_url))

    def request(self, method, path, **kwargs):
        r = tc.request(method, path, **kwargs)
        if r.status_code >= 400:
            raise ApiError(r.json()["detail"]["message"])
        return r.json()

    monkeypatch.setattr(ApiClient, "request", request)
    app = AppTest.from_file(
        str(Path("src/recommender/ui/app.py").resolve()), default_timeout=20
    ).run()
    assert not app.exception

    def count():
        with connect(db_url) as conn:
            return conn.execute("SELECT count(*) FROM events").fetchone()[0]

    assert count() == 0
    app.button(key="catalog-fixture:a").click().run()
    assert not app.exception
    assert count() == 1
    app.run()
    assert count() == 1
    app.button(key="add-cart").click().run()
    assert count() == 2
    app.toggle[0].set_value(False).run()
    assert count() == 2
    app.text_input(key="user-id").set_value("new-user").run()
    assert not app.exception and count() == 2


def test_app_shows_api_error(monkeypatch):
    def failed(*args, **kwargs):
        raise ApiError("Chưa có snapshot phục vụ")

    monkeypatch.setattr(ApiClient, "request", failed)
    app = AppTest.from_file(str(Path("src/recommender/ui/app.py").resolve())).run()
    assert not app.exception
    assert any("snapshot" in element.value for element in app.error)


def test_catalog_and_recommendations_show_product_images(monkeypatch):
    import io

    from PIL import Image

    picture = io.BytesIO()
    Image.new("RGB", (8, 8), "blue").save(picture, format="PNG")
    product = {
        "product_id": "sample:a",
        "name": "Sample camera",
        "category_id": "cameras",
        "image_url": "https://example.test/camera.png",
    }
    monkeypatch.setattr(ApiClient, "products", lambda *a, **kw: [product])
    monkeypatch.setattr(
        ApiClient,
        "recommendation_products",
        lambda *a, **kw: (
            {"run_id": "sample", "items": [{"product_id": "sample:a"}]},
            [({"product_id": "sample:a"}, product)],
        ),
    )

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def raise_for_status(self):
            pass

        def iter_bytes(self):
            yield picture.getvalue()

    monkeypatch.setattr("httpx.stream", lambda *a, **kw: Response())
    app = AppTest.from_file(
        str(Path("src/recommender/ui/app.py").resolve()), default_timeout=20
    ).run()
    assert not app.exception
    assert len(app.get("image")) >= 2


def test_permanent_rejection_does_not_block_other_events():
    state = StoreState("u1")
    state.open_product("fixture:removed")
    rejected = set(state.pending)
    state.change_user("u2")
    state.open_product("fixture:valid")
    valid = set(state.pending) - rejected

    class Client:
        def request(self, method, path, json):
            if json["event_id"] in rejected:
                raise ApiError(
                    "Product no longer exists",
                    status_code=404,
                    code="PRODUCT_NOT_FOUND",
                )
            return {"event_id": json["event_id"]}

    state.flush(Client())
    assert not state.pending
    assert set(state.failed_events) == rejected
    assert valid.isdisjoint(state.failed_events)


def test_clear_cart_starts_new_basket_preserving_queued_ids():
    state = StoreState("u1")
    state.open_product("fixture:a")
    state.add_to_cart()
    old_cart, session = state.cart_id, state.session_id
    state.clear_cart()
    state.open_product("fixture:b")
    state.add_to_cart()
    baskets = [
        row["cart_id"]
        for row in state.pending.values()
        if row["event_type"] == "add_to_cart"
    ]
    assert baskets == [old_cart, state.cart_id]
    assert old_cart != state.cart_id and state.session_id == session


def test_recommendation_metadata_reloads_group_after_snapshot_change(monkeypatch):
    from recommender.ui.client import SnapshotChanged

    client = ApiClient("http://example.test")
    loaded = []

    def fetch():
        run = "old" if not loaded else "new"
        loaded.append(run)
        return {"run_id": run, "items": [{"product_id": "fixture:a"}]}

    def product(product_id, *, run_id=None):
        if run_id == "old":
            raise SnapshotChanged("Changed snapshot")
        return {"product_id": product_id, "name": "New metadata"}

    monkeypatch.setattr(client, "product", product)
    response, products = client.recommendation_products(fetch)
    assert loaded == ["old", "new"] and response["run_id"] == "new"
    assert products[0][1]["name"] == "New metadata"
