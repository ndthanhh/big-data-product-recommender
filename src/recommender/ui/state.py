"""Chuyển trạng thái giao diện chỉ tạo sự kiện một lần; gửi lại giữ nguyên nội dung."""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import uuid4

from recommender.schemas import EventCreate
from recommender.ui.client import ApiError


@dataclass
class StoreState:
    user_id: str
    session_id: str = field(default_factory=lambda: uuid4().hex)
    cart_id: str = field(default_factory=lambda: uuid4().hex)
    cart: set[str] = field(default_factory=set)
    selected: str | None = None
    page: int = 0
    pending: dict[str, dict] = field(default_factory=dict)
    failed_events: dict[str, dict] = field(default_factory=dict)
    order_attempt: dict | None = None
    last_order: dict | None = None

    def change_user(self, user_id: str):
        if user_id != self.user_id:
            if self.order_attempt:
                raise ValueError("Hoàn tất đơn hàng đang chờ trước khi đổi người dùng")
            self.user_id = user_id
            self.session_id = uuid4().hex
            self.cart_id = uuid4().hex
            self.selected = None
            self.cart.clear()
            self.page = 0
            self.last_order = None

    def _queue(self, product_id: str, event_type: str):
        event = EventCreate(
            event_id=str(uuid4()),
            user_id=self.user_id,
            session_id=self.session_id,
            cart_id=self.cart_id if event_type == "add_to_cart" else None,
            product_id=product_id,
            event_type=event_type,
            event_at=datetime.now(UTC),
            source="demo",
        )
        self.pending[event.event_id] = event.model_dump(mode="json")

    def open_product(self, product_id: str):
        self._queue(product_id, "view")
        self.selected = product_id

    def add_to_cart(self, product_id: str | None = None):
        if self.order_attempt:
            return
        product_id = product_id or self.selected
        if product_id and product_id not in self.cart:
            self._queue(product_id, "add_to_cart")
            self.cart.add(product_id)

    def clear_cart(self):
        if self.order_attempt:
            return
        self.cart.clear()
        self.cart_id = uuid4().hex

    def checkout(self, client):
        if not self.cart and not self.order_attempt:
            return None
        if self.order_attempt is None:
            self.order_attempt = {
                "order_id": str(uuid4()),
                "user_id": self.user_id,
                "session_id": self.session_id,
                "cart_id": self.cart_id,
                "product_ids": sorted(self.cart),
            }
        self.flush(client)
        if self.pending:
            raise ApiError("Sự kiện trong giỏ chưa gửi xong; thử đặt hàng lại")
        try:
            result = client.request("POST", "/api/v1/orders", json=self.order_attempt)
        except ApiError as exc:
            if not exc.retryable:
                self.order_attempt = None
            raise
        if (
            result.get("order_id") != self.order_attempt["order_id"]
            or result.get("status") != "completed"
        ):
            raise ApiError("Chưa xác nhận được đơn hàng; thử lại")
        self.last_order = result
        self.order_attempt = None
        self.cart.clear()
        self.cart_id = uuid4().hex
        return result

    def flush(self, client):
        for event_id, payload in list(self.pending.items()):
            # Rerun có thể đã xử lý event trong lúc lượt gửi này đang chờ API.
            if event_id not in self.pending:
                continue
            try:
                result = client.request("POST", "/api/v1/events", json=payload)
            except ApiError as exc:
                if exc.retryable:
                    raise
                self.failed_events[event_id] = {
                    "payload": payload,
                    "code": exc.code,
                    "message": str(exc),
                }
                self.pending.pop(event_id, None)
                continue
            if result.get("event_id") != event_id:
                raise ValueError("API returned a different event ID")
            self.pending.pop(event_id, None)
