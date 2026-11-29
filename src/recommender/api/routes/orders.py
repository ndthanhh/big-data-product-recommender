"""Checkout demo: complete an order and record purchase events atomically."""

from datetime import UTC, datetime
from uuid import NAMESPACE_URL, uuid5

from fastapi import APIRouter, Request, Response

from recommender.api.db import active_run, connect
from recommender.api.errors import error
from recommender.schemas import OrderCreate, OrderResponse

router = APIRouter(prefix="/api/v1/orders")


def _existing(conn, order: OrderCreate) -> OrderResponse | None:
    row = conn.execute(
        "SELECT user_id,session_id,cart_id,status,created_at FROM orders WHERE order_id=%s",
        (order.order_id,),
    ).fetchone()
    if row is None:
        return None
    items = sorted(
        r[0]
        for r in conn.execute(
            "SELECT product_id FROM order_items WHERE order_id=%s",
            (order.order_id,),
        )
    )
    if (row[0], row[1], row[2], items) != (
        order.user_id,
        order.session_id,
        order.cart_id,
        order.product_ids,
    ):
        raise error(409, "ORDER_ID_CONFLICT", "Mã đơn đã được dùng cho nội dung khác")
    return OrderResponse(
        order_id=order.order_id,
        status="completed",
        product_ids=items,
        created_at=row[4],
    )


@router.post("", response_model=OrderResponse, status_code=201)
def create_order(request: Request, order: OrderCreate, response: Response):
    with connect(request.app.state.database_url) as conn:
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
            ("order:" + order.order_id,),
        )
        existing = _existing(conn, order)
        if existing is not None:
            response.status_code = 200
            return existing
        for key in sorted(("session:" + order.session_id, "cart:" + order.cart_id)):
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (key,))
        if conn.execute(
            "SELECT 1 FROM orders WHERE cart_id=%s", (order.cart_id,)
        ).fetchone():
            raise error(409, "ORDER_ID_CONFLICT", "Giỏ này đã được đặt hàng")
        if (
            conn.execute(
                "SELECT 1 FROM events WHERE session_id=%s AND user_id<>%s LIMIT 1",
                (order.session_id, order.user_id),
            ).fetchone()
            or conn.execute(
                "SELECT 1 FROM orders WHERE session_id=%s AND user_id<>%s LIMIT 1",
                (order.session_id, order.user_id),
            ).fetchone()
            or conn.execute(
                "SELECT 1 FROM events WHERE cart_id=%s AND (user_id<>%s OR session_id<>%s) LIMIT 1",
                (order.cart_id, order.user_id, order.session_id),
            ).fetchone()
        ):
            raise error(409, "IDENTITY_CONFLICT", "Session hoặc giỏ thuộc user khác")
        run = active_run(conn)
        found = {
            row[0]
            for row in conn.execute(
                "SELECT product_id FROM products WHERE run_id=%s AND product_id = ANY(%s::text[])",
                (run, order.product_ids),
            )
        }
        if found != set(order.product_ids):
            raise error(
                404, "PRODUCT_NOT_FOUND", "Giỏ có sản phẩm không còn trong danh mục"
            )
        instant = datetime.now(UTC)
        conn.execute(
            "INSERT INTO orders(order_id,user_id,session_id,cart_id,catalog_run_id,status,created_at) VALUES (%s,%s,%s,%s,%s,'completed',%s)",
            (
                order.order_id,
                order.user_id,
                order.session_id,
                order.cart_id,
                run,
                instant,
            ),
        )
        for product_id in order.product_ids:
            conn.execute(
                "INSERT INTO order_items(order_id,catalog_run_id,product_id) VALUES (%s,%s,%s)",
                (order.order_id, run, product_id),
            )
            purchase_id = uuid5(
                NAMESPACE_URL, f"demo-purchase:{order.order_id}:{product_id}"
            )
            conn.execute(
                "INSERT INTO events(event_id,user_id,session_id,product_id,event_type,event_at,source,cart_id,catalog_run_id) VALUES (%s,%s,%s,%s,'purchase',%s,'demo',%s,%s)",
                (
                    purchase_id,
                    order.user_id,
                    order.session_id,
                    product_id,
                    instant,
                    order.cart_id,
                    run,
                ),
            )
    return OrderResponse(
        order_id=order.order_id,
        status="completed",
        product_ids=order.product_ids,
        created_at=instant,
    )
