"""Checkout demo: complete an order and record purchase events atomically."""

from datetime import UTC, datetime
from uuid import NAMESPACE_URL, uuid5

import psycopg
from fastapi import APIRouter, Request, Response

from recommender.api.ab import assign_ab_group
from recommender.api.db import active_run, connect
from recommender.api.errors import error
from recommender.api.migrate import migrate
from recommender.schemas import OrderCreate, OrderResponse

router = APIRouter(prefix="/api/v1/orders")


def _resolved_ab(order: OrderCreate) -> str:
    return order.ab_group or assign_ab_group(order.user_id)


def _existing(conn, order: OrderCreate) -> OrderResponse | None:
    row = conn.execute(
        "SELECT user_id,session_id,cart_id,status,created_at,ab_group FROM orders WHERE order_id=%s",
        (order.order_id,),
    ).fetchone()
    if row is None:
        return None
    item_rows = conn.execute(
        "SELECT product_id,recommendation_source,recommendation_method,rec_request_id,rec_position FROM order_items WHERE order_id=%s ORDER BY product_id",
        (order.order_id,),
    ).fetchall()
    items = [r[0] for r in item_rows]
    existing_attrs = {
        r[0]: (r[1], r[2], str(r[3]) if r[3] is not None else None, r[4])
        for r in item_rows
    }
    if (row[0], row[1], row[2], row[5], items, existing_attrs) != (
        order.user_id,
        order.session_id,
        order.cart_id,
        _resolved_ab(order),
        order.product_ids,
        order.trace_attribution_map(),
    ):
        raise error(409, "ORDER_ID_CONFLICT", "Mã đơn đã được dùng cho nội dung khác")
    return OrderResponse(
        order_id=order.order_id,
        status="completed",
        product_ids=items,
        created_at=row[4],
    )


def _write_order(database_url: str, order: OrderCreate) -> tuple[int, OrderResponse]:
    with connect(database_url) as conn:
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
            ("order:" + order.order_id,),
        )
        existing = _existing(conn, order)
        if existing is not None:
            return 200, existing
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
        group = _resolved_ab(order)
        conn.execute(
            "INSERT INTO orders(order_id,user_id,session_id,cart_id,catalog_run_id,ab_group,status,created_at) VALUES (%s,%s,%s,%s,%s,%s,'completed',%s)",
            (
                order.order_id,
                order.user_id,
                order.session_id,
                order.cart_id,
                run,
                group,
                instant,
            ),
        )
        attributions = order.trace_attribution_map()
        for product_id in order.product_ids:
            rec_source, rec_method, rec_request_id, rec_position = attributions[product_id]
            conn.execute(
                "INSERT INTO order_items(order_id,catalog_run_id,product_id,recommendation_source,recommendation_method,rec_request_id,rec_position) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                (
                    order.order_id,
                    run,
                    product_id,
                    rec_source,
                    rec_method,
                    rec_request_id,
                    rec_position,
                ),
            )
            purchase_id = uuid5(
                NAMESPACE_URL, f"demo-purchase:{order.order_id}:{product_id}"
            )
            conn.execute(
                "INSERT INTO events(event_id,user_id,session_id,product_id,event_type,event_at,source,cart_id,recommendation_source,recommendation_method,rec_request_id,rec_position,ab_group,catalog_run_id) VALUES (%s,%s,%s,%s,'purchase',%s,'demo',%s,%s,%s,%s,%s,%s,%s)",
                (
                    purchase_id,
                    order.user_id,
                    order.session_id,
                    product_id,
                    instant,
                    order.cart_id,
                    rec_source,
                    rec_method,
                    rec_request_id,
                    rec_position,
                    group,
                    run,
                ),
            )
    return 201, OrderResponse(
        order_id=order.order_id,
        status="completed",
        product_ids=order.product_ids,
        created_at=instant,
    )


@router.post("", response_model=OrderResponse, status_code=201)
def create_order(request: Request, order: OrderCreate, response: Response):
    database_url = request.app.state.database_url
    try:
        status_code, body = _write_order(database_url, order)
    except psycopg.errors.UndefinedColumn:
        migrate(database_url)
        status_code, body = _write_order(database_url, order)
    response.status_code = status_code
    return body
