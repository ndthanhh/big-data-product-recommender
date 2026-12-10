"""Sự kiện demo bất biến, gửi lại an toàn, có khóa quyền sở hữu trong phạm vi giao dịch."""

import psycopg
from fastapi import APIRouter, Request, Response
from psycopg.rows import dict_row

from recommender.api.ab import assign_ab_group
from recommender.api.db import active_run, connect
from recommender.api.errors import error
from recommender.api.migrate import migrate
from recommender.schemas import EventCreate, EventResponse

router = APIRouter(prefix="/api/v1/events")
EVENT_COLUMNS = (
    "event_id,user_id,session_id,product_id,event_type,event_at,source,cart_id,"
    "recommendation_source,recommendation_method,rec_request_id,rec_position,ab_group"
)


def _resolved_ab(event: EventCreate) -> str:
    return event.ab_group or assign_ab_group(event.user_id)


def _existing(conn, event: EventCreate):
    with conn.cursor(row_factory=dict_row) as cur:
        row = cur.execute(
            f"SELECT {EVENT_COLUMNS} FROM events WHERE event_id=%s", (event.event_id,)
        ).fetchone()
    if row is None:
        return False
    row["event_id"] = str(row["event_id"])
    if row.get("rec_request_id") is not None:
        row["rec_request_id"] = str(row["rec_request_id"])
    expected = event.model_copy(update={"ab_group": _resolved_ab(event)})
    if EventCreate.model_validate(row) != expected:
        raise error(409, "EVENT_ID_CONFLICT", "event_id đã tồn tại với nội dung khác")
    return True


def _write_event(database_url: str, event: EventCreate) -> bool:
    retry = False
    with connect(database_url) as conn:
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
            ("event:" + event.event_id,),
        )
        if _existing(conn, event):
            retry = True
        else:
            if event.event_type in {"click", "purchase"}:
                raise error(422, "VALIDATION_ERROR", "Chỉ gửi view/add_to_cart; purchase được tạo khi đặt hàng")
            run = active_run(conn)
            if not conn.execute(
                "SELECT 1 FROM products WHERE run_id=%s AND product_id=%s",
                (run, event.product_id),
            ).fetchone():
                raise error(
                    404, "PRODUCT_NOT_FOUND", f"Không có sản phẩm {event.product_id}"
                )
            keys = ["session:" + event.session_id]
            if event.cart_id:
                keys.append("cart:" + event.cart_id)
            for key in sorted(keys):
                conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (key,)
                )
            if event.cart_id and conn.execute(
                "SELECT 1 FROM orders WHERE cart_id=%s LIMIT 1", (event.cart_id,)
            ).fetchone():
                raise error(409, "ORDER_ID_CONFLICT", "Giỏ đã đặt hàng; hãy tạo giỏ mới")
            if conn.execute(
                "SELECT 1 FROM events WHERE session_id=%s AND user_id<>%s LIMIT 1",
                (event.session_id, event.user_id),
            ).fetchone():
                raise error(409, "IDENTITY_CONFLICT", "Session đã thuộc user khác")
            if (
                event.cart_id
                and conn.execute(
                    "SELECT 1 FROM events WHERE cart_id=%s AND (user_id<>%s OR session_id<>%s) LIMIT 1",
                    (event.cart_id, event.user_id, event.session_id),
                ).fetchone()
            ):
                raise error(
                    409, "IDENTITY_CONFLICT", "Giỏ đã thuộc user hoặc session khác"
                )
            payload = event.model_dump()
            payload["ab_group"] = _resolved_ab(event)
            inserted = conn.execute(
                f"INSERT INTO events({EVENT_COLUMNS},catalog_run_id) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(event_id) DO NOTHING RETURNING event_id",
                tuple(payload[key] for key in EVENT_COLUMNS.split(",")) + (run,),
            ).fetchone()
            if inserted is None:
                retry = _existing(conn, event)
    return retry


@router.post("", response_model=EventResponse, status_code=201)
def post_event(request: Request, event: EventCreate, response: Response):
    database_url = request.app.state.database_url
    try:
        retry = _write_event(database_url, event)
    except psycopg.errors.UndefinedColumn:
        migrate(database_url)
        retry = _write_event(database_url, event)
    response.status_code = 200 if retry else 201
    return {"event_id": event.event_id}
