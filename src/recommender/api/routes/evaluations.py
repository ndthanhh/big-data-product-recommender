"""Đọc báo cáo benchmark offline và thống kê mua hàng / quy kết / A/B test từ PostgreSQL."""

from typing import Annotated

import psycopg
from fastapi import APIRouter, Query, Request

from recommender.api.ab import relative_lift, two_proportion_z_test
from recommender.api.db import connect
from recommender.api.errors import error
from recommender.api.migrate import migrate
from recommender.config import get_settings
from recommender.evaluation.report import latest_summary
from recommender.pipeline.lake import LakeStore, lake_store
from recommender.schemas import (
    AbGroupMetrics,
    AbTestSummary,
    ConversionBreakdownRow,
    OnlineConversionResponse,
    PathId,
    PositionPerformanceRow,
)

router = APIRouter(prefix="/api/v1/evaluations")


def evaluation_store() -> LakeStore:
    return lake_store(get_settings())


@router.get("/latest")
def latest(request: Request):
    report = latest_summary(evaluation_store())
    if report is None:
        raise error(404, "EVALUATION_NOT_FOUND", "Chưa có báo cáo đánh giá offline")
    return report


_PRICE_SQL = (
    "CASE WHEN (p.attributes->>'price') ~ '^[0-9]+(\\.[0-9]+)?$' "
    "THEN (p.attributes->>'price')::double precision ELSE 0.0 END"
)
_POSITION_BUCKET_SQL = (
    "CASE "
    "WHEN pos = 1 THEN '#1' "
    "WHEN pos BETWEEN 2 AND 3 THEN '#2–3' "
    "WHEN pos BETWEEN 4 AND 5 THEN '#4–5' "
    "WHEN pos BETWEEN 6 AND 10 THEN '#6–10' "
    "ELSE '#11+' END"
)
_POSITION_ORDER = {"#1": 0, "#2–3": 1, "#4–5": 2, "#6–10": 3, "#11+": 4}


def _merge_breakdown(
    event_rows: list[tuple[object, ...]], order_rows: list[tuple[object, ...]]
) -> list[ConversionBreakdownRow]:
    merged: dict[str, dict[str, int | float]] = {}
    for row in event_rows:
        key = str(row[0])
        merged[key] = {
            "views": int(row[1] or 0),
            "add_to_carts": int(row[2] or 0),
            "items_sold": 0,
            "buyers": 0,
            "orders": 0,
            "gmv_usd": 0.0,
        }
    for row in order_rows:
        key = str(row[0])
        entry = merged.setdefault(
            key,
            {
                "views": 0,
                "add_to_carts": 0,
                "items_sold": 0,
                "buyers": 0,
                "orders": 0,
                "gmv_usd": 0.0,
            },
        )
        entry["items_sold"] = int(row[1] or 0)
        entry["buyers"] = int(row[2] or 0)
        entry["orders"] = int(row[3] or 0)
        entry["gmv_usd"] = round(float(row[4] or 0.0), 2)
    return [
        ConversionBreakdownRow(
            key=key,
            views=int(values["views"]),
            add_to_carts=int(values["add_to_carts"]),
            items_sold=int(values["items_sold"]),
            buyers=int(values["buyers"]),
            orders=int(values["orders"]),
            gmv_usd=float(values["gmv_usd"]),
        )
        for key, values in sorted(
            merged.items(),
            key=lambda item: (
                item[0] == "organic",
                -int(item[1]["items_sold"]),
                -int(item[1]["add_to_carts"]),
                -int(item[1]["views"]),
                item[0],
            ),
        )
    ]


def _build_ab_summary(
    user_rows: list[tuple[object, ...]],
    order_rows: list[tuple[object, ...]],
    imp_rows: list[tuple[object, ...]],
    click_rows: list[tuple[object, ...]],
) -> AbTestSummary | None:
    users_by_group = {str(r[0]): int(r[1] or 0) for r in user_rows}
    if not any(users_by_group.values()) and not order_rows and not imp_rows:
        return None
    orders_by_group = {
        str(r[0]): (
            int(r[1] or 0),
            int(r[2] or 0),
            int(r[3] or 0),
            round(float(r[4] or 0.0), 2),
        )
        for r in order_rows
    }
    imp_by_group = {str(r[0]): int(r[1] or 0) for r in imp_rows}
    click_by_group = {str(r[0]): int(r[1] or 0) for r in click_rows}

    def group_metrics(group: str) -> AbGroupMetrics:
        users = users_by_group.get(group, 0)
        buyers, orders, items_sold, gmv = orders_by_group.get(group, (0, 0, 0, 0.0))
        impressions = imp_by_group.get(group, 0)
        rec_clicks = click_by_group.get(group, 0)
        return AbGroupMetrics(
            ab_group=group,  # type: ignore[arg-type]
            users=users,
            buyers=buyers,
            conversion_rate=(buyers / users) if users > 0 else None,
            orders=orders,
            items_sold=items_sold,
            items_per_order=(items_sold / orders) if orders > 0 else None,
            gmv_usd=gmv,
            revenue_per_user=(gmv / users) if users > 0 else None,
            aov_usd=(gmv / orders) if orders > 0 else None,
            impressions=impressions,
            rec_clicks=rec_clicks,
            ctr=(rec_clicks / impressions) if impressions > 0 else None,
        )

    treatment = group_metrics("treatment")
    control = group_metrics("control")
    z_score, p_value = two_proportion_z_test(
        treatment.buyers, treatment.users, control.buyers, control.users
    )
    return AbTestSummary(
        treatment=treatment,
        control=control,
        conversion_lift_pct=relative_lift(
            treatment.conversion_rate, control.conversion_rate
        ),
        revenue_per_user_lift_pct=relative_lift(
            treatment.revenue_per_user, control.revenue_per_user
        ),
        aov_lift_pct=relative_lift(treatment.aov_usd, control.aov_usd),
        items_per_order_lift_pct=relative_lift(
            treatment.items_per_order, control.items_per_order
        ),
        ctr_lift_pct=relative_lift(treatment.ctr, control.ctr),
        z_score=z_score,
        p_value=p_value,
        statistically_significant=(p_value is not None and p_value < 0.05),
    )


def _merge_positions(
    imp_rows: list[tuple[object, ...]],
    click_rows: list[tuple[object, ...]],
    order_rows: list[tuple[object, ...]],
) -> list[PositionPerformanceRow]:
    buckets: dict[str, dict[str, int | float]] = {}

    def entry(key: str) -> dict[str, int | float]:
        return buckets.setdefault(
            key, {"impressions": 0, "clicks": 0, "items_sold": 0, "gmv_usd": 0.0}
        )

    for row in imp_rows:
        entry(str(row[0]))["impressions"] = int(row[1] or 0)
    for row in click_rows:
        entry(str(row[0]))["clicks"] = int(row[1] or 0)
    for row in order_rows:
        item = entry(str(row[0]))
        item["items_sold"] = int(row[1] or 0)
        item["gmv_usd"] = round(float(row[2] or 0.0), 2)
    return [
        PositionPerformanceRow(
            position_bucket=bucket,
            impressions=int(vals["impressions"]),
            clicks=int(vals["clicks"]),
            ctr=(
                int(vals["clicks"]) / int(vals["impressions"])
                if int(vals["impressions"]) > 0
                else None
            ),
            items_sold=int(vals["items_sold"]),
            gmv_usd=float(vals["gmv_usd"]),
        )
        for bucket, vals in sorted(
            buckets.items(), key=lambda pair: _POSITION_ORDER.get(pair[0], 99)
        )
    ]


def _query_conversion(
    database_url: str, run_id: PathId | None, window_hours: int = 24
) -> OnlineConversionResponse:
    order_where = "WHERE o.catalog_run_id = %s" if run_id is not None else ""
    event_where = "WHERE e.catalog_run_id = %s" if run_id is not None else ""
    imp_where = "WHERE ri.run_id = %s" if run_id is not None else ""
    params: tuple[object, ...] = (run_id,) if run_id is not None else ()
    attr_where = "WHERE o.catalog_run_id = %s" if run_id is not None else ""
    with connect(database_url) as conn:
        event_summary = conn.execute(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE e.event_type = 'view'),
                COUNT(*) FILTER (WHERE e.event_type = 'view' AND e.recommendation_source <> 'organic'),
                COUNT(*) FILTER (WHERE e.event_type = 'add_to_cart'),
                COUNT(*) FILTER (WHERE e.event_type = 'add_to_cart' AND e.recommendation_source <> 'organic')
            FROM events e
            {event_where}
            """,
            params,
        ).fetchone()
        order_summary = conn.execute(
            f"""
            SELECT
                COUNT(DISTINCT o.order_id),
                COUNT(DISTINCT o.order_id) FILTER (WHERE oi.recommendation_source <> 'organic'),
                COUNT(DISTINCT o.user_id),
                COUNT(DISTINCT o.user_id) FILTER (WHERE oi.recommendation_source <> 'organic'),
                COUNT(*),
                COUNT(*) FILTER (WHERE oi.recommendation_source <> 'organic'),
                COUNT(DISTINCT oi.product_id) FILTER (WHERE oi.recommendation_source <> 'organic'),
                COALESCE(SUM({_PRICE_SQL}), 0.0),
                COALESCE(SUM({_PRICE_SQL}) FILTER (WHERE oi.recommendation_source <> 'organic'), 0.0)
            FROM orders o
            JOIN order_items oi ON oi.order_id = o.order_id
            LEFT JOIN products p ON p.run_id = oi.catalog_run_id AND p.product_id = oi.product_id
            {order_where}
            """,
            params,
        ).fetchone()
        event_by_method = conn.execute(
            f"""
            SELECT
                COALESCE(e.recommendation_method, 'organic') AS key,
                COUNT(*) FILTER (WHERE e.event_type = 'view') AS views,
                COUNT(*) FILTER (WHERE e.event_type = 'add_to_cart') AS add_to_carts
            FROM events e
            {event_where}
            GROUP BY COALESCE(e.recommendation_method, 'organic')
            """,
            params,
        ).fetchall()
        order_by_method = conn.execute(
            f"""
            SELECT
                COALESCE(oi.recommendation_method, 'organic') AS key,
                COUNT(*) AS items_sold,
                COUNT(DISTINCT o.user_id) AS buyers,
                COUNT(DISTINCT o.order_id) AS orders,
                COALESCE(SUM({_PRICE_SQL}), 0.0) AS gmv_usd
            FROM orders o
            JOIN order_items oi ON oi.order_id = o.order_id
            LEFT JOIN products p ON p.run_id = oi.catalog_run_id AND p.product_id = oi.product_id
            {order_where}
            GROUP BY COALESCE(oi.recommendation_method, 'organic')
            """,
            params,
        ).fetchall()
        event_by_source = conn.execute(
            f"""
            SELECT
                e.recommendation_source AS key,
                COUNT(*) FILTER (WHERE e.event_type = 'view') AS views,
                COUNT(*) FILTER (WHERE e.event_type = 'add_to_cart') AS add_to_carts
            FROM events e
            {event_where}
            GROUP BY e.recommendation_source
            """,
            params,
        ).fetchall()
        order_by_source = conn.execute(
            f"""
            SELECT
                oi.recommendation_source AS key,
                COUNT(*) AS items_sold,
                COUNT(DISTINCT o.user_id) AS buyers,
                COUNT(DISTINCT o.order_id) AS orders,
                COALESCE(SUM({_PRICE_SQL}), 0.0) AS gmv_usd
            FROM orders o
            JOIN order_items oi ON oi.order_id = o.order_id
            LEFT JOIN products p ON p.run_id = oi.catalog_run_id AND p.product_id = oi.product_id
            {order_where}
            GROUP BY oi.recommendation_source
            """,
            params,
        ).fetchall()

        imp_row = conn.execute(
            f"SELECT COUNT(*) FROM recommendation_impressions ri {imp_where}",
            params,
        ).fetchone()
        attr_row = conn.execute(
            f"""
            WITH classified AS (
                SELECT
                    o.order_id,
                    o.user_id,
                    ({_PRICE_SQL}) AS price_usd,
                    CASE
                        WHEN oi.recommendation_source <> 'organic' AND (
                            oi.rec_request_id IS NULL OR EXISTS (
                                SELECT 1 FROM recommendation_impressions ri
                                WHERE ri.rec_request_id = oi.rec_request_id
                                  AND ri.product_id = oi.product_id
                                  AND ri.created_at <= o.created_at
                                  AND ri.created_at >= o.created_at - make_interval(hours => %s)
                            ) OR NOT EXISTS (
                                SELECT 1 FROM recommendation_impressions ri2
                                WHERE ri2.rec_request_id = oi.rec_request_id
                            )
                        ) THEN 'direct'
                        WHEN oi.recommendation_source = 'organic' AND EXISTS (
                            SELECT 1 FROM recommendation_impressions ri
                            WHERE ri.user_id = o.user_id
                              AND ri.product_id = oi.product_id
                              AND ri.created_at <= o.created_at
                              AND ri.created_at >= o.created_at - make_interval(hours => %s)
                        ) THEN 'view_through'
                        WHEN oi.recommendation_source <> 'organic' AND EXISTS (
                            SELECT 1 FROM recommendation_impressions ri
                            WHERE ri.user_id = o.user_id
                              AND ri.product_id = oi.product_id
                              AND ri.created_at <= o.created_at
                              AND ri.created_at >= o.created_at - make_interval(hours => %s)
                        ) THEN 'view_through'
                        WHEN oi.recommendation_source <> 'organic' THEN 'direct'
                        ELSE 'organic'
                    END AS attr_kind
                FROM orders o
                JOIN order_items oi ON oi.order_id = o.order_id
                LEFT JOIN products p ON p.run_id = oi.catalog_run_id AND p.product_id = oi.product_id
                {attr_where}
            )
            SELECT
                COUNT(DISTINCT order_id) FILTER (WHERE attr_kind = 'direct'),
                COUNT(DISTINCT user_id) FILTER (WHERE attr_kind = 'direct'),
                COUNT(*) FILTER (WHERE attr_kind = 'direct'),
                COALESCE(SUM(price_usd) FILTER (WHERE attr_kind = 'direct'), 0.0),
                COUNT(DISTINCT order_id) FILTER (WHERE attr_kind = 'view_through'),
                COUNT(DISTINCT user_id) FILTER (WHERE attr_kind = 'view_through'),
                COUNT(*) FILTER (WHERE attr_kind = 'view_through'),
                COALESCE(SUM(price_usd) FILTER (WHERE attr_kind = 'view_through'), 0.0),
                COUNT(*) FILTER (WHERE attr_kind = 'organic'),
                COALESCE(SUM(price_usd) FILTER (WHERE attr_kind = 'organic'), 0.0)
            FROM classified
            """,
            (window_hours, window_hours, window_hours, *params),
        ).fetchone()
        pos_imp_rows = conn.execute(
            f"""
            SELECT {_POSITION_BUCKET_SQL.replace('pos', 'ri.position')} AS bucket, COUNT(*)
            FROM recommendation_impressions ri
            {imp_where}
            GROUP BY 1
            """,
            params,
        ).fetchall()
        pos_click_rows = conn.execute(
            f"""
            SELECT {_POSITION_BUCKET_SQL.replace('pos', 'e.rec_position')} AS bucket, COUNT(*)
            FROM events e
            {event_where + (' AND ' if event_where else 'WHERE ')}e.event_type = 'view' AND e.rec_position IS NOT NULL
            GROUP BY 1
            """,
            params,
        ).fetchall()
        pos_order_rows = conn.execute(
            f"""
            SELECT {_POSITION_BUCKET_SQL.replace('pos', 'oi.rec_position')} AS bucket,
                   COUNT(*), COALESCE(SUM({_PRICE_SQL}), 0.0)
            FROM orders o
            JOIN order_items oi ON oi.order_id = o.order_id
            LEFT JOIN products p ON p.run_id = oi.catalog_run_id AND p.product_id = oi.product_id
            {order_where + (' AND ' if order_where else 'WHERE ')}oi.rec_position IS NOT NULL
            GROUP BY 1
            """,
            params,
        ).fetchall()
        ab_users = conn.execute(
            f"""
            SELECT ab_group, COUNT(DISTINCT user_id) FROM (
                SELECT ri.ab_group, ri.user_id FROM recommendation_impressions ri
                {imp_where + (' AND ' if imp_where else 'WHERE ')}ri.user_id IS NOT NULL
                UNION
                SELECT e.ab_group, e.user_id FROM events e
                {event_where + (' AND ' if event_where else 'WHERE ')}e.user_id IS NOT NULL
                UNION
                SELECT o.ab_group, o.user_id FROM orders o
                {order_where + (' AND ' if order_where else 'WHERE ')}o.user_id IS NOT NULL
            ) u
            GROUP BY ab_group
            """,
            (*params, *params, *params),
        ).fetchall()
        ab_orders = conn.execute(
            f"""
            SELECT
                o.ab_group,
                COUNT(DISTINCT o.user_id) AS buyers,
                COUNT(DISTINCT o.order_id) AS orders,
                COUNT(*) AS items_sold,
                COALESCE(SUM({_PRICE_SQL}), 0.0) AS gmv_usd
            FROM orders o
            JOIN order_items oi ON oi.order_id = o.order_id
            LEFT JOIN products p ON p.run_id = oi.catalog_run_id AND p.product_id = oi.product_id
            {order_where}
            GROUP BY o.ab_group
            """,
            params,
        ).fetchall()
        ab_impressions = conn.execute(
            f"SELECT ri.ab_group, COUNT(*) FROM recommendation_impressions ri {imp_where} GROUP BY ri.ab_group",
            params,
        ).fetchall()
        ab_clicks = conn.execute(
            f"""
            SELECT e.ab_group, COUNT(*)
            FROM events e
            {event_where + (' AND ' if event_where else 'WHERE ')}e.event_type = 'view' AND e.recommendation_source <> 'organic'
            GROUP BY e.ab_group
            """,
            params,
        ).fetchall()

    total_views, attributed_views, total_add_to_carts, attributed_add_to_carts = (
        int(value or 0) for value in event_summary
    )
    (
        total_orders,
        attributed_orders,
        total_buyers,
        attributed_buyers,
        total_items,
        attributed_items,
        distinct_products,
    ) = (int(value or 0) for value in order_summary[:7])
    total_gmv = round(float(order_summary[7] or 0.0), 2)
    attributed_gmv = round(float(order_summary[8] or 0.0), 2)
    total_impressions = int(imp_row[0] or 0) if imp_row else 0
    if attr_row:
        direct_orders, direct_buyers, direct_items = (int(v or 0) for v in attr_row[:3])
        direct_gmv = round(float(attr_row[3] or 0.0), 2)
        vt_orders, vt_buyers, vt_items = (int(v or 0) for v in attr_row[4:7])
        vt_gmv = round(float(attr_row[7] or 0.0), 2)
        pure_org_items = int(attr_row[8] or 0)
        pure_org_gmv = round(float(attr_row[9] or 0.0), 2)
    else:
        direct_orders, direct_buyers, direct_items = attributed_orders, attributed_buyers, attributed_items
        direct_gmv = attributed_gmv
        vt_orders = vt_buyers = vt_items = 0
        vt_gmv = 0.0
        pure_org_items = max(0, total_items - attributed_items)
        pure_org_gmv = round(max(0.0, total_gmv - attributed_gmv), 2)

    return OnlineConversionResponse(
        attribution_window_hours=window_hours,
        total_impressions=total_impressions,
        ctr=(attributed_views / total_impressions) if total_impressions > 0 else None,
        total_views=total_views,
        attributed_views=attributed_views,
        view_attribution_rate=(
            attributed_views / total_views if total_views > 0 else None
        ),
        total_add_to_carts=total_add_to_carts,
        attributed_add_to_carts=attributed_add_to_carts,
        add_to_cart_attribution_rate=(
            attributed_add_to_carts / total_add_to_carts
            if total_add_to_carts > 0
            else None
        ),
        total_orders=total_orders,
        attributed_orders=attributed_orders,
        order_attribution_rate=(
            attributed_orders / total_orders if total_orders > 0 else None
        ),
        total_buyers=total_buyers,
        attributed_buyers=attributed_buyers,
        buyer_conversion_rate=(
            attributed_buyers / total_buyers if total_buyers > 0 else None
        ),
        total_items_sold=total_items,
        attributed_items_sold=attributed_items,
        item_attribution_rate=(
            attributed_items / total_items if total_items > 0 else None
        ),
        distinct_attributed_products=distinct_products,
        total_gmv_usd=total_gmv,
        attributed_gmv_usd=attributed_gmv,
        gmv_attribution_rate=(
            attributed_gmv / total_gmv if total_gmv > 0 else None
        ),
        avg_order_value_usd=(
            round(total_gmv / total_orders, 2) if total_orders > 0 else None
        ),
        direct_orders=direct_orders,
        direct_buyers=direct_buyers,
        direct_items_sold=direct_items,
        direct_gmv_usd=direct_gmv,
        view_through_orders=vt_orders,
        view_through_buyers=vt_buyers,
        view_through_items_sold=vt_items,
        view_through_gmv_usd=vt_gmv,
        pure_organic_items_sold=pure_org_items,
        pure_organic_gmv_usd=pure_org_gmv,
        by_method=_merge_breakdown(event_by_method, order_by_method),
        by_source=_merge_breakdown(event_by_source, order_by_source),
        by_position=_merge_positions(pos_imp_rows, pos_click_rows, pos_order_rows),
        ab_test=_build_ab_summary(ab_users, ab_orders, ab_impressions, ab_clicks),
    )


@router.get("/conversion", response_model=OnlineConversionResponse)
def conversion(
    request: Request,
    run_id: PathId | None = None,
    window_hours: Annotated[int, Query(ge=1, le=720)] = 24,
):
    database_url = request.app.state.database_url
    try:
        return _query_conversion(database_url, run_id, window_hours=window_hours)
    except (psycopg.errors.UndefinedColumn, psycopg.errors.UndefinedTable):
        migrate(database_url)
        return _query_conversion(database_url, run_id, window_hours=window_hours)


@router.get("/ab-test", response_model=AbTestSummary)
def ab_test(request: Request, run_id: PathId | None = None):
    summary = conversion(request, run_id=run_id).ab_test
    if summary is None:
        return AbTestSummary(
            treatment=AbGroupMetrics(ab_group="treatment"),
            control=AbGroupMetrics(ab_group="control"),
        )
    return summary
