"""Ba ngữ cảnh gợi ý dùng chung snapshot nhất quán của yêu cầu kèm truy vết A/B & impression."""

from uuid import uuid4

import psycopg
from fastapi import APIRouter, Query, Request

from recommender.api import recommendations as serving
from recommender.api.ab import assign_ab_group
from recommender.api.db import connect, read_snapshot
from recommender.api.errors import error
from recommender.api.migrate import migrate
from recommender.api.routes.products import product_rows
from recommender.schemas import (
    AbGroup,
    BusinessId,
    ComplementsRequest,
    PersonalizedQuery,
    Placement,
    ProductId,
    Recommendation,
    RecommendationResponse,
    SubstitutesQuery,
)

router = APIRouter(prefix="/api/v1/recommendations")


def _log_impressions(
    database_url: str,
    *,
    rec_request_id: str,
    run_id: str,
    user_id: str | None,
    session_id: str | None,
    ab_group: AbGroup,
    placement: Placement,
    items: list[Recommendation],
) -> None:
    if not items:
        return

    def _insert() -> None:
        with connect(database_url) as conn, conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO recommendation_impressions(
                    rec_request_id, run_id, user_id, session_id,
                    ab_group, placement, product_id, position, method
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                [
                    (
                        rec_request_id,
                        run_id,
                        user_id,
                        session_id,
                        ab_group,
                        placement,
                        item.product_id,
                        item.rank,
                        item.method,
                    )
                    for item in items
                ],
            )

    try:
        _insert()
    except psycopg.errors.UndefinedTable:
        migrate(database_url)
        try:
            _insert()
        except psycopg.Error:
            pass
    except psycopg.Error:
        pass


def _serve_personalized_control(conn, run: str, query: PersonalizedQuery):
    catalog = product_rows(conn, run)
    if (
        query.session_id
        and conn.execute(
            "SELECT 1 FROM events WHERE session_id=%s AND user_id<>%s LIMIT 1",
            (query.session_id, query.user_id),
        ).fetchone()
    ):
        raise error(409, "IDENTITY_CONFLICT", "Session đã thuộc user khác")
    seen = {
        row[0]
        for row in conn.execute(
            "SELECT product_id FROM seen_products WHERE run_id=%s AND user_id=%s",
            (run, query.user_id),
        )
    }
    return serving.ranked(
        serving.items(conn, run, "popular", "global"), seen, catalog, query.limit
    )


def _serve_substitutes_control(conn, run: str, query: SubstitutesQuery):
    catalog = product_rows(conn, run)
    if query.product_id not in catalog:
        raise error(404, "PRODUCT_NOT_FOUND", f"Không có sản phẩm {query.product_id}")
    return serving.ranked(
        serving.items(conn, run, "popular", "global"),
        {query.product_id},
        catalog,
        query.limit,
    )


@router.get("/popular", response_model=RecommendationResponse)
def popular(
    request: Request,
    limit: int = Query(10, ge=1, le=50),
    user_id: BusinessId | None = None,
    session_id: BusinessId | None = None,
    placement: Placement = "home",
    ab_group: AbGroup | None = None,
):
    group = ab_group or assign_ab_group(user_id)
    database_url = request.app.state.database_url
    with read_snapshot(database_url) as (conn, run):
        items = serving.popular(conn, run, limit)
    rec_request_id = str(uuid4())
    _log_impressions(
        database_url,
        rec_request_id=rec_request_id,
        run_id=run,
        user_id=user_id,
        session_id=session_id,
        ab_group=group,
        placement=placement,
        items=items,
    )
    return {
        "run_id": run,
        "rec_request_id": rec_request_id,
        "ab_group": group,
        "placement": placement,
        "items": items,
    }


@router.get("/personalized", response_model=RecommendationResponse)
def personalized(
    request: Request,
    user_id: BusinessId,
    limit: int = Query(10, ge=1, le=50),
    session_id: BusinessId | None = None,
    placement: Placement = "home",
    ab_group: AbGroup | None = None,
):
    query = PersonalizedQuery(user_id=user_id, limit=limit, session_id=session_id)
    group = ab_group or assign_ab_group(user_id)
    database_url = request.app.state.database_url
    with read_snapshot(database_url) as (conn, run):
        items = (
            _serve_personalized_control(conn, run, query)
            if group == "control"
            else serving.personalized(conn, run, query)
        )
    rec_request_id = str(uuid4())
    _log_impressions(
        database_url,
        rec_request_id=rec_request_id,
        run_id=run,
        user_id=user_id,
        session_id=session_id,
        ab_group=group,
        placement=placement,
        items=items,
    )
    return {
        "run_id": run,
        "rec_request_id": rec_request_id,
        "ab_group": group,
        "placement": placement,
        "items": items,
    }


@router.get("/substitutes", response_model=RecommendationResponse)
def substitutes(
    request: Request,
    product_id: ProductId,
    limit: int = Query(10, ge=1, le=50),
    user_id: BusinessId | None = None,
    session_id: BusinessId | None = None,
    placement: Placement = "pdp",
    ab_group: AbGroup | None = None,
):
    query = SubstitutesQuery(product_id=product_id, limit=limit)
    group = ab_group or assign_ab_group(user_id)
    database_url = request.app.state.database_url
    with read_snapshot(database_url) as (conn, run):
        items = (
            _serve_substitutes_control(conn, run, query)
            if group == "control"
            else serving.substitutes(conn, run, query)
        )
    rec_request_id = str(uuid4())
    _log_impressions(
        database_url,
        rec_request_id=rec_request_id,
        run_id=run,
        user_id=user_id,
        session_id=session_id,
        ab_group=group,
        placement=placement,
        items=items,
    )
    return {
        "run_id": run,
        "rec_request_id": rec_request_id,
        "ab_group": group,
        "placement": placement,
        "items": items,
    }


@router.post("/complements", response_model=RecommendationResponse)
def complements(request: Request, query: ComplementsRequest):
    group = query.ab_group or assign_ab_group(query.user_id)
    database_url = request.app.state.database_url
    with read_snapshot(database_url) as (conn, run):
        if group == "control":
            catalog = product_rows(conn, run)
            for pid in query.product_ids:
                if pid not in catalog:
                    raise error(404, "PRODUCT_NOT_FOUND", f"Không có sản phẩm {pid}")
            items = []
        else:
            items = serving.complements(
                conn, run, query, getattr(request.app.state, "compatibility", None)
            )
    rec_request_id = str(uuid4())
    _log_impressions(
        database_url,
        rec_request_id=rec_request_id,
        run_id=run,
        user_id=query.user_id,
        session_id=query.session_id,
        ab_group=group,
        placement=query.placement,
        items=items,
    )
    return {
        "run_id": run,
        "rec_request_id": rec_request_id,
        "ab_group": group,
        "placement": query.placement,
        "items": items,
    }
