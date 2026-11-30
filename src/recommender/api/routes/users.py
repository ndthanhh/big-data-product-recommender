"""Chọn user demo có gợi ý trong snapshot đang phục vụ."""

from fastapi import APIRouter, Request

from recommender.api.db import read_snapshot
from recommender.api.errors import error

router = APIRouter(prefix="/api/v1/users")


@router.get("/random-trained")
def random_trained_user(request: Request):
    with read_snapshot(request.app.state.database_url) as (conn, run):
        row = conn.execute(
            """SELECT u.user_id FROM recommendation_items AS r
               JOIN users AS u ON u.user_id = r.context_id
               WHERE r.run_id=%s AND r.kind='personalized' AND r.rank=1
               ORDER BY random() LIMIT 1""",
            (run,),
        ).fetchone()
        if row is None:
            raise error(
                404,
                "TRAINED_USER_NOT_FOUND",
                "Chưa có user đã được train trong PostgreSQL",
            )
        return {"user_id": row[0], "run_id": run}
