"""Đọc báo cáo benchmark offline mới nhất từ Data Lake."""

from fastapi import APIRouter, Request

from recommender.api.errors import error
from recommender.config import get_settings
from recommender.evaluation.report import latest_summary
from recommender.pipeline.lake import LakeStore, lake_store

router = APIRouter(prefix="/api/v1/evaluations")


def evaluation_store() -> LakeStore:
    return lake_store(get_settings())


@router.get("/latest")
def latest(request: Request):
    report = latest_summary(evaluation_store())
    if report is None:
        raise error(404, "EVALUATION_NOT_FOUND", "Chưa có báo cáo đánh giá offline")
    return report
