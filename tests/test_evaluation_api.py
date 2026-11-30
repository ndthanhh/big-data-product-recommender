from fastapi import HTTPException

from recommender.api.routes import evaluations
from recommender.pipeline.lake import LocalLakeStore


def test_latest_evaluation_is_read_only_report(tmp_path, monkeypatch):
    store = LocalLakeStore(tmp_path)
    store.write_json(
        "gold", "eval_demo", "evaluation", "summary.json",
        value={"run_id": "eval_demo", "created_at": "2026-11-01T00:00:00Z", "metrics": []},
    )
    monkeypatch.setattr(evaluations, "evaluation_store", lambda: store)
    assert evaluations.latest(object())["run_id"] == "eval_demo"


def test_latest_evaluation_returns_404_when_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(evaluations, "evaluation_store", lambda: LocalLakeStore(tmp_path))
    try:
        evaluations.latest(object())
    except HTTPException as exc:
        assert exc.status_code == 404
    else:
        raise AssertionError("missing evaluation should return 404")
