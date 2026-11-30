from recommender.evaluation.report import latest_summary
from recommender.pipeline.lake import LocalLakeStore


def test_latest_summary_picks_newest_valid_report(tmp_path):
    store = LocalLakeStore(tmp_path)
    store.write_json(
        "gold", "eval_old", "evaluation", "summary.json",
        value={"run_id": "eval_old", "created_at": "2026-11-01T00:00:00Z", "metrics": []},
    )
    store.write_json(
        "gold", "eval_new", "evaluation", "summary.json",
        value={"run_id": "eval_new", "created_at": "2026-11-02T00:00:00Z", "metrics": []},
    )
    assert latest_summary(store)["run_id"] == "eval_new"


def test_latest_summary_returns_none_without_reports(tmp_path):
    assert latest_summary(LocalLakeStore(tmp_path)) is None
