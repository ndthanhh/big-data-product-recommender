"""The scheduled train must include committed storefront events."""

from pathlib import Path
from unittest.mock import patch

import pytest

from recommender.streaming import retrain


def test_export_runs_before_etl_and_failure_keeps_serving(tmp_path: Path):
    order: list[str] = []

    def export(*_args):
        order.append("export")
        raise RuntimeError("database unavailable")

    with (
        patch.object(retrain, "get_settings") as settings,
        patch.object(retrain, "export_demo_events", export, create=True),
        patch.object(retrain.subprocess, "run") as docker,
        patch.object(retrain.psycopg, "connect") as database,
    ):
        settings.return_value.data_lake_dir = tmp_path
        settings.return_value.database_url = "postgresql://unused"
        database.return_value.__enter__.return_value.execute.return_value.fetchone.return_value = None
        with pytest.raises(RuntimeError, match="database unavailable"):
            retrain.train_once()
        docker.assert_not_called()
    assert order == ["export"]
