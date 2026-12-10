"""Run the existing ETL, model publisher and atomic serving import on a timer."""

import json
import logging
import re
import subprocess
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg

from recommender.config import PROJECT_ROOT, get_settings
from recommender.ingestion.bronze import write_json
from recommender.pipeline.export_events import export_demo_events
from recommender.pipeline.importer import import_snapshot
from recommender.pipeline.quality_gate import check_candidate

LOGGER = logging.getLogger(__name__)
RUN_RE = re.compile(r"Gold run (run_[A-Za-z0-9._-]+) published")
IMAGE = "big-data-tests:py311-spark357"


def train_once(*, image: str = IMAGE, training_start: datetime | None = None) -> str:
    """Use Linux Spark against the local Bronze mirror and activate validated Gold."""
    settings = get_settings()
    lake = settings.data_lake_dir
    log_path = PROJECT_ROOT / "retrain.log"
    with psycopg.connect(settings.database_url) as conn:
        previous_counts = conn.execute(
            "SELECT row_counts FROM batch_runs WHERE run_id=(SELECT active_run_id FROM serving_state WHERE singleton_id=1)"
        ).fetchone()
    previous_counts = previous_counts[0] if previous_counts else {}
    # Export committed storefront events before ETL selects Bronze manifests.
    # The exporter replays a consistent snapshot; Silver deduplicates event_id.
    export_demo_events(settings.database_url, lake / "bronze" / "demo-events")
    base = [
        "docker",
        "run",
        "--rm",
        "--memory",
        "5g",
        "--mount",
        f"type=bind,source={PROJECT_ROOT},target=/workspace,readonly",
        "--mount",
        f"type=bind,source={lake},target=/lake",
        "--env",
        "DATA_LAKE_DIR=/lake",
        "--env",
        "DATA_LAKE_STORAGE=local",
        image,
        "python3",
        "-m",
    ]
    with log_path.open("a", encoding="utf-8") as log:
        log.write(f"\nRetrain started {datetime.now(UTC).isoformat()}\n")
        log.flush()
        publish_options = ["--skip-evaluation"]
        if training_start is not None:
            publish_options.extend(
                [
                    "--training-start",
                    training_start.astimezone(UTC).isoformat().replace("+00:00", "Z"),
                ]
            )
        for module, options in (
            ("recommender.pipeline.etl", []),
            ("recommender.pipeline.publish_snapshot", publish_options),
        ):
            result = subprocess.run(
                [*base, module, *options],
                stdout=log,
                stderr=subprocess.STDOUT,
                check=False,
            )
            if result.returncode:
                raise RuntimeError(
                    f"{module} failed ({result.returncode}); see {log_path}"
                )
    matches = RUN_RE.findall(log_path.read_text(encoding="utf-8"))
    if not matches:
        raise RuntimeError("Gold publisher did not report a run ID")
    run_id = matches[-1]
    snapshot = lake / "gold" / run_id
    if not (snapshot / "manifest.json").is_file():
        raise FileNotFoundError(snapshot / "manifest.json")
    check_candidate(json.loads((snapshot / "manifest.json").read_text("utf-8"))["counts"], previous_counts)
    imported = import_snapshot(snapshot, settings.database_url)
    if imported != run_id:
        raise RuntimeError("Imported run differs from published run")
    LOGGER.info("Activated retrained run %s", run_id)
    return run_id


def retrain_loop(
    stopped: threading.Event,
    state_path: Path,
    *,
    interval: timedelta = timedelta(hours=6),
    train=train_once,
    now=lambda: datetime.now(UTC),
    taxonomy_version: int = 1,
) -> None:
    """Schedule from the last attempt; persist before training to avoid overlap."""
    if interval <= timedelta(0):
        raise ValueError("interval must be positive")
    if state_path.exists():
        state = json.loads(state_path.read_text(encoding="utf-8"))
    else:
        state = {"last_attempt_at": now().isoformat(), "last_run_id": None}
        write_json(state_path, state)
    if state.get("event_taxonomy_version", 1) != taxonomy_version:
        cutover = now().isoformat()
        state.update(
            event_taxonomy_version=taxonomy_version,
            training_start=cutover,
            last_attempt_at=cutover,
        )
        write_json(state_path, state)
    while not stopped.is_set():
        due = datetime.fromisoformat(state["last_attempt_at"]) + interval
        remaining = (due - now()).total_seconds()
        if remaining > 0:
            stopped.wait(min(remaining, 30))
            continue
        state["last_attempt_at"] = now().isoformat()
        write_json(state_path, state)
        try:
            run_id = (
                train(training_start=datetime.fromisoformat(state["training_start"]))
                if state.get("training_start")
                else train()
            )
        except Exception:
            LOGGER.exception("Scheduled retrain failed; prior serving run stays active")
        else:
            state["last_run_id"] = run_id
            write_json(state_path, state)
