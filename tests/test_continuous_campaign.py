"""Restart and schedule behavior of the unattended synthetic campaign."""

import json
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

from test_streaming import inputs as inputs  # noqa: PLC0414 -- shared fixture

from recommender.ingestion.users import generate_users
from recommender.schemas import Event
from recommender.streaming import campaign, retrain
from recommender.streaming.producer import run_producer


def test_user_arrival_persists_and_joins_existing_pool(tmp_path: Path, monkeypatch):
    published = []
    monkeypatch.setattr(
        campaign, "sync_bronze_to_minio", lambda path: published.append(path)
    )
    arrivals = campaign.UserArrivals(tmp_path)
    old = arrivals.started_at
    pool = generate_users(3)
    assert not arrivals.tick(pool, now=old + timedelta(minutes=9))
    assert arrivals.tick(pool, now=old + timedelta(minutes=10))
    assert len(pool) == 4
    assert pool[-1].user_id == "u_live_00000001"
    assert pool[-1].created_at == old + timedelta(minutes=10)
    assert published == [tmp_path]
    restarted = campaign.UserArrivals(tmp_path)
    assert [user.user_id for user in restarted.users] == ["u_live_00000001"]
    pool = generate_users(3) + restarted.users
    assert not restarted.tick(pool, now=old + timedelta(minutes=19))
    assert restarted.tick(pool, now=old + timedelta(minutes=20))
    assert pool[-1].user_id == "u_live_00000002"


def test_retrain_runs_once_after_interval_and_records_run(tmp_path: Path):
    stop = threading.Event()
    current = [datetime(2026, 11, 29, tzinfo=UTC)]
    calls = []

    def train():
        calls.append(1)
        stop.set()
        return "run_test"

    state_path = tmp_path / "runtime/retrain_state.json"
    state_path.parent.mkdir()
    state_path.write_text(
        json.dumps(
            {
                "last_attempt_at": (current[0] - timedelta(hours=6)).isoformat(),
                "last_run_id": None,
            }
        ),
        encoding="utf-8",
    )
    retrain.retrain_loop(stop, state_path, train=train, now=lambda: current[0])
    assert len(calls) == 1
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["last_run_id"] == "run_test"
    assert state["last_attempt_at"] == current[0].isoformat()


def test_taxonomy_change_starts_new_training_window(tmp_path: Path):
    stop = threading.Event()
    current = datetime(2026, 11, 29, tzinfo=UTC)
    state_path = tmp_path / "runtime/retrain_state.json"
    state_path.parent.mkdir()
    state_path.write_text(
        json.dumps(
            {
                "last_attempt_at": (current - timedelta(hours=7)).isoformat(),
                "last_run_id": "old_run",
            }
        ),
        encoding="utf-8",
    )

    def stop_after_cutover():
        stop.set()
        return current

    retrain.retrain_loop(
        stop,
        state_path,
        taxonomy_version=2,
        now=stop_after_cutover,
        train=lambda **kwargs: (_ for _ in ()).throw(
            AssertionError("trained too early")
        ),
    )
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["event_taxonomy_version"] == 2
    assert state["training_start"] == current.isoformat()
    assert state["last_attempt_at"] == current.isoformat()
    assert state["last_run_id"] == "old_run"


def test_due_v2_retrain_receives_cutover_time(tmp_path: Path):
    stop = threading.Event()
    current = datetime(2026, 11, 29, tzinfo=UTC)
    cutover = current - timedelta(hours=7)
    state_path = tmp_path / "runtime/retrain_state.json"
    state_path.parent.mkdir()
    state_path.write_text(
        json.dumps({"last_attempt_at": cutover.isoformat(), "last_run_id": None,
                    "event_taxonomy_version": 2, "training_start": cutover.isoformat()}),
        encoding="utf-8",
    )
    received = []

    def train(*, training_start):
        received.append(training_start)
        stop.set()
        return "run_v2"

    retrain.retrain_loop(stop, state_path, taxonomy_version=2, now=lambda: current, train=train)
    assert received == [cutover]
    assert json.loads(state_path.read_text(encoding="utf-8"))["last_run_id"] == "run_v2"


def test_new_user_can_generate_events_without_restarting_producer(inputs):
    kafka = Mock()
    new_user = generate_users(1, seed=999)[0].model_copy(
        update={"user_id": "u_live_test"}
    )
    added = False

    def tick(pool):
        nonlocal added
        if not added:
            pool.append(new_user)
            added = True

    assert (
        run_producer(
            *inputs,
            kafka_producer=kafka,
            on_tick=tick,
            max_events=100,
            rate=1000000,
        )
        == 100
    )
    ids = {
        Event.model_validate_json(call.kwargs["value"]).user_id
        for call in kafka.send.call_args_list
    }
    assert "u_live_test" in ids
