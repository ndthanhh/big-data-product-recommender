"""Hồ sơ demo và chọn user có gợi ý trong snapshot đang phục vụ."""

import json

from fastapi.testclient import TestClient
from gold_fixture import make_gold_fixture

from recommender.api.db import connect
from recommender.api.main import create_app
from recommender.api.seed_users import seed_users
from recommender.pipeline.importer import import_snapshot


def test_seed_users_is_repeatable_and_random_user_has_active_recommendations(
    db_url, tmp_path
):
    profiles = tmp_path / "users.jsonl"
    sample = {
        "name": "Người dùng mẫu",
        "gender": "other",
        "age": 25,
        "city": "Hà Nội",
        "primary_interest": "audio",
        "secondary_interest": None,
        "created_at": "2026-09-01T00:00:00Z",
    }
    profiles.write_text(
        "\n".join(
            json.dumps(sample | {"user_id": uid}, ensure_ascii=False)
            for uid in ("u1", "untrained")
        )
        + "\n",
        encoding="utf-8",
    )
    assert seed_users(profiles, db_url) == 2
    assert seed_users(profiles, db_url) == 2
    with connect(db_url) as conn:
        assert conn.execute("SELECT count(*) FROM users").fetchone()[0] == 2
        assert conn.execute(
            "SELECT name, primary_interest FROM users WHERE user_id='u1'"
        ).fetchone() == ("Người dùng mẫu", "audio")

    client = TestClient(create_app(db_url))
    assert client.get("/api/v1/users/random-trained").status_code == 503
    import_snapshot(make_gold_fixture(tmp_path), db_url)
    for _ in range(5):
        response = client.get("/api/v1/users/random-trained")
        assert response.status_code == 200
        assert response.json()["user_id"] == "u1"
        assert response.json()["run_id"] == "fixture_run"
    with connect(db_url) as conn:
        conn.execute("DELETE FROM users WHERE user_id='u1'")
    assert client.get("/api/v1/users/random-trained").status_code == 404
