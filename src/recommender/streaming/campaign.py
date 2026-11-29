"""Durable user arrivals for the continuous synthetic stream."""

import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

from recommender.ingestion.bronze import write_bronze, write_json
from recommender.ingestion.sync_minio import sync_bronze_to_minio, validate_manifest
from recommender.ingestion.users import generate_users
from recommender.schemas import UserProfile

LOGGER = logging.getLogger(__name__)


class UserArrivals:
    """Add one published user after each full interval of running time.

    Existing published batches are loaded first. A restart does not recreate a
    user; an interrupted remote upload leaves the local manifest available.
    """

    def __init__(self, root: Path, *, interval: timedelta = timedelta(minutes=10)) -> None:
        if interval <= timedelta(0):
            raise ValueError("interval must be positive")
        self.root = root
        self.interval = interval
        self.state_path = root / "arrival_state.json"
        self.users: list[UserProfile] = []
        for manifest_path in sorted(root.glob("user_*/manifest.json")):
            folder = manifest_path.parent
            validate_manifest(folder)
            records = (folder / "users.jsonl").read_text(encoding="utf-8").splitlines()
            if len(records) != 1:
                raise ValueError(f"Expected one user in {folder}")
            self.users.append(UserProfile.model_validate_json(records[0]))
        if len({user.user_id for user in self.users}) != len(self.users):
            raise ValueError("Duplicate live users")
        if self.state_path.exists():
            state = json.loads(self.state_path.read_text(encoding="utf-8"))
            self.started_at = datetime.fromisoformat(state["started_at"])
        else:
            self.started_at = datetime.now(UTC)
            write_json(self.state_path, {"started_at": self.started_at.isoformat()})
        self.last_arrival = max(
            (user.created_at for user in self.users), default=self.started_at
        )

    def tick(self, pool: list[UserProfile], *, now: datetime | None = None) -> bool:
        now = now or datetime.now(UTC)
        if now < self.last_arrival + self.interval:
            return False
        index = len(self.users) + 1
        while (self.root / f"user_{index:08d}").exists():
            index += 1
        user_id = f"u_live_{index:08d}"
        if any(user.user_id == user_id for user in pool):
            raise ValueError(f"Live user ID collision: {user_id}")
        template = generate_users(1, seed=420000 + index)[0]
        user = template.model_copy(update={"user_id": user_id, "created_at": now})
        folder = self.root / f"user_{index:08d}"
        write_bronze(
            [user], folder / "users.jsonl", source="synthetic-users",
            seed=420000 + index, products=[],
            parameters={"arrival_interval_seconds": self.interval.total_seconds()},
        )
        self.users.append(user)
        pool.append(user)
        self.last_arrival = now
        LOGGER.info("Created synthetic user %s; pool=%s", user_id, len(pool))
        try:
            # Retry earlier local-only user batches on every arrival as well.
            sync_bronze_to_minio(self.root)
        except Exception as exc:  # local manifest remains the source of truth
            LOGGER.warning("User %s retained locally; MinIO sync failed: %s", user_id, type(exc).__name__)
        return True
