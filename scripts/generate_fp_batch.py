"""Publish a finite batch of complete synthetic shopping sessions for retraining.

Reuses the production streaming generator, including its repeating product pairs.
Does not change real events, FP-Growth thresholds, or the active serving snapshot.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from recommender.config import get_settings
from recommender.ingestion.bronze import write_bronze
from recommender.ingestion.synthetic import load_catalog
from recommender.ingestion.users import load_users
from recommender.schemas import Event, Product, UserProfile
from recommender.streaming.producer import generate_stream


def complete_sessions(
    products: list[Product],
    users: list[UserProfile],
    *,
    sessions: int,
    seed: int,
    start_at: datetime,
) -> Iterator[Event]:
    if sessions <= 0:
        raise ValueError("sessions must be positive")
    count = 0
    previous = None
    for event in generate_stream(products, users, seed, start_at=start_at):
        if event.session_id != previous:
            if count == sessions:
                return
            count += 1
            previous = event.session_id
        yield event


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sessions", type=int, default=20_000)
    parser.add_argument("--seed", type=int, default=20261201)
    args = parser.parse_args()
    if args.sessions <= 0 or args.seed < 0:
        parser.error("sessions must be positive; seed must be nonnegative")
    lake = get_settings().data_lake_dir
    products = load_catalog(lake / "bronze/products/products.jsonl")
    now = datetime.now(UTC)
    start = now - timedelta(minutes=30)
    # Fixed-time streaming assigns one millisecond per event. A session has at
    # most 15 events, so its entire generated window must remain in the past.
    if args.sessions * 15 >= 30 * 60 * 1000:
        parser.error("batch too large for the 30-minute historical window")
    if start < max(p.collected_at for p in products):
        parser.error("catalog must predate the generation window")
    profiles = load_users(
        lake / "bronze/users/users.jsonl",
        category_ids={p.category_id for p in products},
    )
    for path in sorted((lake / "bronze/users/streaming").glob("user_*/users.jsonl")):
        profiles.extend(
            load_users(path, category_ids={p.category_id for p in products})
        )
    users = sorted(
        (u for u in profiles if u.created_at <= start), key=lambda u: u.user_id
    )
    if not users or len({u.user_id for u in users}) != len(users):
        parser.error("a nonempty unique user pool is required")
    folder = (
        lake
        / "bronze/events/fp_boost"
        / ("batch_" + now.strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8])
    )
    path = write_bronze(
        complete_sessions(
            products, users, sessions=args.sessions, seed=args.seed, start_at=start
        ),
        folder / "events.jsonl",
        source="synthetic",
        seed=args.seed,
        products=products,
        generator_version="stream-complete-sessions-1.0",
        parameters={
            "purpose": "additional synthetic co-occurrence data for retraining",
            "generator": "recommender.streaming.producer.generate_stream",
            "sessions": args.sessions,
            "start_at": start.isoformat(),
            "user_pool_size": len(users),
            "user_pool_sha256": hashlib.sha256(
                "\n".join(u.model_dump_json() for u in users).encode()
            ).hexdigest(),
            "event_weights": {"view": 1, "add_to_cart": 3, "purchase": 5},
            "pairing": "existing generator: paired first two products in a session",
        },
    )
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    print(
        json.dumps(
            {
                "folder": str(folder),
                "file": str(path),
                "counts": manifest["counts"],
                "event_time_min": manifest["event_time_min"],
                "event_time_max": manifest["event_time_max"],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
