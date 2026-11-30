"""Nạp hồ sơ user mô phỏng từ Bronze vào PostgreSQL để phục vụ bản demo."""

import argparse
from pathlib import Path

from recommender.api.db import connect
from recommender.api.migrate import migrate
from recommender.config import get_settings
from recommender.ingestion.users import load_users


def seed_users(path: str | Path, database_url: str) -> int:
    profiles = load_users(path)
    migrate(database_url)
    with connect(database_url) as conn, conn.cursor() as cursor:
        cursor.executemany(
            """INSERT INTO users (user_id, name, gender, age, city,
                   primary_interest, secondary_interest, created_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (user_id) DO UPDATE SET
                   name=EXCLUDED.name, gender=EXCLUDED.gender,
                   age=EXCLUDED.age, city=EXCLUDED.city,
                   primary_interest=EXCLUDED.primary_interest,
                   secondary_interest=EXCLUDED.secondary_interest,
                   created_at=EXCLUDED.created_at""",
            [
                (
                    user.user_id,
                    user.name,
                    user.gender,
                    user.age,
                    user.city,
                    user.primary_interest,
                    user.secondary_interest,
                    user.created_at,
                )
                for user in profiles
            ],
        )
    return len(profiles)


def main() -> None:
    settings = get_settings()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=settings.data_lake_dir / "bronze/users/users.jsonl",
    )
    args = parser.parse_args()
    print(
        f"Seeded {seed_users(args.input, settings.database_url)} users into PostgreSQL"
    )


if __name__ == "__main__":
    main()
