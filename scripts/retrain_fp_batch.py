"""Run the standard ETL/publisher/importer after an additive synthetic batch."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import psycopg

from recommender.config import PROJECT_ROOT, get_settings
from recommender.ingestion.bronze import write_json
from recommender.ingestion.sync_minio import sync_bronze_to_minio, validate_manifest
from recommender.pipeline.export_events import export_demo_events
from recommender.pipeline.importer import import_snapshot
from recommender.pipeline.quality_gate import check_candidate


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, required=True)
    parser.add_argument(
        "--bronze-volume",
        help="Optional read-only Docker volume holding an identical Bronze mirror",
    )
    args = parser.parse_args()
    if args.bronze_volume and not re.fullmatch(
        r"big-data-fp-bronze-[a-z0-9-]+", args.bronze_volume
    ):
        parser.error("unexpected Bronze staging volume name")
    settings = get_settings()
    batch = args.batch.resolve()
    manifest = validate_manifest(batch)
    tag = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    result_path = PROJECT_ROOT / "docs/results" / f"fp-retrain-{tag}.json"
    log_path = settings.data_lake_dir / "runtime" / f"fp-retrain-{tag}.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with psycopg.connect(settings.database_url) as conn:
        old = conn.execute(
            "SELECT b.run_id,b.training_start,b.parameters,b.row_counts FROM batch_runs b JOIN serving_state s ON s.active_run_id=b.run_id"
        ).fetchone()
    if old is None:
        raise RuntimeError("An existing serving snapshot is required")
    end = datetime.now(UTC)
    selection = old[2]["selection"]
    selection_path = settings.data_lake_dir / "runtime" / f"fp-selection-{tag}.json"
    write_json(selection_path, selection)
    result = {
        "started_at": end.isoformat(),
        "status": "running",
        "batch": str(batch),
        "generated": manifest["counts"],
        "previous_run_id": old[0],
        "previous_counts": old[3],
        "selection": selection,
        "training_end": end.isoformat(),
        "log": str(log_path),
    }
    write_json(result_path, result)
    print("RESULT_FILE", result_path, flush=True)
    try:
        result["stage"] = "export_demo_events"
        write_json(result_path, result)
        result["demo_export_manifest"] = str(
            export_demo_events(
                settings.database_url, settings.data_lake_dir / "bronze/demo-events"
            )
        )
        try:
            result["minio_prefixes"] = sync_bronze_to_minio(batch)
        except Exception as exc:  # noqa: BLE001 -- local batch survives remote sync failure
            result["minio_error"] = type(exc).__name__ + ": " + str(exc)
            print(
                "MinIO sync failed; local published batch remains available.",
                flush=True,
            )
        base = [
            "docker",
            "run",
            "--rm",
            "--name",
            "big-data-fp-retrain-" + tag.lower(),
            "--memory",
            "5g",
            "--mount",
            f"type=bind,source={PROJECT_ROOT},target=/workspace,readonly",
            "--mount",
            f"type=bind,source={settings.data_lake_dir},target=/lake",
            "--env",
            "DATA_LAKE_DIR=/lake",
            "--env",
            "DATA_LAKE_STORAGE=local",
        ]
        if args.bronze_volume:
            base.extend(
                [
                    "--mount",
                    f"type=volume,source={args.bronze_volume},target=/lake/bronze,readonly",
                ]
            )
            result["bronze_staging_volume"] = args.bronze_volume
        base.extend(["big-data-tests:py311-spark357", "python3", "-m"])
        with log_path.open("w", encoding="utf-8") as log:
            for module, options in [
                ("recommender.pipeline.etl", []),
                (
                    "recommender.pipeline.publish_snapshot",
                    [
                        "--training-start",
                        old[1].astimezone(UTC).isoformat(),
                        "--training-end",
                        end.isoformat(),
                        "--selection",
                        f"/lake/runtime/{selection_path.name}",
                    ],
                ),
            ]:
                result["stage"] = module
                write_json(result_path, result)
                print("START", module, datetime.now(UTC).isoformat(), flush=True)
                log.write("\n" + module + "\n")
                log.flush()
                subprocess.run(
                    [*base, module, *options],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    check=True,
                )
                print("DONE", module, datetime.now(UTC).isoformat(), flush=True)
        matches = re.findall(
            r"Gold run (run_[A-Za-z0-9._-]+) published",
            log_path.read_text(encoding="utf-8"),
        )
        if not matches:
            raise RuntimeError("Publisher did not report a run ID")
        run = matches[-1]
        snapshot = settings.data_lake_dir / "gold" / run
        gold = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
        check_candidate(gold["counts"], old[3])
        result["stage"] = "import_snapshot"
        write_json(result_path, result)
        print("IMPORT", run, flush=True)
        assert import_snapshot(snapshot, settings.database_url) == run
        with psycopg.connect(settings.database_url) as conn:
            active = conn.execute(
                "SELECT active_run_id FROM serving_state WHERE singleton_id=1"
            ).fetchone()[0]
            rules = conn.execute(
                "SELECT count(*) FROM association_rules WHERE run_id=%s", (run,)
            ).fetchone()[0]
        assert active == run and rules == gold["counts"]["association_rules"]
        result.update(
            status="complete",
            stage="verified",
            run_id=run,
            dataset_version=gold["dataset_version"],
            counts=gold["counts"],
            active_run_id=active,
            postgres_rule_count=rules,
            manifest_sha256=hashlib.sha256(
                (snapshot / "manifest.json").read_bytes()
            ).hexdigest(),
            finished_at=datetime.now(UTC).isoformat(),
            evaluation="skipped; serving retrain, not an offline quality benchmark",
        )
        print(json.dumps(result, indent=2), flush=True)
    except Exception as exc:
        result.update(
            status="failed",
            error=type(exc).__name__ + ": " + str(exc),
            finished_at=datetime.now(UTC).isoformat(),
        )
        raise
    finally:
        write_json(result_path, result)


if __name__ == "__main__":
    main()
