"""Định dạng và đọc báo cáo benchmark đã công bố trong Gold."""

from __future__ import annotations

from typing import Any

from recommender.pipeline.lake import LakeStore


def build_summary(run_id: str, result: Any) -> dict[str, Any]:
    """Tạo payload nhỏ cho API/UI từ kết quả benchmark đầy đủ."""
    return {
        "run_id": run_id,
        "dataset_version": result.config["dataset_version"],
        "created_at": result.config["created_at"],
        "split": result.config["split"],
        "k": result.config["k"],
        "metrics": result.quality,
        "complements": result.complements,
        "timings": result.timings,
        "samples": result.split_summary.get("labels", {}),
    }


def latest_summary(store: LakeStore) -> dict[str, Any] | None:
    """Đọc báo cáo mới nhất; bỏ qua file không hợp lệ hoặc thiếu trường."""
    candidates: list[dict[str, Any]] = []
    for item in store.list_files("gold"):
        if not item.path.endswith("/evaluation/summary.json"):
            continue
        try:
            value = store.read_json("gold", *item.path.split("/"))
        except (OSError, ValueError, TypeError):
            continue
        if not isinstance(value, dict) or not isinstance(value.get("created_at"), str):
            continue
        if not isinstance(value.get("metrics"), list):
            continue
        candidates.append(value)
    return max(candidates, key=lambda value: value["created_at"], default=None)
