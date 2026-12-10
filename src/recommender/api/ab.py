"""Phân nhóm đối chứng A/B holdout xác định và kiểm định thống kê tỷ lệ chuyển đổi."""

from __future__ import annotations

import hashlib
import math
from typing import Literal

AbGroup = Literal["treatment", "control"]
DEFAULT_CONTROL_PERCENT = 20
_AB_SALT = "ab-holdout-v5"


def assign_ab_group(
    user_id: str | None, *, control_percent: int = DEFAULT_CONTROL_PERCENT
) -> AbGroup:
    """Gán nhóm A/B cố định theo ``user_id`` (mặc định 80% Treatment, 20% Control)."""
    if not user_id or control_percent <= 0:
        return "treatment"
    if control_percent >= 100:
        return "control"
    digest = hashlib.sha256(f"{_AB_SALT}:{user_id}".encode()).hexdigest()
    bucket = int(digest[:8], 16) % 100
    return "control" if bucket < control_percent else "treatment"


def two_proportion_z_test(
    conv_a: int, n_a: int, conv_b: int, n_b: int
) -> tuple[float | None, float | None]:
    """Kiểm định Z hai tỷ lệ độc lập (two-sided), trả ``(z_score, p_value)``."""
    if n_a <= 0 or n_b <= 0:
        return None, None
    p_a = conv_a / n_a
    p_b = conv_b / n_b
    pooled = (conv_a + conv_b) / (n_a + n_b)
    var = pooled * (1.0 - pooled) * (1.0 / n_a + 1.0 / n_b)
    if var <= 0.0:
        return None, None
    z = (p_a - p_b) / math.sqrt(var)
    p_value = math.erfc(abs(z) / math.sqrt(2.0))
    return round(z, 4), round(p_value, 6)


def relative_lift(value_a: float | None, value_b: float | None) -> float | None:
    """Tính mức tăng tương đối ``(A - B) / B`` dạng tỷ lệ thập phân."""
    if value_a is None or value_b is None:
        return None
    if not (math.isfinite(value_a) and math.isfinite(value_b)) or value_b <= 0.0:
        return None
    return (value_a - value_b) / value_b
