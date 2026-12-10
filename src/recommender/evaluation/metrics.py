"""Các chỉ số top-K của T07 theo đúng EXPERIMENT_PLAN.md mục 5.

Lấy trung bình đều giữa các người dùng; giá trị tổng hợp không xác định
trả về ``None`` (ghi thành JSON null hoặc ô CSV trống với ``status=not_evaluable``).
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence

import numpy as np


def precision_at_k(recommended: Sequence[str], relevant: set[str], k: int = 10) -> float:
    """``|set(L[:k]) & R| / k``; yêu cầu ``R`` không rỗng và ``k > 0``."""
    if not relevant:
        raise ValueError("Precision is undefined for an empty relevant set")
    if k <= 0:
        raise ValueError("k must be positive")
    return len(set(recommended[:k]) & relevant) / k


def recall_at_k(recommended: Sequence[str], relevant: set[str], k: int = 10) -> float:
    """``|set(L[:k]) & R| / |R|``; yêu cầu ``R`` không rỗng."""
    if not relevant:
        raise ValueError("Recall is undefined for an empty relevant set")
    return len(set(recommended[:k]) & relevant) / len(relevant)


def f1_score(precision: float, recall: float) -> float:
    """Trung bình điều hòa giữa Precision và Recall."""
    return (2.0 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0


def mrr_at_k(recommended: Sequence[str], relevant: set[str], k: int = 10) -> float:
    """Reciprocal Rank của sản phẩm đúng đầu tiên trong top-K."""
    if not relevant:
        raise ValueError("MRR is undefined for an empty relevant set")
    seen: set[str] = set()
    for rank, pid in enumerate(recommended[:k], start=1):
        if pid in seen:
            continue
        seen.add(pid)
        if pid in relevant:
            return 1.0 / rank
    return 0.0


def average_precision_at_k(
    recommended: Sequence[str], relevant: set[str], k: int = 10
) -> float:
    """Average Precision@K cho một người dùng."""
    if not relevant:
        raise ValueError("MAP is undefined for an empty relevant set")
    hits = 0
    total = 0.0
    seen: set[str] = set()
    for rank, pid in enumerate(recommended[:k], start=1):
        if pid in seen:
            continue
        seen.add(pid)
        if pid in relevant:
            hits += 1
            total += hits / rank
    return total / min(k, len(relevant))


def ndcg_at_k(recommended: Sequence[str], relevant: set[str], k: int = 10) -> float:
    """NDCG với nhãn liên quan nhị phân, ``IDCG`` tính trên ``min(k, |R|)`` vị trí lý tưởng."""
    if not relevant:
        raise ValueError("NDCG is undefined for an empty relevant set")
    dcg = sum(
        1.0 / math.log2(rank + 1)
        for rank, pid in enumerate(recommended[:k], start=1)
        if pid in relevant
    )
    idcg = sum(
        1.0 / math.log2(rank + 1) for rank in range(1, min(k, len(relevant)) + 1)
    )
    return dcg / idcg


def intra_list_diversity(
    recommended: Sequence[str], vectors: Mapping[str, np.ndarray | None]
) -> tuple[float | None, int]:
    """Trung bình ``1 - cos`` giữa các cặp vector hợp lệ; trả ``(None, 0)`` nếu không có cặp nào."""
    valid = []
    for pid in recommended:
        vec = vectors.get(pid)
        if vec is not None and np.any(vec):
            valid.append(vec / np.linalg.norm(vec))
    pairs = len(valid) * (len(valid) - 1) // 2
    if pairs == 0:
        return None, 0
    matrix = np.vstack(valid)
    sims = matrix @ matrix.T
    upper = sims[np.triu_indices(len(valid), k=1)]
    return float(np.mean(1.0 - upper)), pairs


def catalog_coverage(lists: Iterable[Sequence[str]], catalog_size: int) -> float | None:
    """Số phần tử trong hợp các danh sách chia ``|C_t|``; trả ``None`` nếu danh mục rỗng."""
    if catalog_size <= 0:
        return None
    union: set[str] = set()
    for items in lists:
        union.update(items)
    return len(union) / catalog_size


def mean_or_none(values: Sequence[float]) -> float | None:
    """Trung bình đều giữa các mẫu; trả ``None`` khi không có mẫu."""
    return float(sum(values) / len(values)) if values else None


def novelty_at_k(
    recommended: Sequence[str], item_probs: Mapping[str, float], k: int = 10
) -> float | None:
    """Độ mới lạ trung bình ``-log2(p(i))`` trên danh sách top-K."""
    items = list(recommended[:k])
    if not items or not item_probs:
        return None
    positives = [p for p in item_probs.values() if p > 0]
    if not positives:
        return None
    floor_prob = min(positives) * 0.5
    return float(
        sum(-math.log2(max(item_probs.get(pid, floor_prob), floor_prob)) for pid in items)
        / len(items)
    )


def popularity_bias_at_k(
    recommended: Sequence[str], item_probs: Mapping[str, float], k: int = 10
) -> float | None:
    """Mức phổ biến trung bình (ARP) của các sản phẩm được gợi ý trong top-K."""
    items = list(recommended[:k])
    if not items or not item_probs:
        return None
    return float(sum(item_probs.get(pid, 0.0) for pid in items) / len(items))


def serendipity_at_k(
    recommended: Sequence[str],
    relevant: set[str],
    popular_top_k: set[str],
    k: int = 10,
) -> float:
    """Tỷ lệ sản phẩm vừa trúng vừa không thuộc top-K phổ biến toàn cục."""
    if not relevant:
        raise ValueError("Serendipity is undefined for an empty relevant set")
    unexpected_hits = (set(recommended[:k]) - popular_top_k) & relevant
    return len(unexpected_hits) / k


def evaluate_purchase_hits(
    recommendations: Mapping[str, Sequence[str]],
    purchase_relevance: Mapping[str, set[str]],
    prices: Mapping[str, float],
    *,
    k: int = 10,
) -> dict[str, float | int | None]:
    """Đếm số người mua trúng gợi ý, số sản phẩm mua khớp gợi ý và giá trị GMV (USD)."""
    users = sorted(u for u, rel in purchase_relevance.items() if rel)
    hit_users = 0
    hit_items = 0
    hit_pids: set[str] = set()
    total_gmv = 0.0
    hit_gmv = 0.0
    for user in users:
        rel = purchase_relevance[user]
        items = list(recommendations.get(user, ()))[:k]
        matched = set(items) & rel
        if matched:
            hit_users += 1
            hit_items += len(matched)
            hit_pids.update(matched)
        total_gmv += sum(prices.get(pid, 0.0) for pid in rel)
        hit_gmv += sum(prices.get(pid, 0.0) for pid in matched)
    purchase_items = sum(len(purchase_relevance[u]) for u in users)
    return {
        "purchase_users": len(users),
        "purchase_hit_users": hit_users,
        "purchase_hit_rate_at_10": (hit_users / len(users)) if users else None,
        "purchase_items": purchase_items,
        "purchase_hit_items": hit_items,
        "purchase_item_hit_rate_at_10": (
            hit_items / purchase_items if purchase_items else None
        ),
        "purchase_hit_distinct_items": len(hit_pids),
        "purchase_total_gmv_usd": round(total_gmv, 2),
        "purchase_hit_gmv_usd": round(hit_gmv, 2),
        "purchase_gmv_hit_rate_at_10": (hit_gmv / total_gmv) if total_gmv > 0 else None,
    }


def evaluate_lists(
    recommendations: Mapping[str, Sequence[str]],
    relevance: Mapping[str, set[str]],
    vectors: Mapping[str, np.ndarray | None],
    catalog_size: int,
    *,
    k: int = 10,
    item_probs: Mapping[str, float] | None = None,
    popular_top_k: set[str] | None = None,
    purchase_relevance: Mapping[str, set[str]] | None = None,
    prices: Mapping[str, float] | None = None,
) -> dict[str, float | int | None]:
    """Recall/Precision/F1/NDCG/MRR/MAP/Hit/ILD/Coverage/Novelty/Serendipity/ARP."""
    users = sorted(u for u, rel in relevance.items() if rel)
    precisions, recalls, f1s, ndcgs, mrrs, maps = [], [], [], [], [], []
    ilds, novelties, pop_biases, serendipities, lengths = [], [], [], [], []
    pairs = 0
    hit_users = 0
    hit_items = 0
    hit_product_ids: set[str] = set()
    lists = []
    for user in users:
        items = list(recommendations.get(user, ()))[:k]
        lists.append(items)
        lengths.append(len(items))
        matched = set(items) & relevance[user]
        if matched:
            hit_users += 1
            hit_items += len(matched)
            hit_product_ids.update(matched)
        prec = precision_at_k(items, relevance[user], k)
        rec = recall_at_k(items, relevance[user], k)
        precisions.append(prec)
        recalls.append(rec)
        f1s.append(f1_score(prec, rec))
        ndcgs.append(ndcg_at_k(items, relevance[user], k))
        mrrs.append(mrr_at_k(items, relevance[user], k))
        maps.append(average_precision_at_k(items, relevance[user], k))
        ild, n_pairs = intra_list_diversity(items, vectors)
        if ild is not None:
            ilds.append(ild)
            pairs += n_pairs
        if item_probs:
            nov = novelty_at_k(items, item_probs, k)
            if nov is not None:
                novelties.append(nov)
            arp = popularity_bias_at_k(items, item_probs, k)
            if arp is not None:
                pop_biases.append(arp)
        if popular_top_k is not None:
            serendipities.append(serendipity_at_k(items, relevance[user], popular_top_k, k))
    out: dict[str, float | int | None] = {
        "precision_at_10": mean_or_none(precisions),
        "recall_at_10": mean_or_none(recalls),
        "f1_at_10": mean_or_none(f1s),
        "ndcg_at_10": mean_or_none(ndcgs),
        "mrr_at_10": mean_or_none(mrrs),
        "map_at_10": mean_or_none(maps),
        "hit_rate_at_10": (hit_users / len(users)) if users else None,
        "hit_users": hit_users,
        "hit_items": hit_items,
        "hit_distinct_items": len(hit_product_ids),
        "ild": mean_or_none(ilds),
        "coverage": catalog_coverage(lists, catalog_size) if users else None,
        "novelty": mean_or_none(novelties),
        "popularity_bias": mean_or_none(pop_biases),
        "serendipity": mean_or_none(serendipities),
        "users": len(users),
        "labels": sum(len(relevance[u]) for u in users),
        "ild_users": len(ilds),
        "ild_pairs": pairs,
        "avg_list_length": mean_or_none(lengths),
    }
    if purchase_relevance is not None:
        out.update(
            evaluate_purchase_hits(
                recommendations,
                purchase_relevance,
                prices or {},
                k=k,
            )
        )
    return out
