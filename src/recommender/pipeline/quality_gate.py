"""Structural serving gate used before activating a retrained snapshot.

Offline ranking quality requires a separate temporal benchmark. These checks
only catch empty or severely depleted outputs before they reach the API.
"""

from collections.abc import Mapping


def check_candidate(counts: Mapping[str, int], previous: Mapping[str, int]) -> None:
    if counts.get("products", 0) <= 0:
        raise ValueError("products: candidate catalog is empty")
    rules = counts.get("association_rules", 0)
    prior = previous.get("association_rules", 0)
    if rules <= 0 or (prior > 0 and rules < prior * 0.8):
        raise ValueError("association_rules: candidate is empty or dropped over 20%")
    if counts.get("recommendation_items", 0) <= 0:
        raise ValueError("recommendation_items: candidate has no rankings")
