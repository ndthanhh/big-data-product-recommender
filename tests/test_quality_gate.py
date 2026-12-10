import pytest

from recommender.pipeline.quality_gate import check_candidate


def test_rejects_missing_rules_and_unusable_catalog():
    with pytest.raises(ValueError, match="association_rules"):
        check_candidate({"products": 1000, "association_rules": 0, "recommendation_items": 5}, {"association_rules": 1009})
    with pytest.raises(ValueError, match="products"):
        check_candidate({"products": 0, "association_rules": 1000, "recommendation_items": 5}, {"association_rules": 1009})


def test_rejects_large_rule_drop_without_changing_thresholds():
    with pytest.raises(ValueError, match="association_rules"):
        check_candidate({"products": 1000, "association_rules": 500, "recommendation_items": 5}, {"association_rules": 1009})
    check_candidate({"products": 1000, "association_rules": 1009, "recommendation_items": 5}, {"association_rules": 1010})
