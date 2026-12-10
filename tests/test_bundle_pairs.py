from recommender.streaming.bundles import companion_candidates


def test_camera_pairs_with_memory_card_not_another_camera():
    from recommender.schemas import Product

    base = {"source": "bestbuy", "collected_at": "2026-10-01T00:00:00Z", "attributes": {}}
    products = [
        Product(product_id="bestbuy:camera", name="Canon Digital Camera", category_id="cameras_camcorders", **base),
        Product(product_id="bestbuy:other", name="Sony Digital Camera", category_id="cameras_camcorders", **base),
        Product(product_id="bestbuy:card", name="SanDisk 32GB Memory Card", category_id="cameras_camcorders", **base),
    ]
    assert companion_candidates(products[0], products) == ["bestbuy:card"]
