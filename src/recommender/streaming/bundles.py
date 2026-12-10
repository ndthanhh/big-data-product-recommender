"""Conservative synthetic co-purchase candidates from catalog names.

These are scenarios for generated data, not verified physical compatibility.
"""

from collections.abc import Sequence

from recommender.schemas import Product

ROLE_PAIRS = {
    "cameras_camcorders": (("camera", "camcorder"), ("memory card", "microsd", "sdhc", "sdxc")),
    "computers_tablets": (("laptop", "notebook"), ("mouse", "mouse pad")),
    "cell_phones": (("cell phone", "iphone", "xperia"), ("case", "screen protector", "charger")),
}


def companion_candidates(product: Product, catalog: Sequence[Product]) -> list[str]:
    roles = ROLE_PAIRS.get(product.category_id)
    if roles is None:
        return []
    name = product.name.lower()
    if not any(word in name for word in roles[0]) or any(word in name for word in roles[1]):
        return []
    return sorted(
        item.product_id
        for item in catalog
        if item.product_id != product.product_id
        and item.category_id == product.category_id
        and any(word in item.name.lower() for word in roles[1])
        and not any(word in item.name.lower() for word in roles[0])
    )
