"""Nhãn danh mục và giá tham khảo của catalog, không quy đổi tiền tệ."""

from decimal import Decimal, InvalidOperation

CATEGORY_LABELS = {
    "computers_tablets": "Máy tính & máy tính bảng",
    "tv_home_theater": "TV & giải trí tại nhà",
    "audio": "Âm thanh",
    "cell_phones": "Điện thoại & phụ kiện",
    "cameras_camcorders": "Máy ảnh & máy quay",
    "video_games": "Gaming",
    "appliances": "Thiết bị gia dụng",
    "car_electronics_gps": "Phụ kiện ô tô",
    "connected_home": "Nhà thông minh",
    "wearable_technology": "Thiết bị đeo",
    "musical_instruments": "Nhạc cụ & thiết bị âm nhạc",
    "toys_games_drones": "Đồ chơi & drone",
}


def product_price(product):
    attributes = product.get("attributes") or {}
    currency = attributes.get("currency") or (
        "USD" if product.get("source") == "bestbuy" else None
    )
    if currency not in {"USD", "VND"}:
        return None
    try:
        amount = Decimal(str(attributes.get("price")))
        if not amount.is_finite() or amount <= 0:
            return None
        amount = amount.quantize(Decimal(1) if currency == "VND" else Decimal("0.01"))
        return (amount, currency) if amount > 0 else None
    except InvalidOperation:
        return None


def money_label(amount, currency):
    if currency == "VND":
        return f"{amount:,.0f}".replace(",", ".") + " ₫"
    return f"US$ {amount:,.2f}"


def price_label(product):
    price = product_price(product)
    return money_label(*price) if price else "Chưa có giá"


def category_label(product):
    category = product.get("category_id", "")
    return CATEGORY_LABELS.get(category, category.replace("_", " ").capitalize())
