"""Giao diện cửa hàng Streamlit: streamlit run src/recommender/ui/app.py."""

import io
from decimal import Decimal
from html import escape
from pathlib import Path

import httpx
import streamlit as st
from PIL import Image, UnidentifiedImageError
from pydantic import TypeAdapter, ValidationError

from recommender.config import get_settings
from recommender.schemas import BusinessId
from recommender.ui.client import ApiClient, ApiError
from recommender.ui.presentation import (
    category_label,
    money_label,
    price_label,
    product_price,
)
from recommender.ui.state import StoreState

st.set_page_config(page_title="Gợi ý sản phẩm", page_icon="🛍️", layout="wide")
st.markdown(
    "<style>"
    + Path(__file__).with_name("storefront.css").read_text(encoding="utf-8")
    + "</style>",
    unsafe_allow_html=True,
)
client = ApiClient(get_settings().api_base_url)


@st.cache_data(ttl=3600, max_entries=128, show_spinner=False)
def image_bytes(url):
    if not url:
        return None
    try:
        with httpx.stream("GET", url, timeout=2, follow_redirects=True) as response:
            response.raise_for_status()
            result = bytearray()
            for chunk in response.iter_bytes():
                result.extend(chunk)
                if len(result) > 5_000_000:
                    return None
        Image.open(io.BytesIO(result)).verify()
        return bytes(result)
    except (
        httpx.HTTPError,
        UnidentifiedImageError,
        OSError,
        Image.DecompressionBombError,
    ):
        return None


if "store" not in st.session_state:
    st.session_state.store = StoreState("u1")
elif not isinstance(st.session_state.store, StoreState):
    # Áp dụng lớp mới sau hot reload, giữ giỏ và UUID của event đang chờ.
    previous_state = st.session_state.store
    st.session_state.store = StoreState(
        **{
            name: getattr(previous_state, name)
            for name in StoreState.__dataclass_fields__
            if hasattr(previous_state, name)
        }
    )
state = st.session_state.store
st.sidebar.markdown("### 🛍️ Gợi Ý Shop")
st.sidebar.caption("Góc mua sắm của bạn")
user = st.sidebar.text_input("Người dùng", value="u1", key="user-id")
try:
    TypeAdapter(BusinessId).validate_python(user)
except ValidationError:
    st.error("Nhập mã người dùng hợp lệ, tối đa 128 ký tự.")
    st.stop()
try:
    state.change_user(user)
except ValueError as exc:
    st.sidebar.error(str(exc))
if notice := st.session_state.pop("cart_notice", None):
    st.toast(notice, icon="🛒")
use_session = st.sidebar.toggle("Cập nhật theo phiên", value=True)
st.sidebar.caption("Bật để gợi ý phản hồi ngay sau thao tác xem và chọn sản phẩm.")
st.sidebar.metric("Sản phẩm trong giỏ", len(state.cart))


def flush():
    try:
        state.flush(client)
    except (ApiError, ValueError) as exc:
        st.warning(f"{exc} Thao tác được giữ lại để gửi lại.")


if state.pending:
    st.sidebar.warning(f"{len(state.pending)} sự kiện đang chờ gửi")
    if st.sidebar.button("Gửi lại sự kiện"):
        flush()
        st.rerun()

if state.failed_events:
    st.sidebar.warning(
        f"{len(state.failed_events)} thao tác không thể lưu do sản phẩm hoặc phiên không còn hợp lệ. Các thao tác mới vẫn được gửi."
    )


def open_product(product_id):
    state.open_product(product_id)
    flush()
    st.rerun()


def add_product(product):
    state.add_to_cart(product["product_id"])
    flush()
    st.session_state.cart_notice = "Đã thêm vào giỏ: " + product["name"]
    st.rerun()


def product_image(product):
    image = image_bytes(product.get("image_url"))
    if image:
        st.image(image, width="stretch")
    else:
        st.markdown(
            '<div class="image-placeholder">🛍️ Chưa có ảnh sản phẩm</div>',
            unsafe_allow_html=True,
        )


def show_price(product):
    price = price_label(product)
    missing = " missing" if price == "Chưa có giá" else ""
    st.markdown(
        f'<div class="product-price{missing}">{escape(price)}</div>',
        unsafe_allow_html=True,
    )


def section(title, badge=""):
    st.markdown(
        f'<div class="shop-section"><h2>{escape(title)}</h2>'
        + (f"<span>{escape(badge)}</span>" if badge else "")
        + "</div>",
        unsafe_allow_html=True,
    )


def product_card(product, key, open_key=None):
    product_id = product["product_id"]
    with st.container(border=True, key=f"card_{key}_{product_id}"):
        product_image(product)
        st.caption(category_label(product))
        st.markdown(
            f'<div class="product-name" title="{escape(product["name"], quote=True)}">{escape(product["name"])}</div>',
            unsafe_allow_html=True,
        )
        show_price(product)
        if st.button(
            "Xem sản phẩm", key=open_key or f"{key}-{product_id}", width="stretch"
        ):
            open_product(product_id)
        in_cart = product_id in state.cart
        if st.button(
            "✓ Đã trong giỏ" if in_cart else "Thêm vào giỏ",
            key=f"cart-{key}-{product_id}",
            type="primary",
            width="stretch",
            disabled=in_cart,
        ):
            add_product(product)


def product_grid(products, key):
    for start in range(0, len(products), 4):
        cols = st.columns(4, gap="small")
        for column, product in zip(cols, products[start : start + 4]):
            with column:
                product_card(product, key)


def suggestions(title, fetch, key):
    response, resolved = client.recommendation_products(fetch)
    section(title, "GỢI Ý CHO BẠN" if key == "personalized" else "KHÁM PHÁ THÊM")
    if not response["items"]:
        st.info("Chưa có gợi ý phù hợp trong ngữ cảnh này.")
        return
    product_grid([product for _, product in resolved], key)


st.markdown(
    '<div class="shop-header"><div class="shop-top"><div class="shop-brand">🛍️ Gợi Ý Shop</div>'
    f'<div class="shop-cart">🛒 Giỏ hàng · {len(state.cart)} sản phẩm</div></div>'
    "<h1>Khám phá món đồ hợp gu bạn</h1>"
    "<p>Công nghệ, phụ kiện và những lựa chọn được gợi ý theo sở thích của bạn.</p></div>",
    unsafe_allow_html=True,
)

try:
    catalog_tab, detail_tab, cart_tab = st.tabs(["Danh mục", "Đang xem", "Giỏ hàng"])
    with catalog_tab:
        section("Khám phá sản phẩm", "CÔNG NGHỆ & ĐỜI SỐNG")
        st.caption(
            "Giá tham khảo từ catalog Best Buy, tính bằng USD; có thể khác giá bán hiện tại."
        )
        products = client.products(state.page * 12)
        product_grid(products, "catalog")
        previous, page_label, next_page = st.columns([1, 2, 1])
        if previous.button("← Trang trước", disabled=state.page == 0, width="stretch"):
            state.page -= 1
            st.rerun()
        page_label.markdown(
            f'<p style="text-align:center;padding-top:7px">Trang {state.page + 1}</p>',
            unsafe_allow_html=True,
        )
        if next_page.button(
            "Trang sau →", disabled=len(products) < 12, width="stretch"
        ):
            state.page += 1
            st.rerun()
        suggestions(
            "Dành cho bạn",
            lambda: client.personalized(
                state.user_id, state.session_id if use_session else None
            ),
            "personalized",
        )
    with detail_tab:
        if state.selected:
            product = client.product(state.selected)
            with st.container(border=True):
                picture, description = st.columns([1, 1.5], gap="large")
                with picture:
                    product_image(product)
                with description:
                    st.caption(category_label(product))
                    st.subheader(product["name"])
                    show_price(product)
                    st.caption("Giá tham khảo theo dữ liệu nguồn.")
                    st.write(product.get("description") or "Chưa có mô tả.")
                    in_cart = product["product_id"] in state.cart
                    if st.button(
                        "✓ Đã trong giỏ" if in_cart else "Thêm vào giỏ",
                        key="add-cart",
                        type="primary",
                        disabled=in_cart,
                        width="stretch",
                    ):
                        add_product(product)
            suggestions(
                "Sản phẩm thay thế",
                lambda: client.substitutes(state.selected),
                "substitute",
            )
        else:
            st.info("Chọn Xem sản phẩm trong danh mục để tìm hiểu chi tiết.")
    with cart_tab:
        section("Giỏ hàng của bạn", f"{len(state.cart)} SẢN PHẨM")
        if state.cart:
            totals = {}
            missing_prices = 0
            for product_id in sorted(state.cart):
                try:
                    product = client.product(product_id)
                except ApiError:
                    st.warning(product_id + " — sản phẩm đã đổi phiên bản")
                    missing_prices += 1
                    continue
                with st.container(border=True, key=f"cart_row_{product_id}"):
                    photo, info, action = st.columns([1, 3, 1.5])
                    with photo:
                        product_image(product)
                    with info:
                        st.markdown(f"**{product['name']}**")
                        st.caption(category_label(product))
                        st.caption("1 sản phẩm")
                    with action:
                        show_price(product)
                        if st.button(
                            "Bỏ khỏi giỏ",
                            key=f"remove-{product_id}",
                            width="stretch",
                            disabled=bool(state.order_attempt),
                        ):
                            state.cart.discard(product_id)
                            st.rerun()
                if price := product_price(product):
                    amount, currency = price
                    totals[currency] = totals.get(currency, Decimal(0)) + amount
                else:
                    missing_prices += 1
            if totals:
                total_label = " + ".join(
                    money_label(amount, currency)
                    for currency, amount in sorted(totals.items())
                )
                st.markdown(
                    f'<div class="cart-summary">Tạm tính giá tham khảo<br><strong>{escape(total_label)}</strong></div>',
                    unsafe_allow_html=True,
                )
            if missing_prices:
                st.caption(
                    f"Chưa tính {missing_prices} sản phẩm thiếu giá hoặc không còn khả dụng."
                )
            st.caption(
                "Mỗi món được tính một lần; chưa bao gồm thuế và phí vận chuyển."
            )
            if st.button(
                "Đặt hàng" if not state.order_attempt else "Thử lại đặt hàng",
                type="primary",
                width="stretch",
            ):
                try:
                    result = state.checkout(client)
                except (ApiError, ValueError) as exc:
                    st.error(str(exc))
                else:
                    st.rerun()
            st.caption("Đơn demo hoàn tất ngay; không thanh toán hoặc xuất hóa đơn.")
            if st.button("Xóa giỏ hàng", disabled=bool(state.order_attempt)):
                state.clear_cart()
                st.rerun()
        else:
            if state.last_order:
                st.success(
                    "Đặt hàng thành công. Mã đơn: " + state.last_order["order_id"]
                )
            st.info(
                "Giỏ hàng còn trống. Thêm món bạn thích từ danh mục hoặc các gợi ý nhé."
            )
        suggestions(
            "Thường thêm cùng", lambda: client.complements(state.cart), "complement"
        )
        st.caption("Khám phá các sản phẩm thường xuất hiện cùng giỏ của bạn.")
    st.markdown(
        '<div class="shop-footer">Gợi Ý Shop · Khám phá theo cách của bạn</div>',
        unsafe_allow_html=True,
    )
except ApiError as exc:
    st.error(str(exc))
    if st.button("Tải lại"):
        st.rerun()
