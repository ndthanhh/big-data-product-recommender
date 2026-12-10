"""Hợp đồng Pydantic v2 dùng chung cho Bronze/Silver, Gold và HTTP API v1.

DATA_CONTRACTS.md quy định chính thức enum và UUID trong dữ liệu trao đổi.
Silver dùng cùng mô hình Product/Event, với datetime UTC thay cho chuỗi.
Bộ kiểm tra bản ghi không thực hiện I/O: ETL và giao dịch cơ sở dữ liệu
còn phải kiểm tra sản phẩm có trong danh mục và quyền sở hữu phiên/giỏ
xuyên suốt các bản ghi.
"""

import re
import unicodedata
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Annotated, Literal, Self
from urllib.parse import urlsplit
from uuid import UUID

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    HttpUrl,
    PlainSerializer,
    StringConstraints,
    TypeAdapter,
    field_validator,
    model_serializer,
    model_validator,
)
from pydantic_core import PydanticCustomError

SCHEMA_VERSION = 1
EVENT_WEIGHTS = MappingProxyType({"view": 1, "add_to_cart": 3, "purchase": 5})
LEGACY_CLICK_WEIGHT = 2
_UTC_PATTERN = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)$"
)
_HTTP_URL = TypeAdapter(HttpUrl)


def _validate_id(value: str) -> str:
    if value != value.strip() or any(
        unicodedata.category(char) == "Cc" for char in value
    ):
        raise ValueError("IDs must not contain controls or surrounding whitespace")
    return value


BusinessId = Annotated[
    str, StringConstraints(min_length=1, max_length=128), AfterValidator(_validate_id)
]
PathId = Annotated[
    str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
]


def _validate_product_id(value: str) -> str:
    source, separator, raw_id = value.partition(":")
    if (
        not separator
        or not source
        or not raw_id
        or len(source) > 64
        or any(char.isspace() for char in value)
    ):
        raise ValueError("product_id must be <source>:<raw_id> without whitespace")
    return value


ProductId = Annotated[BusinessId, AfterValidator(_validate_product_id)]


def _parse_utc(value: object) -> datetime:
    if isinstance(value, str):
        if not _UTC_PATTERN.fullmatch(value):
            raise ValueError("timestamps require ISO 8601 UTC with Z or +00:00")
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime):
        raise PydanticCustomError(
            "utc_timestamp",
            "timestamps must be UTC datetime values or ISO 8601 strings",
        )
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError("timestamps must have an explicit UTC timezone")
    return value.astimezone(UTC)


UtcTimestamp = Annotated[
    datetime,
    BeforeValidator(_parse_utc),
    PlainSerializer(
        lambda value: value.isoformat().replace("+00:00", "Z"),
        return_type=str,
        when_used="json",
    ),
]


def _normalize_uuid(value: object) -> str:
    if not isinstance(value, (str, UUID)):
        raise PydanticCustomError("uuid", "event_id must be a UUID")
    try:
        return str(UUID(str(value)))
    except ValueError as exc:
        raise ValueError("event_id must be a UUID") from exc


EventId = Annotated[str, BeforeValidator(_normalize_uuid)]
EventType = Literal["view", "add_to_cart", "purchase", "click"]  # click: historical data only
EventSource = Literal["synthetic", "demo"]
RecommendationKind = Literal["personalized", "substitute", "popular"]
BatchMethod = Literal["popularity", "tfidf", "als", "als_mmr"]
ApiMethod = Literal["popularity", "tfidf", "als", "als_mmr", "session", "fpgrowth"]
AttributionSource = Literal[
    "organic", "personalized", "substitute", "complement", "popular"
]
AbGroup = Literal["treatment", "control"]
Placement = Literal["home", "pdp", "cart"]
FiniteNumber = Annotated[float, Field(allow_inf_nan=False)]
PositiveNumber = Annotated[FiniteNumber, Field(gt=0)]
Probability = Annotated[FiniteNumber, Field(gt=0, le=1)]
Rank = Annotated[int, Field(ge=1, le=2147483647)]
RecommendationLimit = Annotated[int, Field(ge=1, le=50)]


def _validate_url(value: str) -> str:
    if any(char.isspace() or unicodedata.category(char) == "Cc" for char in value):
        raise ValueError("URLs must not contain whitespace or controls")
    parts = urlsplit(value)
    if parts.scheme not in {"http", "https"} or not parts.netloc:
        raise ValueError("URLs must be absolute HTTP/HTTPS URLs")
    _HTTP_URL.validate_python(value)
    return value


WebUrl = Annotated[
    str, StringConstraints(max_length=2048), AfterValidator(_validate_url)
]


class ContractModel(BaseModel):
    """Cấm trường lạ, tự ép kiểu dữ liệu JSON cơ bản và số không hữu hạn."""

    model_config = ConfigDict(
        extra="forbid", strict=True, validate_default=True, allow_inf_nan=False
    )


class UserProfile(ContractModel):
    """Nhân khẩu học Việt Nam mô phỏng; mã sở thích tham chiếu hệ phân loại."""

    user_id: BusinessId
    name: Annotated[str, StringConstraints(min_length=1, max_length=128)]
    gender: Literal["male", "female", "other"]
    age: Annotated[int, Field(ge=13, le=100)]
    city: str
    primary_interest: BusinessId
    secondary_interest: BusinessId | None = None
    created_at: UtcTimestamp


class Product(ContractModel):
    """Một phiên bản thông tin sản phẩm Bronze/Silver, cũng là nội dung sản phẩm trong API."""

    product_id: ProductId
    name: Annotated[str, StringConstraints(min_length=1, max_length=512)]
    category_id: BusinessId
    source: Annotated[BusinessId, StringConstraints(max_length=64)]
    collected_at: UtcTimestamp
    description: Annotated[str, StringConstraints(max_length=20000)] | None = None
    brand: Annotated[str, StringConstraints(max_length=256)] | None = None
    image_url: WebUrl | None = None
    product_url: WebUrl | None = None
    attributes: dict[Annotated[str, StringConstraints(min_length=1)], str] = Field(
        default_factory=dict
    )

    @field_validator("description", "brand", mode="before")
    @classmethod
    def normalize_blank_text(cls, value: object) -> object:
        """Đưa mô tả và thương hiệu tùy chọn chỉ chứa khoảng trắng về null."""
        return None if isinstance(value, str) and not value.strip() else value

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        """Yêu cầu ít nhất một ký tự nhìn thấy, không âm thầm cắt khoảng trắng."""
        if not value.strip():
            raise ValueError("name must not be blank")
        return value

    @field_validator("category_id")
    @classmethod
    def validate_category(cls, value: str) -> str:
        """Giữ mã nhóm sản phẩm ở dạng chữ thường theo CONVENTIONS.md."""
        if value != value.lower():
            raise ValueError("category_id must be lowercase")
        return value

    @model_validator(mode="after")
    def validate_source(self) -> Self:
        """Yêu cầu nguồn danh mục khớp tiền tố ID sản phẩm."""
        if ":" in self.source or self.product_id.partition(":")[0] != self.source:
            raise ValueError("source must match the product_id prefix")
        return self


class Event(ContractModel):
    """Tám trường nghiệp vụ bất biến của một sự kiện Bronze/Silver."""

    event_id: EventId
    user_id: BusinessId
    session_id: BusinessId
    product_id: ProductId
    event_type: EventType
    event_at: UtcTimestamp
    source: EventSource
    cart_id: BusinessId | None = None

    @model_validator(mode="after")
    def require_cart(self) -> Self:
        """Thêm giỏ và mua hàng phải xác định giỏ hàng."""
        if self.event_type in {"add_to_cart", "purchase"} and self.cart_id is None:
            raise ValueError("add_to_cart and purchase require cart_id")
        return self


class GoldProduct(Product):
    """Phiên bản danh mục được chọn cho một lần chạy batch cụ thể."""

    run_id: PathId


class Interaction(ContractModel):
    """Tổng hợp có trọng số theo người dùng/sản phẩm trong cửa sổ huấn luyện, đã loại trùng."""

    run_id: PathId
    user_id: BusinessId
    product_id: ProductId
    interaction_weight: PositiveNumber
    last_event_at: UtcTimestamp


def _validate_sorted_products(value: list[str]) -> list[str]:
    if value != sorted(set(value)):
        raise ValueError("product IDs must be unique and sorted ascending")
    return value


SortedProducts = Annotated[
    list[ProductId], Field(min_length=1), AfterValidator(_validate_sorted_products)
]


class Basket(ContractModel):
    """Giỏ của một người dùng, chỉ tổng hợp từ sự kiện add_to_cart."""

    run_id: PathId
    cart_id: BusinessId
    user_id: BusinessId
    session_id: BusinessId
    product_ids: SortedProducts
    first_event_at: UtcTimestamp
    last_event_at: UtcTimestamp

    @model_validator(mode="after")
    def validate_time_range(self) -> Self:
        """Giỏ hàng không thể kết thúc trước sự kiện đầu tiên của nó."""
        if self.first_event_at > self.last_event_at:
            raise ValueError("first_event_at must not exceed last_event_at")
        return self


class SeenProduct(ContractModel):
    """Sản phẩm đã xem được xác định trong cùng danh mục và lần huấn luyện."""

    run_id: PathId
    user_id: BusinessId
    product_id: ProductId


class Recommendation(ContractModel):
    """Một sản phẩm gợi ý trong phản hồi API."""

    product_id: ProductId
    rank: Rank
    score: FiniteNumber
    method: ApiMethod

    @model_validator(mode="after")
    def validate_score(self) -> Self:
        """Điểm tuân theo miền giá trị của phương pháp; điểm ALS và MMR có thể âm."""
        if self.method == "popularity" and self.score <= 0:
            raise ValueError("popularity scores must be positive")
        if self.method in {"tfidf", "session"} and not 0 <= self.score <= 1:
            raise ValueError("tfidf/session scores must lie in [0, 1]")
        if self.method == "fpgrowth" and not 0 < self.score <= 1:
            raise ValueError("fpgrowth scores must lie in (0, 1]")
        return self


class RecommendationItem(Recommendation):
    """Một dòng Gold recommendation_items, chỉ dùng thuật toán batch."""

    run_id: PathId
    kind: RecommendationKind
    context_id: BusinessId
    method: BatchMethod

    @model_validator(mode="after")
    def validate_context(self) -> Self:
        """Kiểm tra ngữ cảnh và thuật toán được phép cho từng loại gợi ý batch."""
        if self.kind == "popular":
            if self.context_id != "global" or self.method != "popularity":
                raise ValueError(
                    "popular requires global context and popularity method"
                )
        elif self.kind == "substitute":
            _validate_product_id(self.context_id)
            if self.context_id == self.product_id or self.method != "tfidf":
                raise ValueError("substitute requires tfidf and a different product")
        return self


def validate_recommendation_items(items: Sequence[RecommendationItem]) -> None:
    """Kiểm tra khóa và thứ hạng các dòng Gold, không phụ thuộc thứ tự vật lý trong file.

    Khóa ngoại danh mục, nhóm sản phẩm và lọc lịch sử đã xem còn cần danh mục
    và lịch sử của lần chạy, được bộ nhập dữ liệu kiểm tra trong T08.
    """
    groups: dict[tuple[str, str, str], list[RecommendationItem]] = defaultdict(list)
    for item in items:
        groups[(item.run_id, item.kind, item.context_id)].append(item)
    for group in groups.values():
        if len({item.product_id for item in group}) != len(group):
            raise ValueError("duplicate recommendation product key")
        if len(group) > 200 or sorted(item.rank for item in group) != list(
            range(1, len(group) + 1)
        ):
            raise ValueError("Gold ranks must be consecutive from 1, at most 200 rows")


class AssociationRule(ContractModel):
    """Luật FP-Growth có một sản phẩm vế phải và tập vế trái ở dạng chuẩn."""

    run_id: PathId
    antecedent_ids: SortedProducts
    consequent_id: ProductId
    support: Probability
    confidence: Probability
    lift: PositiveNumber

    @model_validator(mode="after")
    def validate_consequent(self) -> Self:
        """Sản phẩm vế phải không được đồng thời thuộc vế trái."""
        if self.consequent_id in self.antecedent_ids:
            raise ValueError("consequent_id must not belong to antecedent_ids")
        return self


class ProductsQuery(ContractModel):
    """Tham số phân trang danh mục sản phẩm đã được kiểm tra."""

    limit: Annotated[int, Field(ge=1, le=100)] = 20
    offset: Annotated[int, Field(ge=0)] = 0


class PersonalizedQuery(ContractModel):
    """Tham số gợi ý cá nhân hóa đã được kiểm tra."""

    user_id: BusinessId
    limit: RecommendationLimit = 10
    session_id: BusinessId | None = None


class SubstitutesQuery(ContractModel):
    """Tham số gợi ý sản phẩm thay thế cùng nhóm đã được kiểm tra."""

    product_id: ProductId
    limit: RecommendationLimit = 10


class ComplementsRequest(ContractModel):
    """Giỏ tối đa 100 ID đầu vào; loại trùng sau khi kiểm tra kích thước."""

    product_ids: Annotated[list[ProductId], Field(max_length=100)]
    limit: RecommendationLimit = 10
    user_id: BusinessId | None = None
    session_id: BusinessId | None = None
    ab_group: AbGroup | None = None
    placement: Placement = "cart"

    @field_validator("product_ids")
    @classmethod
    def deduplicate_products(cls, value: list[str]) -> list[str]:
        """Coi giỏ hàng là tập hợp có thứ tự duyệt xác định."""
        return sorted(set(value))


class EventCreate(Event):
    """Điểm tiếp nhận sự kiện chỉ chấp nhận sự kiện demo, có thể kèm nguồn gợi ý."""

    source: Literal["demo"]
    recommendation_source: AttributionSource = "organic"
    recommendation_method: ApiMethod | None = None
    rec_request_id: EventId | None = None
    rec_position: Rank | None = None
    ab_group: AbGroup | None = None

    @model_validator(mode="after")
    def validate_event_attribution(self) -> Self:
        if (
            self.recommendation_source == "organic"
            and self.recommendation_method is not None
        ):
            raise ValueError(
                "recommendation_method must be null when recommendation_source is organic"
            )
        return self


class HealthResponse(ContractModel):
    """Chỉ kiểm tra tiến trình còn hoạt động, độc lập với cơ sở dữ liệu và snapshot."""

    status: Literal["ok"] = "ok"


class ProductsResponse(ContractModel):
    """Một trang danh mục; mảng items rỗng khi vượt quá trang cuối."""

    items: list[Product]


class EventResponse(ContractModel):
    """Sự kiện mới và yêu cầu gửi lại tương đương đều trả cùng nội dung UUID."""

    event_id: EventId


class OrderItemAttribution(ContractModel):
    """Nguồn gợi ý của từng sản phẩm trong đơn hàng demo."""

    product_id: ProductId
    recommendation_source: AttributionSource = "organic"
    recommendation_method: ApiMethod | None = None
    rec_request_id: EventId | None = None
    rec_position: Rank | None = None

    @model_validator(mode="after")
    def validate_attribution(self) -> Self:
        if (
            self.recommendation_source == "organic"
            and self.recommendation_method is not None
        ):
            raise ValueError(
                "recommendation_method must be null when recommendation_source is organic"
            )
        return self


class OrderCreate(ContractModel):
    """Checkout demo hoàn tất ngay; order_id do client giữ để retry an toàn."""

    order_id: EventId
    user_id: BusinessId
    session_id: BusinessId
    cart_id: BusinessId
    product_ids: Annotated[list[ProductId], Field(min_length=1, max_length=100)]
    ab_group: AbGroup | None = None
    item_attributions: Annotated[
        list[OrderItemAttribution], Field(default_factory=list, max_length=100)
    ]

    @field_validator("product_ids")
    @classmethod
    def unique_products(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("product_ids must be unique")
        return sorted(value)

    @model_validator(mode="after")
    def validate_attributions(self) -> Self:
        seen: set[str] = set()
        products = set(self.product_ids)
        for item in self.item_attributions:
            if item.product_id in seen:
                raise ValueError("item_attributions product_ids must be unique")
            if item.product_id not in products:
                raise ValueError(
                    "item_attributions product_id must belong to product_ids"
                )
            seen.add(item.product_id)
        return self

    def attribution_map(self) -> dict[str, tuple[AttributionSource, ApiMethod | None]]:
        mapped: dict[str, tuple[AttributionSource, ApiMethod | None]] = {
            pid: ("organic", None) for pid in self.product_ids
        }
        for item in self.item_attributions:
            mapped[item.product_id] = (
                item.recommendation_source,
                item.recommendation_method,
            )
        return mapped

    def trace_attribution_map(
        self,
    ) -> dict[str, tuple[AttributionSource, ApiMethod | None, str | None, int | None]]:
        mapped: dict[
            str, tuple[AttributionSource, ApiMethod | None, str | None, int | None]
        ] = {pid: ("organic", None, None, None) for pid in self.product_ids}
        for item in self.item_attributions:
            mapped[item.product_id] = (
                item.recommendation_source,
                item.recommendation_method,
                item.rec_request_id,
                item.rec_position,
            )
        return mapped


class OrderResponse(ContractModel):
    order_id: EventId
    status: Literal["completed"]
    product_ids: list[ProductId]
    created_at: UtcTimestamp


class ConversionBreakdownRow(ContractModel):
    key: str
    views: Annotated[int, Field(ge=0)] = 0
    add_to_carts: Annotated[int, Field(ge=0)] = 0
    items_sold: Annotated[int, Field(ge=0)] = 0
    buyers: Annotated[int, Field(ge=0)] = 0
    orders: Annotated[int, Field(ge=0)] = 0
    gmv_usd: FiniteNumber = 0.0


class PositionPerformanceRow(ContractModel):
    position_bucket: str
    impressions: Annotated[int, Field(ge=0)] = 0
    clicks: Annotated[int, Field(ge=0)] = 0
    ctr: FiniteNumber | None = None
    items_sold: Annotated[int, Field(ge=0)] = 0
    gmv_usd: FiniteNumber = 0.0


class AbGroupMetrics(ContractModel):
    ab_group: AbGroup
    users: Annotated[int, Field(ge=0)] = 0
    buyers: Annotated[int, Field(ge=0)] = 0
    conversion_rate: FiniteNumber | None = None
    orders: Annotated[int, Field(ge=0)] = 0
    items_sold: Annotated[int, Field(ge=0)] = 0
    items_per_order: FiniteNumber | None = None
    gmv_usd: FiniteNumber = 0.0
    revenue_per_user: FiniteNumber | None = None
    aov_usd: FiniteNumber | None = None
    impressions: Annotated[int, Field(ge=0)] = 0
    rec_clicks: Annotated[int, Field(ge=0)] = 0
    ctr: FiniteNumber | None = None


class AbTestSummary(ContractModel):
    treatment: AbGroupMetrics
    control: AbGroupMetrics
    conversion_lift_pct: FiniteNumber | None = None
    revenue_per_user_lift_pct: FiniteNumber | None = None
    aov_lift_pct: FiniteNumber | None = None
    items_per_order_lift_pct: FiniteNumber | None = None
    ctr_lift_pct: FiniteNumber | None = None
    z_score: FiniteNumber | None = None
    p_value: FiniteNumber | None = None
    statistically_significant: bool = False


class OnlineConversionResponse(ContractModel):
    """Thống kê phễu tương tác (xem, thêm giỏ, đơn hàng, sản phẩm, doanh thu) từ gợi ý."""

    attribution_window_hours: Annotated[int, Field(ge=1)] = 24
    total_impressions: Annotated[int, Field(ge=0)] = 0
    ctr: FiniteNumber | None = None
    total_views: Annotated[int, Field(ge=0)] = 0
    attributed_views: Annotated[int, Field(ge=0)] = 0
    view_attribution_rate: FiniteNumber | None = None
    total_add_to_carts: Annotated[int, Field(ge=0)] = 0
    attributed_add_to_carts: Annotated[int, Field(ge=0)] = 0
    add_to_cart_attribution_rate: FiniteNumber | None = None
    total_orders: Annotated[int, Field(ge=0)]
    attributed_orders: Annotated[int, Field(ge=0)] = 0
    order_attribution_rate: FiniteNumber | None = None
    total_buyers: Annotated[int, Field(ge=0)]
    attributed_buyers: Annotated[int, Field(ge=0)] = 0
    buyer_conversion_rate: FiniteNumber | None = None
    total_items_sold: Annotated[int, Field(ge=0)]
    attributed_items_sold: Annotated[int, Field(ge=0)] = 0
    item_attribution_rate: FiniteNumber | None = None
    distinct_attributed_products: Annotated[int, Field(ge=0)]
    total_gmv_usd: FiniteNumber = 0.0
    attributed_gmv_usd: FiniteNumber = 0.0
    gmv_attribution_rate: FiniteNumber | None = None
    avg_order_value_usd: FiniteNumber | None = None
    direct_orders: Annotated[int, Field(ge=0)] = 0
    direct_buyers: Annotated[int, Field(ge=0)] = 0
    direct_items_sold: Annotated[int, Field(ge=0)] = 0
    direct_gmv_usd: FiniteNumber = 0.0
    view_through_orders: Annotated[int, Field(ge=0)] = 0
    view_through_buyers: Annotated[int, Field(ge=0)] = 0
    view_through_items_sold: Annotated[int, Field(ge=0)] = 0
    view_through_gmv_usd: FiniteNumber = 0.0
    pure_organic_items_sold: Annotated[int, Field(ge=0)] = 0
    pure_organic_gmv_usd: FiniteNumber = 0.0
    by_method: list[ConversionBreakdownRow] = Field(default_factory=list)
    by_source: list[ConversionBreakdownRow] = Field(default_factory=list)
    by_position: list[PositionPerformanceRow] = Field(default_factory=list)
    ab_test: AbTestSummary | None = None


class RecommendationResponse(ContractModel):
    """Gợi ý được đánh lại thứ hạng liên tiếp sau bước lọc riêng của yêu cầu."""

    run_id: PathId
    rec_request_id: EventId | None = None
    ab_group: AbGroup | None = None
    placement: Placement | None = None
    items: list[Recommendation]

    @model_serializer(mode="wrap")
    def _serialize_optional_telemetry(self, handler):
        data = handler(self)
        for key in ("rec_request_id", "ab_group", "placement"):
            if data.get(key) is None:
                data.pop(key, None)
        return data

    @model_validator(mode="after")
    def validate_items(self) -> Self:
        """Phản hồi được sắp theo thứ hạng và không chứa sản phẩm trùng."""
        if [item.rank for item in self.items] != list(range(1, len(self.items) + 1)):
            raise ValueError("response ranks must be consecutive from 1 in order")
        if len({item.product_id for item in self.items}) != len(self.items):
            raise ValueError("response product IDs must be unique")
        return self


ErrorCode = Literal[
    "PRODUCT_NOT_FOUND",
    "EVENT_ID_CONFLICT",
    "ORDER_ID_CONFLICT",
    "IDENTITY_CONFLICT",
    "VALIDATION_ERROR",
    "SNAPSHOT_UNAVAILABLE",
    "DATABASE_UNAVAILABLE",
    "INTERNAL_ERROR",
]


class ErrorField(ContractModel):
    """Lỗi kiểm tra dữ liệu tại một trường cụ thể của yêu cầu."""

    path: str
    message: str


class ErrorDetail(ContractModel):
    """Chi tiết lỗi chuẩn v1; fields luôn là mảng."""

    code: ErrorCode
    message: str
    fields: list[ErrorField] = Field(default_factory=list)


class ErrorResponse(ContractModel):
    """Cấu trúc lỗi dùng chung cho mọi phản hồi HTTP lỗi."""

    detail: ErrorDetail
