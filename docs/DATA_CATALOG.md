# Data Catalog của hệ thống gợi ý sản phẩm

> Tài liệu này là bản đồ dữ liệu của toàn bộ dự án: dữ liệu đầu vào, dữ liệu hành vi, các lớp Data Lake, mô hình, dữ liệu phục vụ API và trạng thái phiên. Schema chuẩn vẫn được kiểm tra bằng `src/recommender/schemas.py`, migration PostgreSQL và [DATA_CONTRACTS.md](DATA_CONTRACTS.md).

## 1. Phạm vi và nguyên tắc đọc tài liệu

- `raw/` là dữ liệu đầu vào để tái tạo; không dùng trực tiếp cho API.
- `bronze/` là dữ liệu gốc đã đóng gói JSONL và manifest, giữ lại để có thể chạy ETL lại.
- `silver/` là dữ liệu đã kiểm tra schema, khử trùng và lưu Parquet.
- `gold/` là một snapshot bất biến của một lần train; mỗi snapshot có `run_id` riêng.
- PostgreSQL là lớp phục vụ online: catalog active, event website, đơn hàng và kết quả gợi ý của run đang active.
- Kafka chỉ là đường truyền tạm giữa producer và consumer. MinIO là bản sao object storage tùy chọn của các lớp Data Lake; bản local vẫn là nguồn kiểm tra trong môi trường hiện tại.
- Phiên/giỏ ở frontend được giữ theo từng tab bằng `sessionStorage`; chúng không được lưu vào Redis trong phiên bản này.

## 2. Sơ đồ luồng dữ liệu

```mermaid
flowchart LR
    R1["data/raw/users_1000.json\nJSON array UserProfile"]
    R2["data/raw/products_bestbuy_1000.json\nJSON array Product"]
    U["Bronze users\nusers.jsonl + manifest.json"]
    P["Bronze products\nproducts.jsonl + manifest.json"]
    K["Kafka topic\nproduct-events\nEvent JSON"]
    E["Bronze events\nevents.jsonl theo batch\n+ manifest.json"]
    M[("MinIO\nbronze/silver/gold")]
    S["Silver Parquet\nproducts/events"]
    Q["Quarantine + quality\nParquet/JSON"]
    G["Gold snapshot\nrun_id + manifest"]
    DB[("PostgreSQL\nserving tables")]
    API["FastAPI\nproducts/events/recommendations/orders"]
    UI["React frontend\nhoặc Streamlit cũ"]
    SS["sessionStorage\nuser/session/cart/pending"]

    R1 --> U
    R2 --> P
    P --> K
    U --> K
    K --> E
    E --> S
    P --> S
    S --> Q
    S --> G
    U -. "tùy chọn đồng bộ" .-> M
    E -. "tùy chọn đồng bộ" .-> M
    S -. "tùy chọn đồng bộ" .-> M
    G -. "tùy chọn đồng bộ" .-> M
    G --> DB
    DB --> API
    UI <--> API
    UI <--> SS
    UI -->|event website| DB
```

## 3. Bảng kiểm kê nơi lưu trữ

| Nhóm dữ liệu | Dạng | Vị trí local | Nơi dùng/đọc | Ghi chú |
|---|---|---|---|---|
| Seed user | JSON array | `data/raw/users_1000.json` | Bộ sinh/ingestion | Dữ liệu gốc, 1.000 user ban đầu |
| Seed product | JSON array | `data/raw/products_bestbuy_1000.json` | Catalog ingestion | Dữ liệu gốc từ BestBuy snapshot |
| Bronze users | JSONL + `manifest.json` | `data/bronze/users/` | Producer, ETL | Mỗi dòng là một `UserProfile` |
| User đến theo thời gian | JSONL + manifest từng user | `data/bronze/users/streaming/user_<n>/` | Continuous worker, ETL | Sinh thêm mặc định mỗi 10 phút; có `arrival_state.json` |
| Bronze products | JSONL + `manifest.json` | `data/bronze/products/` | Producer, ETL, catalog | Một dòng là một phiên bản product |
| Bronze events | JSONL + manifest từng micro-batch | `data/bronze/events/{streaming,a00_smoke,users_smoke}/batch_<uuid>/` | ETL | Consumer ghi batch 500 dòng hoặc flush theo thời gian |
| Silver products/events | Parquet + manifest dataset | `data/silver/products/<dataset_version>/`, `data/silver/events/<dataset_version>/` | Publisher Gold | Chỉ chứa bản ghi hợp lệ, đã dedup |
| Silver quarantine | Parquet | `data/silver/quarantine/<dataset_version>/` | Chẩn đoán ETL | Giữ `raw`, lý do loại và file nguồn |
| Silver quality | JSON | `data/silver/quality/<dataset_version>.json` | Kiểm tra chất lượng | Đếm input/accepted/duplicate/rejected |
| Gold tables | Parquet | `data/gold/<run_id>/<table>/` | Importer/API | Snapshot bất biến của một lần train |
| Gold model artifacts | Spark ML metadata/Parquet | `data/gold/<run_id>/models/` | Importer/serving | ALS, TF-IDF, FP-Growth và mapping index |
| Gold manifest | JSON | `data/gold/<run_id>/manifest.json` | Importer/kiểm fingerprint | Mô tả cutoff, tham số, môi trường, số dòng, checksum |
| Serving online | PostgreSQL | DB `recommender` | FastAPI | Chỉ run active được API đọc |
| Event transport | Kafka record JSON | topic `product-events` | Producer → consumer | Không phải nơi lưu bền vững cuối cùng |
| Object storage | S3 object | MinIO buckets `bronze`, `silver`, `gold` | Chia sẻ/backup | Đồng bộ tùy chọn, prefix immutable |
| Frontend state | JSON trong Web Storage | key `recommendation-shop-v1` trong `sessionStorage` | React | Giữ user/session/cart/pending event/order retry theo tab |
| Retrain state | JSON | `data/runtime/retrain_state.json` | Retrain worker | Lần thử gần nhất, run gần nhất, cutover taxonomy |
| Log vận hành | text log | `stream.log`, `stream_error.log`, `retrain.log`, `data/*-log` | Debug | Không phải dữ liệu train chính thức |

## 4. Schema dữ liệu chi tiết

### 4.1. User profile

Nguồn canonical: `UserProfile` trong `src/recommender/schemas.py`. Định dạng trao đổi là JSON/JSONL.

| Trường | Kiểu | Bắt buộc | Ý nghĩa |
|---|---|---:|---|
| `user_id` | string, 1–128 ký tự | Có | Mã người dùng giả danh, ví dụ `u_syn_0001`, `u_live_0001` |
| `name` | string | Có | Tên mô phỏng |
| `gender` | enum `male`, `female`, `other` | Có | Giới tính mô phỏng |
| `age` | integer 13–100 | Có | Tuổi mô phỏng |
| `city` | string | Có | Thành phố |
| `primary_interest` | string | Có | Category chính, phải tồn tại trong catalog |
| `secondary_interest` | string/null | Không | Category phụ |
| `created_at` | ISO-8601 UTC | Có | Thời điểm tạo profile |

Không có bảng `users` trong PostgreSQL v1. `user_id` được kiểm tra như mã giả danh khi xuất hiện trong event/order; muốn có đăng nhập thật cần bổ sung identity table và authentication.

### 4.2. Product / catalog

Canonical product dùng chung ở Bronze, Silver và response API (Gold thêm `run_id`).

| Trường | Kiểu | Bắt buộc | Ý nghĩa |
|---|---|---:|---|
| `product_id` | string dạng `<source>:<raw_id>` | Có | Khóa sản phẩm, ví dụ `bestbuy:1005118` |
| `name` | string 1–512 | Có | Tên hiển thị |
| `category_id` | string lowercase | Có | Mã danh mục |
| `source` | string tối đa 64 | Có | Nguồn catalog; phải khớp tiền tố `product_id` |
| `collected_at` | ISO-8601 UTC | Có | Thời điểm thu thập phiên bản catalog |
| `description` | string/null | Không | Mô tả sản phẩm |
| `brand` | string/null | Không | Thương hiệu |
| `image_url` | HTTP(S) URL/null | Không | Ảnh sản phẩm |
| `product_url` | HTTP(S) URL/null | Không | Link nguồn |
| `attributes` | map<string,string> | Có, mặc định `{}` | Giá, model, tags, trạng thái…; mọi value là string |

Giá hiện được giữ trong `attributes["price"]` dạng chuỗi, không có cột tiền riêng trong schema canonical.

### 4.3. Hành vi người dùng (Event)

Một event được serialize thành một dòng JSONL hoặc một Kafka message. Event nghiệp vụ có tám trường:

| Trường | Kiểu | Bắt buộc | Ý nghĩa |
|---|---|---:|---|
| `event_id` | UUID | Có | Khóa idempotency; retry phải giữ nguyên |
| `user_id` | string | Có | User thực hiện hành vi |
| `session_id` | string | Có | Phiên trình duyệt/phiên mô phỏng |
| `product_id` | ProductId | Có | Sản phẩm tác động |
| `event_type` | enum `view`, `add_to_cart`, `purchase`, `click` | Có | Loại hành vi; `click` chỉ còn trong dữ liệu lịch sử |
| `event_at` | ISO-8601 UTC | Có | Thời điểm hành vi xảy ra |
| `source` | enum `synthetic`, `demo` | Có | Bộ sinh hoặc website demo |
| `cart_id` | string/null | Có với `add_to_cart`/`purchase` | Giỏ gắn với một user và một session |

Trọng số train hiện tại: `view = 1`, `add_to_cart = 3`, `purchase = 5`. Dữ liệu lịch sử có `click` được đọc tương thích với trọng số `2`; bộ sinh mới không phát sinh `click`.

Trong PostgreSQL, event có thêm metadata lưu trữ:

| Trường DB | Kiểu | Ý nghĩa |
|---|---|---|
| `received_at` | `TIMESTAMPTZ` | Thời điểm API nhận/commit event |
| `catalog_run_id` | `path_id` | Run catalog dùng để kiểm tra `product_id` |

`received_at` và `catalog_run_id` không thuộc payload nghiệp vụ gửi từ client.

### 4.4. Manifest của Bronze

Mỗi gói JSONL được công bố bằng `manifest.json` sau khi file dữ liệu ghi xong.

| Trường | Ý nghĩa |
|---|---|
| `schema_version` | Phiên bản schema, hiện là `1` |
| `created_at`, `collected_at` | Mốc tạo/công bố UTC |
| `source` | `bestbuy`, `synthetic-users`, `synthetic` hoặc `kafka` |
| `record_count` | Số dòng trong JSONL |
| `checksum_sha256` | SHA-256 của file JSONL |
| `code_commit`, `code_dirty` | Provenance mã nguồn |
| `generator_version` | Phiên bản bộ sinh nếu có |
| `catalog_version` | Fingerprint catalog liên quan |
| `seed` | Seed tái lập, có thể null |
| `parameters` | Tham số sinh/consumer |
| `counts` | Số product/user/session/cart/event và phân bố event |
| `event_time_min`, `event_time_max` | Khoảng thời gian event, null với catalog/user |
| `files` | `path`, `format`, `rows`, `bytes`, `sha256` |
| `dataset_version` | Định danh bất biến của gói |

### 4.5. Silver và dữ liệu loại

Silver Parquet giữ cùng các trường canonical nhưng timestamp đã là Spark `TimestampType`:

- `silver/products`: toàn bộ 10 trường Product, với `attributes` là `MapType(StringType,StringType)`.
- `silver/events`: `event_id`, `user_id`, `session_id`, `product_id`, `event_type`, `event_at`, `source`, `cart_id`.
- `silver/quarantine`: `reason`, `detail`, `record_key`, `raw`, `source_file`.
- `silver/quality/<dataset_version>.json`: `input_rows`, `accepted`, `duplicate`, `rejected` theo các lý do `invalid_json`, `invalid_schema`, `invalid_timestamp`, `unknown_product`, `invalid_cart_owner`, `conflicting_event_id`, `conflicting_product_version`.

ETL chỉ đọc các file được liệt kê trong manifest hợp lệ, khử trùng theo `(product_id,collected_at)` hoặc `event_id`, kiểm tra sản phẩm tồn tại và kiểm tra session/cart không bị nhiều user sở hữu.

### 4.6. Gold: bảng đầu vào và đầu ra của train

Tất cả bảng Gold nằm dưới cùng một `data/gold/<run_id>/` và đều có `run_id`.

| Bảng | Dạng | Các trường | Cách tạo / mục đích |
|---|---|---|---|
| `products` | Parquet | `run_id`, toàn bộ Product | Catalog phiên bản as-of `training_end` |
| `interactions` | Parquet | `run_id`, `user_id`, `product_id`, `interaction_weight`, `last_event_at` | Tổng hợp event theo user–product sau dedup |
| `baskets` | Parquet | `run_id`, `cart_id`, `user_id`, `session_id`, `product_ids[]`, `first_event_at`, `last_event_at` | Tập sản phẩm từ `add_to_cart` trong một cart |
| `seen_products` | Parquet | `run_id`, `user_id`, `product_id` | Mọi sản phẩm user đã tương tác trước cutoff |
| `recommendation_items` | Parquet | `run_id`, `kind`, `context_id`, `product_id`, `rank`, `score`, `method` | Kết quả batch top-K |
| `association_rules` | Parquet | `run_id`, `antecedent_ids[]`, `consequent_id`, `support`, `confidence`, `lift` | Luật FP-Growth; có thể rỗng |

Ý nghĩa `recommendation_items`:

| `kind` | `context_id` | `method` | Ngữ nghĩa |
|---|---|---|---|
| `personalized` | `user_id` | `als`, `als_mmr` hoặc fallback popularity | Gợi ý riêng cho user |
| `substitute` | `product_id` | `tfidf` | Sản phẩm thay thế cùng danh mục/ngữ nghĩa |
| `popular` | `global` | `popularity` | Danh sách phổ biến toàn cục |

`rank` bắt đầu từ 1; `score` là điểm xếp hạng, không mặc định là xác suất.

### 4.7. Model artifacts và manifest Gold

| Vị trí | Dữ liệu |
|---|---|
| `models/als/` | Spark ALS `userFactors`, `itemFactors` và metadata |
| `models/als_user_index/` | Mapping chỉ số ALS → `user_id` |
| `models/als_product_index/` | Mapping chỉ số ALS → `product_id` |
| `models/tfidf/` | Spark PipelineModel gồm tokenizer/vectorizer/IDF |
| `models/tfidf_features/` | Vector đặc trưng theo product |
| `models/fpgrowth/` | Spark FP-Growth model và frequent itemsets |
| `manifest.json` | `run_id`, `dataset_version`, cutoff, seed, weights, hyperparameters, filters, environment, counts, file checksum |

Manifest Gold hiện ghi cả `personalized_method`, `mmr_lambda`, ALS params, FP-Growth thresholds, candidate limit, tie-break và cấu hình Spark/Python/Java.

### 4.8. Dữ liệu đánh giá (tùy chọn)

Khi chạy benchmark, `gold/<run_id>/evaluation/` có thể chứa bảng/JSON/CSV đánh giá theo model và cohort. Các metric chính gồm `recall_at_10`, `ndcg_at_10`, `ild`, `coverage`, `users`, `labels`, `avg_list_length` và `fallback_rate`, cùng thời gian từng stage. Chạy `--skip-evaluation` thì thư mục này có thể không tồn tại.

## 5. Schema PostgreSQL phục vụ online

Migration nằm ở `src/recommender/api/migrations/001_initial_schema.sql` và `002_demo_orders.sql`.

### 5.1. `batch_runs`

| Cột | Kiểu | Vai trò |
|---|---|---|
| `run_id` | `path_id` PK | ID snapshot |
| `dataset_version` | `path_id` | Silver dataset đầu vào |
| `schema_version` | `smallint` | Hiện là 1 |
| `manifest_sha256` | `char(64)` | Fingerprint manifest |
| `status` | `loading/ready/failed` | Trạng thái import |
| `training_start`, `training_end` | `timestamptz` | Cửa sổ học |
| `seed` | `bigint` | Seed train |
| `code_commit` | `text` | Provenance |
| `parameters`, `environment`, `row_counts` | `jsonb` | Tham số, môi trường, số dòng |
| `created_at`, `activated_at` | `timestamptz` | Vòng đời run |
| `error_message` | `text/null` | Lỗi import nếu có |

### 5.2. `serving_state`

Singleton một dòng: `singleton_id = 1`, `active_run_id` FK đến `batch_runs`, `updated_at`. API đọc run active từ đây.

### 5.3. `products`

Gồm `run_id` + 10 trường Product canonical. Khóa chính `(run_id, product_id)`, index `(run_id, category_id, product_id)`. Không dùng riêng `product_id` làm khóa vì nhiều snapshot có thể giữ nhiều phiên bản catalog.

### 5.4. `events`

| Cột | Kiểu | Ghi chú |
|---|---|---|
| `event_id` | UUID PK | Idempotency |
| `user_id`, `session_id`, `product_id` | `business_id` | Khóa nghiệp vụ |
| `event_type` | text | `view`, `click`, `add_to_cart`, `purchase` |
| `event_at` | `timestamptz` | Thời điểm hành vi |
| `source` | text | API website hiện là `demo` |
| `cart_id` | `business_id` nullable | Bắt buộc với add/purchase |
| `received_at` | `timestamptz` | Default thời điểm nhận |
| `catalog_run_id` | `path_id` | FK kép với `products` |

Index chính phục vụ session là `(user_id, session_id, event_at DESC, received_at DESC, event_id)`; các index khác phục vụ idempotency, cart ownership và export.

### 5.5. `recommendation_items`

Các cột: `run_id`, `kind`, `context_id`, `product_id`, `rank`, `score`, `method`. PK `(run_id, kind, context_id, product_id)` và unique `(run_id, kind, context_id, rank)`. Chỉ chứa kết quả batch; điểm session được tính lại trong request và không ghi ngược vào Gold.

### 5.6. `seen_products`

Các cột `run_id`, `user_id`, `product_id`; PK cả ba. Là lịch sử trước cutoff của snapshot, không phải cache event mới.

### 5.7. `association_rules`

Các cột `run_id`, `antecedent_ids TEXT[]`, `consequent_id`, `support`, `confidence`, `lift`. Có GIN index cho antecedent và B-tree index cho thứ tự confidence/lift.

### 5.8. `orders` và `order_items`

| Bảng | Cột chính | Ý nghĩa |
|---|---|---|
| `orders` | `order_id` UUID PK, `user_id`, `session_id`, `cart_id` UNIQUE, `catalog_run_id`, `status`, `created_at` | Đơn demo hoàn tất ngay, chưa có thanh toán/hóa đơn |
| `order_items` | `order_id`, `catalog_run_id`, `product_id` | Chi tiết sản phẩm trong đơn; PK `(order_id, product_id)` |

`POST /api/v1/orders` ghi order, order_items và một event `purchase` cho từng sản phẩm trong cùng transaction. Vì vậy `purchase` không phải dữ liệu do client gửi trực tiếp ở route event.

## 6. Dữ liệu phiên và giỏ hàng

React lưu một object JSON dưới key `recommendation-shop-v1` trong `sessionStorage` của từng tab. Các trường runtime chính:

| Trường | Ý nghĩa |
|---|---|
| `userId` | User demo đang chọn |
| `sessionId` | Phiên hiện tại |
| `cartId` | Giỏ hiện tại |
| `cart` | Danh sách Product đang nằm trong giỏ |
| `selected` | Product đang xem chi tiết |
| `pending` | Event đã tạo nhưng chưa gửi thành công |
| `failed` | Event lỗi vĩnh viễn để hiển thị/chẩn đoán |
| `interactedProductIds` | Item đã tương tác trong tab để trộn catalog |
| `catalogVisit` | Bộ đếm lần vào tab khám phá |
| `orderAttempt` | Payload order đang retry |
| `lastOrder` | Kết quả order gần nhất |
| `useSession` | Bật/tắt rerank theo phiên |

Khi event được API commit, bản ghi chính thức nằm ở PostgreSQL `events`. `sessionStorage` chỉ là state UI và hàng đợi retry; xóa tab sẽ mất state này nhưng không xóa event đã commit.

## 7. Quan hệ giữa các thực thể

```mermaid
erDiagram
    BATCH_RUNS ||--o| SERVING_STATE : "được chọn làm active"
    BATCH_RUNS ||--o{ PRODUCTS : "catalog snapshot"
    BATCH_RUNS ||--o{ RECOMMENDATION_ITEMS : "sinh ra"
    BATCH_RUNS ||--o{ SEEN_PRODUCTS : "lịch sử trước cutoff"
    BATCH_RUNS ||--o{ ASSOCIATION_RULES : "sinh ra"
    BATCH_RUNS ||--o{ EVENTS : "catalog_run_id"
    BATCH_RUNS ||--o{ ORDERS : "catalog_run_id"
    ORDERS ||--o{ ORDER_ITEMS : "gồm"
    PRODUCTS ||--o{ EVENTS : "được tác động"
    PRODUCTS ||--o{ RECOMMENDATION_ITEMS : "được gợi ý"
    PRODUCTS ||--o{ SEEN_PRODUCTS : "đã thấy"
    PRODUCTS ||--o{ ORDER_ITEMS : "được đặt"
    EVENTS }o--|| SESSION : "session_id (logic)"
    EVENTS }o--|| CART : "cart_id (logic)"
    SESSION }o--|| USER : "thuộc user (logic)"
    CART }o--|| USER : "thuộc user (logic)"

    BATCH_RUNS {
      string run_id PK
      string dataset_version
      string status
      timestamp training_start
      timestamp training_end
    }
    PRODUCTS {
      string run_id PK
      string product_id PK
      string category_id
      string source
    }
    EVENTS {
      uuid event_id PK
      string user_id
      string session_id
      string product_id
      string event_type
      timestamp event_at
      string cart_id
      string catalog_run_id
    }
    RECOMMENDATION_ITEMS {
      string run_id PK
      string kind PK
      string context_id PK
      string product_id PK
      int rank
      float score
      string method
    }
    SEEN_PRODUCTS {
      string run_id PK
      string user_id PK
      string product_id PK
    }
    ASSOCIATION_RULES {
      string run_id PK
      string[] antecedent_ids PK
      string consequent_id PK
      float support
      float confidence
      float lift
    }
    ORDERS {
      uuid order_id PK
      string user_id
      string session_id
      string cart_id UK
      string catalog_run_id
      string status
    }
    ORDER_ITEMS {
      uuid order_id PK
      string product_id PK
      string catalog_run_id
    }
```

`USER`, `SESSION` và `CART` trong sơ đồ là quan hệ logic, không phải ba bảng riêng trong PostgreSQL v1. Chúng được xác định từ các ID trong event/order và được khóa/kiểm tra ownership trong transaction.

## 8. Quan hệ dẫn xuất trong pipeline train

```mermaid
flowchart TD
    E[Silver events] --> I[interactions\nweight 1/3/5]
    E --> B[baskets\nchỉ add_to_cart]
    E --> V[seen_products\ntất cả event]
    P[Silver products as-of cutoff] --> I
    P --> B
    P --> V
    P --> TF[TF-IDF product vectors]
    I --> ALS[ALS + MMR]
    I --> POP[Popularity]
    TF --> SUB[TF-IDF substitutes]
    B --> FP[FP-Growth rules]
    ALS --> REC[recommendation_items personalized]
    SUB --> REC2[recommendation_items substitute]
    POP --> REC3[recommendation_items popular]
    REC --> SNAP[Gold snapshot]
    REC2 --> SNAP
    REC3 --> SNAP
    FP --> SNAP
    V --> SNAP
```

Trong request online có `session_id`, API đọc tối đa 20 event gần nhất trong 30 phút của đúng user/session từ PostgreSQL, giảm trọng số theo tuổi và rerank trên ứng viên batch. Điểm session không tạo thêm bảng Gold; nó chỉ tồn tại trong response request đó.

## 9. Số liệu runtime được kiểm tra tại thời điểm viết tài liệu

Các số dưới đây là inventory local, không phải schema cố định và sẽ tăng khi worker tiếp tục chạy:

| Chỉ số | Giá trị |
|---|---:|
| User profile rows trong `data/bronze/users/**/users.jsonl` | 1.058 |
| Event rows trong manifest `data/bronze/events/streaming/**` | 1.157.561 |
| Streaming event batches | 2.576 |
| Catalog product hiện tại | 1.000 |
| Gold run gần nhất đã ghi trong manifest | `run_20261201T000000Z_alsmmr_42_e2b0db9a` |

Muốn cập nhật con số mà không sửa tài liệu thủ công, cộng `record_count` trong các manifest Bronze; với Gold đọc `counts` trong `data/gold/<run_id>/manifest.json`.

## 10. Tài liệu nguồn liên quan

- [DATA_CONTRACTS.md](DATA_CONTRACTS.md): hợp đồng schema và ràng buộc chi tiết.
- [DATABASE.md](DATABASE.md): ERD/migration PostgreSQL.
- [ARCHITECTURE.md](ARCHITECTURE.md): luồng hệ thống và quyết định kiến trúc.
- [CONTINUOUS_CAMPAIGN.md](CONTINUOUS_CAMPAIGN.md): worker sinh user/event và retrain.
- [TECH_STACK.md](TECH_STACK.md): công nghệ và lý do chọn.
