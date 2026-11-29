# Giao diện React và FastAPI

Giao diện mua sắm chính từ ngày 29/11/2026 dùng React 19, TypeScript và Vite. Mã nguồn ở `frontend/`. API, PostgreSQL và pipeline huấn luyện tiếp tục dùng các hợp đồng hiện có. Streamlit vẫn ở `src/recommender/ui/` để đối chiếu; cổng 8501 là bản cũ.

## Chạy trên máy phát triển

Cần Node.js 22.12+ hoặc Node 24 và môi trường Python của dự án. Từ gốc repo, bật PostgreSQL/MinIO/Kafka nếu chưa chạy và chạy API với `.env` đúng máy:

```powershell
docker compose up -d
.\.venv\Scripts\python.exe -m uvicorn recommender.api.main:app --host 127.0.0.1 --port 8000
```

Nếu API đã chạy ở 8000 thì giữ tiến trình đó. Terminal khác:

```powershell
cd frontend
npm ci
npm run dev
```

Mở http://localhost:5173. Vite chỉ bind loopback và chuyển `/api` sang http://127.0.0.1:8000. Không cần mở CORS wildcard. Cấu hình endpoint khác qua biến môi trường của tiến trình Vite:

```powershell
$env:API_PROXY_TARGET='http://127.0.0.1:8000'
npm run dev
```

Database cần có active snapshot để trả catalog/gợi ý; frontend không tự import fixture, migrate hoặc train. Trên máy Thành, Gold 1.000 sản phẩm/100.000 sự kiện đã được kích hoạt; teammate cần import Gold bàn giao theo INTEGRATION.md. Địa chỉ `127.0.0.1` luôn chỉ máy đang chạy lệnh.

## Build và kiểm tra

```powershell
cd frontend
npm test
npm run build
npm run preview
```

`dist/` là bản build; preview phục vụ thử bản này ở 5173 và tiếp tục proxy API theo cấu hình Vite. Dừng dev server trước khi chạy preview cùng cổng. Đây là lệnh nghiệm thu local; triển khai public cần cấu hình reverse proxy/TLS và xác thực riêng. Không đưa `.env`, node_modules hoặc dist vào Git; `package-lock.json` được giữ để teammate dùng `npm ci`.

## Dữ liệu và thao tác

- Danh mục tải 100 sản phẩm mỗi request, hiển thị ngay phần đã có rồi tải tiếp ở nền. Tìm kiếm/lọc danh mục chạy trên dữ liệu đã tải; khi chưa đủ có chỉ báo tải thêm. Phân trang giao diện 20 món/trang.
- Trang đầu của phiên mới xáo trộn danh mục theo session, chưa gọi gợi ý cá nhân hóa. Sau khi user mở chi tiết hoặc thêm giỏ và quay lại tab Khám phá, trang đầu lấy tối đa 10 gợi ý theo phiên (đợi event gửi xong) cùng 10 sản phẩm khám phá không trùng. Nếu API có ít hơn 10 gợi ý, phần khám phá lấp đủ 20. Các trang sau tiếp tục danh mục đã xáo trộn; tìm kiếm và lọc danh mục giữ thứ tự lọc thông thường. Đổi user bắt đầu lại trạng thái này.
- Ảnh dùng `img`, lazy loading, async decoding và fallback khi hỏng. Trình duyệt tải trực tiếp ảnh nguồn; lần đầu còn phụ thuộc mạng và máy chủ ảnh Best Buy.
- Các nhóm gợi ý tải metadata song song, cache tối đa 500 bản ghi trong bộ nhớ theo `(run_id, product_id)`. Header `X-Expected-Run-ID` và retry cả nhóm một lần giúp tránh ghép metadata khác snapshot.
- Mỗi nhóm gợi ý yêu cầu tối đa 10 sản phẩm. Từng thẻ gợi ý hiện phương pháp theo trường `method` do API trả về: ALS, ALS + MMR, TF-IDF, FP-Growth, kết hợp theo phiên hoặc phổ biến. 10 món gợi ý ở trang Khám phá sau tương tác cũng có nhãn; món khám phá ngẫu nhiên không mang nhãn thuật toán. Nếu API chỉ có ít hơn 10 món hợp lệ thì giao diện hiện đúng số đó.
- Chỉ tải gợi ý cho trang đang mở: personalized ở danh mục, substitutes ở chi tiết, complements ở giỏ. Đổi giỏ không tải lại catalog.
- Mở chi tiết sản phẩm tạo một `view` mỗi lượt mở. Thêm giỏ tạo `add_to_cart`; bấm **Đặt hàng** trong giỏ hoàn tất đơn demo và API tạo một `purchase` cho mỗi món. Render, tìm kiếm, phân trang hoặc StrictMode không tự ghi event.
- Giỏ là tập sản phẩm duy nhất, mỗi món tính một lần. Giá lấy từ `attributes.price`; Best Buy dùng USD. Không quy đổi sang VND hoặc tạo giá giả. Tổng cộng bằng đơn vị tiền nhỏ nhất, tách từng tiền tệ; món không có giá không đưa vào tổng.
- “Dành riêng cho bạn” nằm dưới giỏ hàng. Danh sách giỏ cao khoảng 5 món rồi cuộn riêng, giúp khu vực gợi ý không bị đẩy quá xa khi giỏ nhiều sản phẩm.

## Phiên và retry

User, session, cart, sản phẩm đang chọn và hàng đợi lưu trong `sessionStorage` riêng của tab React. Tải lại tab giữ giỏ/hàng đợi; đóng tab kết thúc phần lưu này. Giỏ từ Streamlit không tự chuyển sang React vì hai ứng dụng có kho state khác nhau.

Thao tác thêm giỏ hiển thị ngay, event gửi ở nền. Queue chỉ có một lượt gửi hoạt động; retry giữ nguyên UUID, timestamp và user/session/cart của từng payload. Lỗi mạng, 408, 429 hoặc 5xx giữ event chờ và hiện nút thử lại; sự kiện lỗi vĩnh viễn được tách để không chặn những event sau. Có mạng lại hoặc mở lại tab sẽ thử gửi tiếp. Gợi ý phiên được tải lại sau khi event được API xác nhận.

Đổi user demo tạo session/cart mới và làm trống giỏ. Payload cũ chưa gửi giữ thông tin của user ban đầu. Khi đặt hàng, frontend gửi xong các event đang chờ rồi gọi `POST /api/v1/orders`; `order_id` được giữ trong `sessionStorage` để thử lại an toàn nếu mất mạng. Server ghi đơn và các `purchase` trong một transaction; thành công thì giỏ trống, hiện mã đơn. Đơn demo hoàn tất ngay, chưa có thanh toán, vận chuyển hoặc hóa đơn. Không đổi user hoặc chỉnh giỏ khi một lượt đặt hàng đang chờ retry. User demo chưa phải đăng nhập.

## Đối chiếu báo cáo

Báo cáo Word đã được đồng bộ phần luồng hành vi, đơn demo và giao diện React. Các số đo API/fixture trước đây vẫn là kết quả của thời điểm đo cũ, không phải benchmark frontend React hoặc mô hình 1–3–5. Cần đo riêng nếu muốn công bố hệ số cải thiện tốc độ hoặc chất lượng gợi ý sau retrain.
