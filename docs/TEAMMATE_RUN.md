# Hướng dẫn teammate chạy bản demo

Tài liệu này dành cho máy Windows sạch. Bản chạy nhanh dùng fixture 5 sản phẩm để kiểm tra toàn bộ luồng API → React. Dữ liệu sinh thật, Gold snapshot và `.env` không nằm trong Git.

## 1. Lấy đúng nhánh

```powershell
git clone https://github.com/ndthanhh/big-data-product-recommender.git
cd big-data-product-recommender
git fetch origin
git checkout codex/teammate-run
```

## 2. Cài môi trường

Cần Python 3.11, Node.js 22 trở lên và Docker Desktop.

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -e ".[pipeline,app,dev]"
Copy-Item .env.example .env
docker compose up -d
docker compose ps
```

Nếu cổng PostgreSQL 5432 trên máy đã bị chiếm, sửa `.env` thành `POSTGRES_PORT=5433` và đổi `DATABASE_URL` sang cổng 5433 trước khi chạy.

## 3. Tạo fixture và chạy API

Mở PowerShell thứ nhất tại thư mục gốc:

```powershell
.\.venv\Scripts\python.exe -m recommender.pipeline.demo_fixture --output data/gold --run-id fixture_demo
.\.venv\Scripts\python.exe scripts/run_demo.py --snapshot-dir data/gold/fixture_demo
```

Giữ cửa sổ này mở. API chạy tại http://127.0.0.1:8000. Kiểm tra nhanh:

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health
```

Kết quả cần có `status = ok`.

## 4. Chạy giao diện React

Mở PowerShell thứ hai:

```powershell
cd frontend
npm ci
npm run dev
```

Mở http://127.0.0.1:5173. Vite tự chuyển các request `/api` tới API ở cổng 8000.

Thử theo thứ tự: mở một sản phẩm để ghi `view`, thêm vào giỏ để ghi `add_to_cart`, sang giỏ và bấm **Đặt hàng** để ghi `purchase`. Các thẻ gợi ý hiển thị tối đa 10 sản phẩm và dòng thuật toán lấy từ API.

## 5. Chạy giao diện Streamlit cũ (nếu cần đối chiếu)

```powershell
.\.venv\Scripts\python.exe -m streamlit run src/recommender/ui/app.py --server.address=127.0.0.1 --server.port=8501 --browser.gatherUsageStats=false
```

Mở http://127.0.0.1:8501. Chỉ chạy một giao diện trên mỗi cổng; React là giao diện chính.

## 6. Dừng môi trường

Nhấn `Ctrl+C` ở các cửa sổ API/React/Streamlit, sau đó:

```powershell
docker compose down
```

Không dùng `docker compose down -v` nếu muốn giữ database, MinIO và Kafka đã lưu trên máy.

## 7. Dùng snapshot Gold thật

Snapshot Gold lớn không được commit vào Git. Khi nhận thư mục snapshot từ Thành hoặc MinIO, đặt thư mục đó vào `data/gold/<run_id>` rồi chạy:

```powershell
.\.venv\Scripts\python.exe -m recommender.api.migrate
.\.venv\Scripts\python.exe -m recommender.pipeline.importer --snapshot-dir data/gold/<run_id>
```

Sau đó khởi động API bằng `scripts/run_demo.py` với đúng thư mục `<run_id>`. Không commit `.env`, `data/`, `frontend/node_modules/`, `frontend/dist/` hoặc model lớn lên GitHub.

## Xử lý lỗi nhanh

- `Connection refused` ở cổng 8000: kiểm tra cửa sổ API còn chạy và gọi lại `/health`.
- `npm` không nhận diện: cài Node.js rồi mở PowerShell mới.
- Docker chưa sẵn sàng: mở Docker Desktop, đợi `docker compose ps` báo container running rồi chạy lại bước fixture.
- Không thấy sản phẩm: kiểm tra API đang chạy với `fixture_demo`; fixture chỉ có 5 sản phẩm để kiểm tra luồng.
