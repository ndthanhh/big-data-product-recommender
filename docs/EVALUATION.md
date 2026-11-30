# Đo và xem chất lượng gợi ý

Benchmark chạy offline theo thứ tự thời gian: train để học, validation để chọn cấu hình, test để chấm một lần. Kết quả không kích hoạt snapshot phục vụ.

Chạy benchmark nhanh trên Silver mới nhất bằng PowerShell:

```powershell
$dataset = (Get-ChildItem data/silver/ds-*.manifest.json | Sort-Object LastWriteTime -Descending | Select-Object -First 1).BaseName -replace '\.manifest$',''
docker run --rm --memory 5g `
  --mount "type=bind,source=$((Get-Location).Path),target=/workspace" `
  -w /workspace `
  --env DATA_LAKE_DIR=/workspace/data `
  --env DATA_LAKE_STORAGE=local `
  big-data-tests:py311-spark357 `
  python3 -m recommender.evaluation.benchmark --dataset-version $dataset --quick --master local[2] --driver-memory 2g
```

Lệnh ghi các file vào `data/gold/<eval_run_id>/evaluation/`, gồm `quality.csv`, `complements.csv`, `batch_timings.csv` và `summary.json`. Khi API dùng MinIO, đồng bộ thư mục evaluation lên bucket Gold trước khi mở trang.

Mở website và bấm **Đánh giá mô hình**. Bảng test hiển thị Recall@10, NDCG@10, Coverage, ILD, fallback; phần FP-Growth hiển thị Hit@10, số giỏ test, tỷ lệ giỏ có dự đoán và số luật. `Chưa đủ mẫu` giữ nguyên giá trị null từ benchmark.

Ý nghĩa chính:

- Recall@10: tỷ lệ nhãn hành vi tương lai được tìm thấy trong 10 gợi ý.
- NDCG@10: thưởng thêm cho nhãn đúng ở vị trí cao.
- Coverage: tỷ lệ catalog xuất hiện trong các danh sách gợi ý.
- ILD: mức đa dạng nội dung trong một danh sách.
- FP Hit@10: tỷ lệ giỏ test mà món bị giữ lại xuất hiện trong 10 gợi ý mua kèm.

Khi báo cáo, ghi kèm dataset version, run đánh giá, cửa sổ thời gian, số user/nhãn/giỏ và cấu hình; không gọi điểm synthetic là độ chính xác người thật.
