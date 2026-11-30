# Sinh hành vi liên tục và retrain định kỳ

Chạy trên máy Windows của dự án, với Docker Desktop, Kafka, MinIO và PostgreSQL đang hoạt động:

```powershell
docker compose up -d
powershell -ExecutionPolicy Bypass -File scripts/start_continuous_stream.ps1
```

Worker chạy nền với **15 hành vi/giây**, dùng 1.000 hồ sơ ban đầu trong `data/bronze/users/users.jsonl`, rồi thêm **một user mỗi 10 phút theo đồng hồ khi worker hoạt động**. Sau một quãng dừng dài, lượt khởi động lại có thể tạo một user ngay; worker không sinh bù tất cả user của khoảng thời gian đã tắt. User mới được ghi thành batch Bronze có manifest tại `data/bronze/users/streaming/` và đồng bộ lên MinIO. User mới tham gia tập chọn của các phiên tiếp theo. Event đi Kafka → micro-batch Bronze cục bộ và MinIO. Mặc định 500 event hoặc 30 giây một batch. Worker tiếp tục cho tới khi dừng; chưa đặt giới hạn tổng số event.

Sau **6 giờ từ lúc bật lần đầu**, worker chạy ETL → Gold snapshot trong Docker Spark → kiểm tra và import vào PostgreSQL. Khi import thành công, serving chuyển sang run mới. Lịch dựa trên lần thử gần nhất và được giữ trong `data/runtime/retrain_state.json`, nên khởi động lại không train chồng. Lần train thất bại được ghi vào `retrain.log`; lượt sau thử lại sau 6 giờ, run đang phục vụ vẫn hoạt động. Pipeline retrain dùng tham số mô hình mặc định (`--skip-evaluation`), không tự benchmark hay bảo đảm chất lượng gợi ý tăng.

Bộ sinh hiện tạo `view → add_to_cart → purchase` theo độ sâu quan tâm; tỷ lệ sự kiện lần lượt giảm dần. Mỗi phiên ưu tiên một cặp sản phẩm cố định trong cùng nhóm để dữ liệu có đồng xuất hiện lặp lại cho FP-Growth. Cặp này là giả lập hành vi mua cùng, không khẳng định hai sản phẩm tương thích kỹ thuật. FP-Growth học tối đa 20.000 giỏ gần nhất của cửa sổ train, với `minSupport=0.0002` và `minConfidence=0.2` mặc định. Giỏ không khớp luật nào vẫn trả danh sách rỗng. Khi worker phiên bản hành vi 2 chạy lần đầu, `retrain_state.json` ghi `training_start` tại mốc chuyển đổi và tính lại lịch 6 giờ. Gold mới chỉ học sự kiện sau mốc này; snapshot đang phục vụ tiếp tục hoạt động cho đến khi retrain và import thành công. `click` cũ được giữ nguyên trong Bronze, không đổi nhãn lịch sử.

```powershell
Get-Content stream_error.log -Tail 30
Get-Content retrain.log -Tail 30
Get-Content data/runtime/retrain_state.json
powershell -ExecutionPolicy Bypass -File scripts/stop_continuous_stream.ps1
```

Máy, Docker Desktop và ổ đĩa cần tiếp tục hoạt động; máy ngủ sẽ dừng việc sinh. Sau khi bật lại máy, chạy lại script start. Hồ sơ user và mốc retrain được khôi phục từ ổ đĩa. Với 15 event/giây, khoảng 1 triệu event mới cần tối thiểu 18 giờ 31 phút, chưa tính thời gian lỗi hay lúc máy ngủ. Các batch đã ghi trên máy được ETL đọc; nếu MinIO ngắt kết nối, batch cục bộ vẫn tồn tại nhưng cần đồng bộ lại để bạn cùng nhóm tải được.

Script start cho phép đổi `-Rate`, `-UserIntervalMinutes`, `-RetrainIntervalHours`, `-BatchSize`, `-FlushInterval`. Lần retrain dùng image Docker `big-data-tests:py311-spark357` đã dựng trên máy này, yêu cầu khoảng 5 GB RAM cho container. Không chạy nhiều bản worker song song; script start sẽ dừng bản đang chạy trước.
