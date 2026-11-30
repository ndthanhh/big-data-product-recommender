# Màn hình đánh giá thuật toán

> **For agentic workers:** Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Chạy benchmark offline trên Silver và xem số liệu test thật trong website.

**Architecture:** Benchmark công bố summary JSON sau các hiện vật CSV; API chỉ đọc báo cáo đã công bố từ Gold mirror. Màn hình riêng hiển thị run đánh giá, dataset, cấu hình, cửa sổ thời gian, số mẫu, metric test và các giới hạn. Không kích hoạt mô hình benchmark làm snapshot phục vụ.

**Tech Stack:** Spark, Python, FastAPI, React, TypeScript.

## Quyết định

- Giữ CSV chi tiết và thêm summary JSON cho API; không train trong HTTP request.
- Cho phép chọn cửa sổ mới bằng CLI; tự chia thời gian 70/15/15 khi yêu cầu.
- FP dùng cùng tối đa 20.000 giỏ gần nhất như publisher; quick benchmark thử cấu hình FP mặc định mới.
- Không gọi metric trên dữ liệu synthetic là độ chính xác người thật; TF-IDF trong benchmark là hồ sơ nội dung, không phải nhãn chất lượng sản phẩm thay thế. Session chưa có benchmark thì ghi chưa đo.
- Chỉ số rỗng hiển thị chưa đủ mẫu, không đổi null thành 0. Hiển thị rõ run benchmark khác run đang phục vụ.

## Công việc

- [ ] Test báo cáo rỗng, báo cáo hoàn chỉnh và JSON dở/lỗi; tạo summary và API đọc danh sách báo cáo.
- [ ] Thêm CLI cửa sổ tự động, căn chỉnh FP; kiểm tra chia thời gian và xuất summary.
- [ ] Thêm màn hình đánh giá: chọn lần đo, bảng metric, FP holdout, mô tả và trạng thái chưa đo.
- [ ] Chạy test frontend/backend, build; chạy benchmark Silver thật và xác minh màn hình.
- [ ] Viết hướng dẫn lệnh đo, cập nhật trạng thái, commit và push.
