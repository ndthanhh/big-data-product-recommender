# Catalog Recommendation Contexts Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Đưa popularity và các thuật toán gợi ý vào đúng ngữ cảnh Tất cả, giỏ hàng, chi tiết.

**Architecture:** FastAPI cung cấp danh sách popularity từ active run. Frontend chờ catalog đầy đủ, lấy các dòng ứng viên gợi ý, tra thông tin sản phẩm từ catalog đã có, chọn luân phiên tối đa 10 sản phẩm theo method, rồi dùng catalogPage bổ sung 10 sản phẩm khám phá. Store giữ mốc tương tác và đơn gần nhất; giỏ chỉ gọi complements.

**Tech Stack:** FastAPI, PostgreSQL, React, TypeScript, Vitest, pytest.

**Spec:** [Ngữ cảnh gợi ý](../specs/2026-12-01-catalog-recommendation-contexts.md)

## Global Constraints

- Giữ các thay đổi có sẵn trong `frontend/src/App.tsx` và `frontend/src/components.tsx`.
- Không so trực tiếp điểm khác thuật toán.
- Không gắn nhãn FP-Growth cho sản phẩm từ thuật toán khác.

## Review Focus

- Đổi user khi đang lọc hoặc ở trang sau phải về Tất cả trang 1.
- Không có event phiên thì vẫn có popularity; FP-Growth rỗng không làm hỏng catalog.
- Nhiều API trả cùng sản phẩm phải chỉ hiện một lần.
- Mua xong giỏ rỗng nhưng tab Tất cả vẫn nhận biết đơn vừa mua.
- Snapshot đổi giữa các request không được trộn kết quả của hai run.

## Task 1: Popularity API

- [x] Viết test API trả top popularity và limit hợp lệ; chạy để thấy fail.
- [x] Thêm route đọc popularity từ active run; chạy integration test.

## Task 2: Trộn gợi ý catalog

- [x] Viết test chọn luân phiên, không trùng, giữ nhãn method; chạy để thấy fail.
- [x] Thêm hàm gom nguồn và API client popularity; chạy unit tests.
- [x] Viết test giao diện trạng thái ban đầu, sau tương tác, đổi user; chạy để thấy fail.
- [x] Nối App với các nguồn và tab Tất cả; chạy frontend tests.

## Task 3: Giỏ hàng và nghiệm thu

- [x] Viết test giỏ chỉ hiện FP-Growth và sau mua tab Tất cả làm mới; chạy để thấy fail.
- [x] Bỏ khối cá nhân hóa trong giỏ, giữ complements, cập nhật tài liệu.
- [x] Chạy pytest liên quan, Vitest, build, kiểm tra HTTP/UI; commit và push riêng thay đổi của task.
