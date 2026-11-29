# Các thay đổi của dự án sau bản báo cáo

Tài liệu này ghi lại những điểm cần đối chiếu khi dùng bản code hiện tại so với phiên bản đã được dùng làm nền cho báo cáo. Báo cáo mô tả kiến trúc và nguyên lý chính; file này tập trung vào các thay đổi triển khai phát sinh sau đó.

## 1. Thay đổi hành vi và dữ liệu

| Nội dung | Trong bản báo cáo nền | Code hiện tại |
|---|---|---|
| Mở sản phẩm | Có thể được gọi là `click` trong mô tả cũ | Ghi `view`, trọng số 1 |
| Thêm giỏ | Tín hiệu thêm giỏ | Ghi `add_to_cart`, trọng số 3 |
| Đặt hàng | Chưa có luồng hoàn tất đơn đầy đủ | Ghi `purchase`, trọng số 5 sau khi đặt đơn demo |
| `click` lịch sử | Có trong dữ liệu cũ | Giữ nguyên để đọc tương thích, không đổi nhãn bản ghi cũ |
| Bộ sinh liên tục | Bộ sinh batch là chính | Worker sinh khoảng 15 event/giây, thêm user mới mỗi 10 phút |
| Retrain | Chạy thủ công hoặc theo pipeline | Worker thử retrain theo chu kỳ 6 giờ và chỉ chuyển snapshot sau khi import thành công |

Việc đổi quy ước event không tự sửa dữ liệu lịch sử. Lần train chuyển đổi chỉ lấy dữ liệu sau mốc cutover; dữ liệu cũ vẫn giữ giá trị lịch sử của nó.

## 2. Thay đổi giao diện và luồng mua sắm

- React + TypeScript + Vite hiện là giao diện chính tại cổng 5173.
- Streamlit vẫn được giữ ở cổng 8501 để đối chiếu.
- Có trang chi tiết sản phẩm, thêm giỏ hàng và giỏ hàng cuộn riêng khi có nhiều món.
- Có nút **Đặt hàng** cho đơn demo. Đơn hoàn tất ngay, chưa có thanh toán, vận chuyển hoặc hóa đơn.
- API mới `POST /api/v1/orders` tạo order, order_items và các event `purchase` trong một transaction.
- Mỗi nhóm gợi ý yêu cầu tối đa 10 sản phẩm.
- Mỗi thẻ gợi ý hiện phương pháp tạo kết quả từ API: ALS, ALS + MMR, TF-IDF, FP-Growth, kết hợp theo phiên hoặc phổ biến.
- Trang Khám phá phiên mới xáo trộn sản phẩm; sau khi có tương tác, lần quay lại tiếp theo ghép 10 gợi ý theo phiên với 10 sản phẩm khám phá không trùng.

## 3. Thay đổi kỹ thuật và vận hành

- Thêm migration `002_demo_orders.sql` cho orders và order_items.
- Thêm producer campaign, quản lý user mới và trạng thái retrain.
- Thêm cơ chế retry event, giữ UUID, user, session và cart khi mạng lỗi.
- Thêm metadata `method` vào kết quả resolve recommendation để giao diện hiển thị nguồn thuật toán.
- Thêm hướng dẫn teammate chạy bản demo tại [TEAMMATE_RUN.md](TEAMMATE_RUN.md).
- Code bàn giao được đẩy trên nhánh GitHub `codex/teammate-run`; `main` chưa được thay đổi.

## 4. Những phần báo cáo cần cập nhật nếu nộp bản cuối

1. Phần mô tả giao diện: ghi React là giao diện chính, Streamlit là giao diện đối chiếu.
2. Phần schema/event: dùng bảng `view = 1`, `add_to_cart = 3`, `purchase = 5`.
3. Phần luồng nghiệp vụ: thêm checkout demo và transaction tạo purchase.
4. Phần vận hành: thêm worker 15 event/giây, user mới mỗi 10 phút và retrain 6 giờ.
5. Phần kết quả: chỉ dùng metric sau lần retrain Gold mới; benchmark fixture cũ không đại diện cho model mới.
6. Phần giới hạn: nêu rõ purchase là tín hiệu từ đơn demo, chưa phải giao dịch thương mại thật.

## 5. Những nội dung không thay đổi

- Kiến trúc Bronze → Silver → Gold vẫn giữ nguyên.
- PostgreSQL vẫn phục vụ snapshot và event demo; MinIO vẫn lưu Data Lake.
- Ba ngữ cảnh gợi ý vẫn là cá nhân hóa, sản phẩm thay thế và sản phẩm mua kèm.
- ALS/MMR, TF-IDF, FP-Growth và gợi ý theo phiên vẫn là các thành phần chính.
- Dữ liệu lớn, model và `.env` không được commit lên GitHub.

## Tài liệu liên quan

- [Hướng dẫn teammate chạy dự án](TEAMMATE_RUN.md)
- [Giao diện React và FastAPI](REACT_FRONTEND.md)
- [Sinh hành vi liên tục và retrain](CONTINUOUS_CAMPAIGN.md)
- [Báo cáo dự án dạng Markdown](BAO_CAO_DU_LIEU_LON.md)
