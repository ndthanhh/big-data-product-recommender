# Ngữ cảnh gợi ý cho danh mục và giỏ hàng

## Mục tiêu

- Khi bắt đầu hoặc đổi user, tab Tất cả hiện tối đa 20 sản phẩm: 10 popularity và 10 khám phá ngẫu nhiên, không trùng.
- Sau hành vi xem, thêm giỏ hoặc mua, tab Tất cả hiện tối đa 10 gợi ý từ các nguồn áp dụng được (batch cá nhân hóa, session, TF-IDF thay thế, FP-Growth mua kèm, popularity) và 10 sản phẩm khám phá; ưu tiên có đại diện của từng thuật toán khi có ứng viên hợp lệ.
- Tab giỏ chỉ có gợi ý mua kèm FP-Growth khi còn sản phẩm trong giỏ. Trang chi tiết tiếp tục dùng TF-IDF thay thế.
- Đổi user đưa về tab Tất cả, xóa bộ lọc và trang phân trang. Sản phẩm gợi ý hiển thị đúng tên thuật toán tạo ra nó.

## Quy tắc

- Chỉ tab Tất cả không có bộ lọc/tìm kiếm mới trộn gợi ý. Tab danh mục cụ thể vẫn hiện sản phẩm theo danh mục.
- Một sản phẩm chỉ xuất hiện một lần trên trang. Ưu tiên sản phẩm từ nguồn có tín hiệu cụ thể hơn khi trùng giữa các nguồn.
- Không dùng FP-Growth khi không có giỏ hoặc đơn hàng vừa hoàn tất. Không gắn nhãn FP-Growth cho fallback popularity.
- Điểm batch/session/TF-IDF/FP-Growth khác thang đo; trộn theo lượt giữa các nguồn thay vì cộng điểm trực tiếp.
