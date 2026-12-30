# Bài thực hành 04 – Distributed Leader Election

## 1. Thông tin sinh viên

- Trường: Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh
- Khoa: Công nghệ Thông tin 2
- Học phần: INT1405 – Hệ thống Phân tán
- Họ và tên: Nguyễn Đăng Khoa
- Mã sinh viên: N23DCCN030
- Lớp: D23CQCNPM01-N
- Email: n23dccn030@student.ptithcm.edu.vn

## 2. Nội dung bài tập

Bầu tiến trình có ID lớn nhất trong vòng P1 đến P5. Khi leader dừng đột ngột, các tiến trình còn lại phải tự phát hiện và thống nhất leader mới.

## 3. Cách thực hiện

Mỗi tiến trình dùng một luồng và socket TCP riêng. Thông điệp ELECTION đi theo vòng, lần lượt thu thập ID. Khi nhận lại thông điệp, nơi khởi xướng chọn ID lớn nhất rồi chuyển COORDINATOR đi một vòng. Nếu không kết nối được tới node kế tiếp, tiến trình thử node sau nó. Mỗi lượt bầu có mã riêng để phân biệt các lượt diễn ra đồng thời.

[Báo cáo kiến trúc hai trang](output/bao_cao_kien_truc_ring.pdf) · [Kết quả 20 lần chạy mẫu](output/stress.json)

## 4. Hướng dẫn cài đặt và chạy chương trình

Dùng Python 3.12 và thư viện chuẩn. Chạy trong PowerShell tại thư mục gốc của bài.

```powershell
py -3.12 -m leader_election
```

Chương trình tự chọn năm cổng localhost liên tiếp. Nếu muốn cố định dải cổng, thêm `--base-port` và số cổng đầu tiên còn trống.

## 5. Kết quả thực hiện

P5 được bầu đầu tiên rồi dừng và đóng socket. Sau khoảng hai giây thiếu heartbeat, P1–P4 bắt đầu bầu lại. Ảnh thứ hai lọc riêng lượt P1:2 và dòng kết quả cuối. P4 trở thành leader của cả bốn tiến trình còn hoạt động.

![P5 dừng và bốn node phát hiện timeout](screenshots/timeout.png)

![ELECTION và COORDINATOR của lượt P1:2](screenshots/ring.png)

## 6. Kiểm thử

```powershell
py -3.12 -m unittest discover -s tests -v
```

24/24 kiểm thử đạt. Chạy lặp 20 lần, cả 20 lần P1–P4 cùng chọn P4.
