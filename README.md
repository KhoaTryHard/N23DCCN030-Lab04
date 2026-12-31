# Bài thực hành 04 – Distributed Leader Election Simulator

## 1. Thông tin sinh viên

- Trường: Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh
- Khoa: Công nghệ Thông tin 2
- Học phần: INT1405 – Hệ thống Phân tán
- Họ và tên: Nguyễn Đăng Khoa
- Mã sinh viên: N23DCCN030
- Lớp: D23CQCNPM01-N
- Email: n23dccn030@student.ptithcm.edu.vn

## 2. Mô tả bài tập

### Bài tập thuộc chương

**Lecture 04 – Processes, Threads, Mutual Exclusion and Election Algorithms**

Giáo trình: Tanenbaum & van Steen (2nd Edition), Chapter 3 (3.1–3.5) & Chapter 6 (6.3, 6.5).

Nguồn đề: slide 32–33 của bài giảng và dòng Lecture 04 trong bảng Group 2 - Midterm Exam Labs.

### Đề bài như đã giao

| Mục | Nội dung trong bảng bài tập |
|---|---|
| Lab Assignment Title | Distributed Leader Election Simulator |
| Language / Stack | Python, Java, or Go (Multi-threaded Sockets) |
| Architecture & Core Technical Task | 5 socket processes (P1..P5) implementing Bully or Ring election with coordinator crash injection (P5 terminated). |
| Key Deliverables | Executable simulator code, console election trace log, 2-page architectural design report. |
| Grading Rubric | • Election Protocol Logic (40%): Correct Bully Algorithm or Ring Election message state machine.<br>• Automated Failure Detection (30%): Timeout detection upon coordinator P5 crash and automatic re-election of P4.<br>• Execution Trace Output (20%): Clear console trace showing ELECTION, OK, and COORDINATOR messages.<br>• Design Report (10%): 2-page architectural design report covering message complexity and edge cases. |

Nội dung trên slide:

> **Slide 32 – Practical Programming Lab: Distributed Leader Election**
>
> **Simulator Specifications**
> - Multi-Threaded Architecture: Spawn 5 process instances (P1 … P5) communicating over sockets.
> - Protocol Implementation: Implement Bully Algorithm OR Ring Election Protocol.
> - Fault Injection: Simulate coordinator crash by terminating active leader thread (P5).
> - Verification: Confirm remaining nodes detect timeout and elect new leader P4.
>
> **Lab Deliverables**
> - Executable Source Code (Python, Java, or Go).
> - Console Trace Output Log showing election message sequences.
> - 2-Page Architectural Design Report.

> **Slide 33 – Lab Expected Execution Trace & Evaluation Rubric**
>
> **Sample Console Trace Log**
> ```text
> [SYSTEM] Active Leader P5 terminated.
> [P2] Timeout detected! Initiating Election...
> [P2] Send ELECTION -> P3, P4, P5
> [P3] Recv ELECTION -> Reply OK
> [P4] Recv ELECTION -> Reply OK
> [P4] Send ELECTION -> P5
> [P4] Timeout waiting for P5 -> NEW LEADER!
> [P4] Broadcast COORDINATOR victory to P1, P2, P3
> ```
>
> **Grading Rubric**
> - Election Protocol Logic: 40%
> - Automated Failure Detection: 30%
> - Execution Trace Output: 20%
> - Design Report: 10%

### Yêu cầu bằng tiếng Việt

Viết chương trình mô phỏng bầu leader giữa năm tiến trình P1 đến P5 giao tiếp qua socket.

1. Cài đặt thuật toán Bully hoặc Ring.
2. Tạo lỗi bằng cách dừng luồng của leader đang hoạt động (P5).
3. Các tiến trình còn lại tự phát hiện hết thời gian chờ và bầu P4 làm leader mới.
4. In trace có đủ thông điệp ELECTION, OK và COORDINATOR.

Sản phẩm cần nộp gồm mã nguồn chạy được, nhật ký trace bầu cử và báo cáo thiết kế hai trang, có phân tích độ phức tạp thông điệp và các trường hợp biên. Bài làm cài đặt cả hai thuật toán, mặc định chạy Bully vì trace mẫu trên slide 33 là của Bully.

### Đối chiếu yêu cầu

| Yêu cầu | Vị trí trong repo |
|---|---|
| Năm tiến trình đa luồng, giao tiếp qua socket | [node.py](leader_election/node.py), [transport.py](leader_election/transport.py) |
| Bully: ELECTION, OK, COORDINATOR | [bully.py](leader_election/bully.py), [protocol.py](leader_election/protocol.py) |
| Ring: ELECTION, COORDINATOR | [node.py](leader_election/node.py), [ảnh Ring](screenshots/ring.png) |
| Dừng P5, tự phát hiện timeout | [runner.py](leader_election/runner.py), [ảnh phát hiện lỗi](screenshots/failure.png) |
| Bầu P4 làm leader mới | [ảnh P4 thắng](screenshots/victory.png), [stress.json](output/stress.json) |
| Trace có ELECTION, OK, COORDINATOR | [trace.log](output/trace.log) |
| Báo cáo thiết kế hai trang | [BaoCao_Lab04_N23DCCN030.pdf](report/BaoCao_Lab04_N23DCCN030.pdf) |

## 3. Cách thực hiện

Mỗi tiến trình P1 đến P5 là một luồng có socket TCP riêng. Leader gửi heartbeat mỗi 0,5 giây. Node không nhận được heartbeat trong 2 giây thì tự bắt đầu bầu.

**Bully (mặc định)**

1. Node gửi `ELECTION` tới mọi node có ID lớn hơn.
2. Node nhận `ELECTION` từ ID nhỏ hơn thì trả `OK` và tự mở vòng bầu của mình.
3. Node nhận được `OK` thì dừng lại và chờ `COORDINATOR`.
4. Sau 1 giây không có `OK` nào, node tự nhận là leader và gửi `COORDINATOR` tới các node có ID nhỏ hơn.
5. Có `OK` nhưng quá 5 giây không thấy `COORDINATOR` thì node bầu lại.

**Ring**

`ELECTION` đi theo vòng và gom ID của từng node. Khi thông điệp về tới nơi khởi xướng, node này chọn ID lớn nhất rồi gửi `COORDINATOR` đi thêm một vòng. Node không kết nối được thì bị bỏ qua.

[Báo cáo thiết kế hai trang](report/BaoCao_Lab04_N23DCCN030.pdf)

## 4. Hướng dẫn cài đặt và chạy chương trình

Dùng Python 3.12, không cần cài thêm thư viện. Mở PowerShell tại thư mục gốc của bài.

```powershell
py -3.12 -m leader_election
py -3.12 -m leader_election --algorithm ring
```

Lệnh đầu chạy Bully, lệnh sau chạy Ring. Chương trình tự chọn năm cổng localhost còn trống. Thêm `--base-port` và một số cổng nếu muốn cố định. Trace đầy đủ, gồm cả heartbeat, nằm trong thư mục `logs/`.

Để chạy lặp mỗi thuật toán 20 lần và ghi lại kết quả vào `output/stress.json`:

```powershell
py -3.12 tools/stress_demo.py --runs 20 --jobs 4
```

## 5. Kết quả thực hiện

P5 là leader ban đầu rồi bị dừng, không báo cho node nào. P1 hết thời gian chờ và gửi `ELECTION`. P2, P3, P4 trả `OK` rồi tự mở vòng bầu.

![P5 dừng, P1 phát hiện timeout, các node trả OK](screenshots/failure.png)

P4 không nhận được `OK` từ P5 nên trở thành leader và gửi `COORDINATOR` tới P1, P2, P3.

![P4 hết thời gian chờ P5 và thông báo COORDINATOR](screenshots/victory.png)

Với Ring, ảnh dưới lọc riêng vòng do P1 khởi xướng. P4 bỏ qua P5 và danh sách thu được là 1, 2, 3, 4.

![Vòng P1:2 của Ring sau khi P5 dừng](screenshots/ring.png)

Kết quả 20 lần chạy mỗi thuật toán, tính từ lúc P5 dừng:

| | Bully | Ring |
|---|---|---|
| Số lần P1–P4 cùng chọn P4 | 20/20 | 20/20 |
| Thời gian hội tụ trung bình | 2,679 giây | 2,844 giây |
| Thông điệp bầu cử nhận được mỗi lần | 15 | 32 |

Ring tốn nhiều thông điệp hơn vì cả bốn node cùng phát hiện lỗi và mở bốn vòng, mỗi vòng 8 thông điệp. Nếu chỉ một node khởi xướng, Ring chỉ cần 8 thông điệp.

[Trace Bully](output/trace.log) · [Trace Ring](output/trace-ring.log) · [Số liệu từng lần chạy](output/stress.json)

## 6. Kiểm thử

```powershell
py -3.12 -m unittest discover -s tests -v
```

36/36 kiểm thử đạt. Phần Bully có thêm các ca mất `COORDINATOR`, P4 dừng ngay trước khi thông báo, P5 quay lại giành quyền leader và thông điệp gửi sai chiều.
