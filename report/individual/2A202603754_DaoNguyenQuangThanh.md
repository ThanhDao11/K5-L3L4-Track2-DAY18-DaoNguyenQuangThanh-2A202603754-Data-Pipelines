# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Đào Nguyễn Quang Thành
- MSSV: 2A202603754
- Lớp: L3-T2
- Repo bài nộp: [Repo hiện tại](https://github.com/ThanhDao11/K5-L3L4-Track2-DAY18-DaoNguyenQuangThanh-2A202603754-Data-Pipelines)
- Commit được nộp:
- Python, hệ điều hành và phiên bản dependency thực tế:
Python 3.15.2, 64bit, Windows 10, pytest 8.4.2, colorama 0.4.6, iniconfig 2.3.1, packaging 26.4, pluggy 1.7.0, Pygments 2.21.0, pip 26.2.2

## 2. Tóm tắt cách làm

Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay và các checkpoint đã hoàn thành của Lab 18. Nêu giới hạn mô phỏng SQLite/Kafka/WAL cục bộ.

## 3. Kết quả và bằng chứng

Dẫn đến code `../../lab/src/template.py` và log đã tạo trong `../../lab/results`. Không thay hướng dẫn bằng số mẫu của đề nếu chưa chạy ra kết quả đó.

### M1 — Delete Visibility

Hành vi: Cập nhật trạng thái của một vận đơn, xóa cứng một vận đơn khác rồi so sánh batch snapshot với lịch sử CDC. Sau đó, kiểm tra kiểu của payload trước khi đọc trường để xử lý tombstone an toàn.

Batch trả về 9 vận đơn. Vận đơn đã xóa `LX-DEL-001` không xuất hiện và batch chỉ thấy trạng thái cuối `COD_COLLECTED` của `LX-HOP-001`. CDC ghi nhận 1 delete event (`op='d'`), 1 tombstone (`value=None`) và đủ chuỗi trạng thái `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. [Mã nguồn](../../lab/src/template.py#L35)

- Lệnh kiểm tra đã chạy: `./.venv/Scripts/python.exe lab/tools/test_lab.py -p no:cacheprovider lab/tests/autograder -q`
- Bằng chứng: [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt)
- Commit tương ứng: 

### M2 — Transactional Outbox

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Ghi thành công có cả hai bảng; khi lỗi cả hai bảng rỗng; routing đúng topic, key và headers.

### M3 — Crash-and-Replay Proof

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Merge sau replay khớp golden: 5 dòng, 2.650.000 đồng và cùng SHA-256. Append từ 12 lên 16 dòng khi replay 4 thông điệp.

### M4 — Replication Slot Hygiene

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Lag vượt 32.768 byte; heartbeat đưa lag về 0; drop slot và reclaim đưa retained WAL về 0.

### M5 — Schema Evolution BACKWARD

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: v1 và v2 được chấp nhận; v3 và v4 bị từ chối với lý do và tên trường cụ thể.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Nếu đọc phần tham khảo, giải thích publication, replication slot, Outbox Event Router và dbt đối chiếu với engine của Lab 18. Không cần nộp log pytest stretch; nếu bỏ qua, ghi rõ.

## 4. Quyết định kỹ thuật

Chọn một quyết định ảnh hưởng kết quả, giải thích đầu vào/đầu ra và đánh đổi. Phân biệt khái niệm production với phần engine mô phỏng.

## 5. Khó khăn và cách xử lý

Ghi lỗi thực tế, cách tái hiện, sửa đổi và kiểm tra lại.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu từng CP với docs/RUBRIC.md, nêu phần chưa đạt. Ghi công cụ AI, mục đích sử dụng và việc bạn đã tự kiểm chứng.

## 7. Tài liệu tham khảo

Liệt kê nguồn và phần tham khảo, hoặc ghi không dùng nguồn ngoài.
