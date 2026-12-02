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

**Cách làm (CP1)**

Cập nhật trạng thái của một vận đơn, xóa cứng một vận đơn khác rồi đối chiếu batch snapshot với lịch sử CDC. Sau đó, kiểm tra kiểu của payload trước khi đọc trường để xử lý tombstone có `value=None`.

**Kết quả quan sát**

| Luồng | Kết quả |
| --- | --- |
| Batch | Trả về 9 vận đơn. Thiếu vận đơn đã xóa `LX-DEL-001` và trạng thái trung gian `DELIVERY_FAILED`. Vận đơn `LX-HOP-001` có trạng thái cuối `COD_COLLECTED`. |
| CDC | Ghi nhận 1 delete event (`op='d'`), 1 tombstone (`value=None`) và chuỗi `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. |

**Kiểm tra và bằng chứng**

- Cả **2 test M1 đều đạt**. Số liệu trong bảng được quan sát khi chạy trực tiếp hàm `run_delete_visibility_drill`.
- [Mã nguồn M1](../../lab/src/template.py#L35) · [Log autograder core](../../lab/results/pytest-core.txt)

```powershell
./.venv/Scripts/python.exe lab/tools/test_lab.py -p no:cacheprovider lab/tests/autograder -q
```

### M2 — Transactional Outbox

**Cách làm (CP2)**

Ghi vận đơn và sự kiện outbox trong cùng một transaction SQLite. Router dùng `aggregateid` làm key để các sự kiện của cùng một vận đơn vào cùng partition.

**Kết quả quan sát**

| Tình huống | Kết quả |
| --- | --- |
| Commit thành công | `cod_shipments` và `outbox_events` mỗi bảng có 1 bản ghi. |
| Tiêm lỗi sau khi ghi vận đơn | Transaction rollback trước khi ghi outbox. Cả hai bảng đều rỗng. |
| Routing | Topic `logix.outbox.event.Shipment`, key `LX-KEY-99`. Ba sự kiện vào cùng partition theo thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`. |
| Headers | Kiểm tra trực tiếp xác nhận `event_id=evt-1` và `event_type=ShipmentCreated`. |

**Kiểm tra và bằng chứng**

- Cả **3 test M2 đều đạt**.
- [Mã nguồn M2](../../lab/src/template.py#L102) · [Log pytest M2](../../lab/results/pytest-m2.txt) · [Kết quả kiểm tra headers](../../lab/results/m2-routing.txt)

```powershell
./.venv/Scripts/python.exe lab/tools/test_lab.py -p no:cacheprovider lab/tests/autograder -k m2 -q
```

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
