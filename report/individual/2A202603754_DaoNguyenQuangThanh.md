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

**Cách làm (CP3)**

Ghi vào sink trước khi commit offset. Trong hai lượt có sự cố, mình mô phỏng consumer dừng sau khi ghi 4 thông điệp nhưng trước khi commit offset. Khi khởi động lại, consumer nhận lại 4 thông điệp này.

**Kết quả quan sát**

| Lượt đối chứng | Số dòng | Tổng COD (đồng) | SHA-256 |
| --- | ---: | ---: | --- |
| Merge không crash (golden) | 5 | 2.650.000 | `f5f29671…98fa56` |
| Merge sau crash và replay | 5 | 2.650.000 | `f5f29671…98fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95…9b17a9` |
| Append sau crash và replay | 16 | 10.900.000 | `dee53df5…e94b65b` |

Merge sau replay khớp golden về số dòng, tổng COD và toàn bộ SHA-256. Append đã có thêm 7 dòng và 5.200.000 đồng so với golden ngay trong lượt không crash. Riêng replay làm append tăng thêm 4 dòng và 3.050.000 đồng so với lượt append không crash. Các giá trị SHA-256 đầy đủ nằm trong log đối chứng.

**Kiểm tra và bằng chứng**

- 5 test được chọn đều đạt, gồm 2 test autograder M3 và 3 test tình huống biên.
- [Mã nguồn M3](../../lab/src/template.py#L158) · [Log pytest M3](../../lab/results/pytest-m3.txt) · [Log bốn lượt đối chứng](../../lab/results/m3-proof.txt)

```powershell
./.venv/Scripts/python.exe lab/tools/test_lab.py -p no:cacheprovider lab/tests/autograder lab/tests/test_edge_cases.py -k 'm3 or crash or replay' -q
```

### M4 — Replication Slot Hygiene

**Cách làm (CP4)**

Tạm dừng connector của replication slot `logix_cod_slot` rồi tạo 12 lượt ghi mô phỏng. Trong thời gian đó, nguồn tiếp tục tạo WAL và vị trí xác nhận của slot đứng yên.

**Kết quả quan sát**

| Thao tác | Kết quả |
| --- | --- |
| Tạm dừng connector và tiếp tục ghi | Lag đạt **50.918 byte**, vượt ngưỡng **32.768 byte** và kích hoạt cảnh báo. |
| Khởi động lại connector và phát heartbeat | Vị trí xác nhận của slot tiến lên, đưa lag về **0 byte**. |
| Drop slot rồi chạy reclaim | Lượng WAL giữ lại về **0 byte**. Trong mô phỏng, bước này dùng khi kết thúc lượt CDC và không còn cần giữ vị trí đọc của slot. |

**Kiểm tra và bằng chứng**

- **1/1 test M4 đạt**. Số liệu trong bảng được lấy từ lần chạy trực tiếp `run_slot_hygiene_drill()`.
- [Mã nguồn M4](../../lab/src/template.py#L284) · [Log pytest M4](../../lab/results/pytest-m4.txt) · [Log đo WAL](../../lab/results/m4-proof.txt)

```powershell
./.venv/Scripts/python.exe lab/tools/test_lab.py -p no:cacheprovider lab/tests/autograder -k m4 -q
```

### M5 — Schema Evolution BACKWARD

**Cách làm (CP5)**

Đăng ký schema gốc v1 rồi lần lượt kiểm tra v2, v3 và v4 trên cùng một subject. Registry cục bộ áp dụng các quy tắc BACKWARD giản lược của lab và chỉ tăng phiên bản khi schema được chấp nhận.

**Kết quả quan sát**

| Schema | Kết quả | Lý do |
| --- | --- | --- |
| v1 | Chấp nhận, đăng ký phiên bản 1 | Schema đầu tiên của subject. |
| v2 | Chấp nhận, đăng ký phiên bản 2 | Thêm trường tùy chọn `cod_fee_vnd` với mặc định `0`, nên bản ghi cũ vẫn đọc được. |
| v3 | Từ chối | Thêm trường bắt buộc `customs_clearance_code` mà thiếu giá trị mặc định. |
| v4 | Từ chối | Đổi kiểu của `cod_amount_vnd` từ `int` sang `string`. |

Cả v3 và v4 đều trả về tên trường vi phạm và lý do cụ thể. Phiên bản đăng ký vẫn là 2.

**Kiểm tra và bằng chứng**

- **2/2 test M5 đạt**.
- [Mã nguồn M5](../../lab/src/template.py#L321) · [Log pytest M5](../../lab/results/pytest-m5.txt) · [Kết quả kiểm tra bốn schema](../../lab/results/m5-proof.txt)

```powershell
./.venv/Scripts/python.exe lab/tools/test_lab.py -p no:cacheprovider lab/tests/autograder -k m5 -q
```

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
