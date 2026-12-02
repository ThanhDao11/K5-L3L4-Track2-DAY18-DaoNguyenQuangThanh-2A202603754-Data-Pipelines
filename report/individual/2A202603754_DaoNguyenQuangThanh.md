# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Đào Nguyễn Quang Thành
- MSSV: 2A202603754
- Lớp: L3-T2
- Repo bài nộp: [Repo hiện tại](https://github.com/ThanhDao11/K5-L3L4-Track2-DAY18-DaoNguyenQuangThanh-2A202603754-Data-Pipelines)
- Commit mã nguồn đã kiểm tra: [`58701ec`](https://github.com/ThanhDao11/K5-L3L4-Track2-DAY18-DaoNguyenQuangThanh-2A202603754-Data-Pipelines/commit/58701ec140e30c1439d066d81dd34969bf8cd965).
- Python, hệ điều hành và phiên bản dependency thực tế:
Python 3.15.2, 64bit, Windows 10, pytest 8.4.2, colorama 0.4.6, iniconfig 2.3.1, packaging 26.4, pluggy 1.7.0, Pygments 2.21.0, pip 26.2.2

## 2. Tóm tắt cách làm

CP1 đối chiếu batch với lịch sử CDC để quan sát trạng thái trung gian và sự kiện xóa. CP2 dùng transaction SQLite để ghi vận đơn cùng sự kiện outbox và định tuyến theo mã vận đơn. CP3 so sánh bốn lượt chạy theo hai loại sink (merge và append), mỗi loại có một lượt chạy bình thường và một lượt crash trước khi commit offset. CP4 đo WAL lag khi connector dừng và kiểm tra kết quả sau heartbeat, drop slot và reclaim. CP5 thử bốn phiên bản schema theo quy tắc BACKWARD của registry cục bộ. Các checkpoint dùng SQLite và các thành phần Kafka, WAL, schema registry mô phỏng của lab.

## 3. Kết quả và bằng chứng

Mã triển khai nằm trong [template.py](../../lab/src/template.py). FROZEN xác nhận **17/17 tệp** khớp checksum. [Autograder core](../../lab/results/pytest-core.txt) đạt **10/10 test** và [bộ edge và FROZEN](../../lab/results/pytest-edge.txt) đạt **18/18 test**.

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
- Commit triển khai: [`fa55d68`](https://github.com/ThanhDao11/K5-L3L4-Track2-DAY18-DaoNguyenQuangThanh-2A202603754-Data-Pipelines/commit/fa55d6856d3cdcec666fab5c87b6a53751706d97).
- [Mã nguồn M1](../../lab/src/template.py#L35) · [Log pytest M1](../../lab/results/pytest-m1.md) · [Kết quả chạy trực tiếp](../../lab/results/m1-proof.txt)

```powershell
./.venv/Scripts/python.exe lab/tools/test_lab.py -p no:cacheprovider lab/tests/autograder -k m1 -q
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
- Commit triển khai: [`f8f7b2b`](https://github.com/ThanhDao11/K5-L3L4-Track2-DAY18-DaoNguyenQuangThanh-2A202603754-Data-Pipelines/commit/f8f7b2bae862d453cb0af06dbbd3d8bde992039c).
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
- Commit triển khai: [`e4b2523`](https://github.com/ThanhDao11/K5-L3L4-Track2-DAY18-DaoNguyenQuangThanh-2A202603754-Data-Pipelines/commit/e4b25238f0b33f451eeb22a89b21bf91a756770d).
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
- Commit triển khai: [`9ce0c1e`](https://github.com/ThanhDao11/K5-L3L4-Track2-DAY18-DaoNguyenQuangThanh-2A202603754-Data-Pipelines/commit/9ce0c1e31780b250a5dec50e104a80309f4f36d6).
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
- Commit triển khai: [`58701ec`](https://github.com/ThanhDao11/K5-L3L4-Track2-DAY18-DaoNguyenQuangThanh-2A202603754-Data-Pipelines/commit/58701ec140e30c1439d066d81dd34969bf8cd965).
- [Mã nguồn M5](../../lab/src/template.py#L321) · [Log pytest M5](../../lab/results/pytest-m5.txt) · [Kết quả kiểm tra bốn schema](../../lab/results/m5-proof.txt)

```powershell
./.venv/Scripts/python.exe lab/tools/test_lab.py -p no:cacheprovider lab/tests/autograder -k m5 -q
```

## 4. Quyết định kỹ thuật

Sink ghi dữ liệu trước khi consumer commit offset. Nếu tiến trình dừng giữa hai thao tác, broker có thể giao lại các thông điệp đã được ghi. Với merge, sink dùng mã vận đơn để cập nhật cùng một bản ghi và dùng LSN để chặn thay đổi cũ. Cách này giữ kết quả sau replay trùng với golden trong mô phỏng at-least-once. Đổi lại, sink cần duy trì trạng thái theo khóa và LSN, kể cả dấu mốc sau khi xóa. Append đơn giản hơn và lưu được lịch sử sự kiện, nhưng replay làm tăng số dòng và tổng COD nếu dùng trực tiếp để tổng hợp.

## 5. Khó khăn và cách xử lý

- Để đo riêng tác động của replay lên append, dùng lượt append không crash làm mốc. Chênh lệch giữa hai lượt append là 4 dòng và 3.050.000 đồng.

## 6. Tự đánh giá và sử dụng AI

Hai tiêu chí CP3 đều được kiểm tra qua bốn lượt đối chứng. Merge sau replay khớp golden, còn append tăng từ 12 lên 16 dòng.

Codex hỗ trợ rà soát mã nguồn và log, chạy lại checker và pytest.

## 7. Tài liệu tham khảo

Không dùng nguồn ngoài, chỉ dùng nguồn trong bài Lab.
