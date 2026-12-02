# Báo cáo cá nhân — Lab 18

## 1. Thông tin

| Nội dung | Thông tin |
|---|---|
| Họ và tên | Chu Nguyễn Tùng Dương |
| MSSV | 2A202604016 |
| Lớp / học phần theo đề | K5, L3/L4, Track2, Day18 |
| Tên bài | Data Pipelines: CDC, Outbox và Crash/Replay |
| Ngày thực hành | 02/12/2026 |
| Repo bài nộp | [K5-L3L4-Track2-DAY18-ChuNguyenTungDuong-2A202604016-Data-Pipelines](https://github.com/ChuTungDuongg/K5-L3L4-Track2-DAY18-ChuNguyenTungDuong-2A202604016-Data-Pipelines) |
| Commit được nộp | [lab18-submission-reviewed](https://github.com/ChuTungDuongg/K5-L3L4-Track2-DAY18-ChuNguyenTungDuong-2A202604016-Data-Pipelines/commit/lab18-submission-reviewed), tag của bản nộp đã rà soát trên nhánh main |
| Mốc mã nguồn và bằng chứng trước khi hoàn thiện báo cáo | [d39484a2816c9dfcb7d67c071725a90d35eff330](https://github.com/ChuTungDuongg/K5-L3L4-Track2-DAY18-ChuNguyenTungDuong-2A202604016-Data-Pipelines/commit/d39484a2816c9dfcb7d67c071725a90d35eff330) |

Môi trường thực tế dùng Python 3.13.9, bản đóng gói của Anaconda, trên Windows 11 build 26100. Thư viện SQLite đi kèm có phiên bản 3.51.0 và pytest có phiên bản 8.4.2. Thông tin đầy đủ nằm trong [environment.json](../../lab/results/environment.json).

Các dependency trong môi trường ảo gồm `colorama==0.4.6`, `iniconfig==2.3.1`, `packaging==26.4`, `pluggy==1.7.0`, `Pygments==2.21.0` và `pytest==8.4.2`, theo [dependencies.txt](../../lab/results/dependencies.txt). Các lệnh trong báo cáo chạy từ root repo bằng `.\.venv\Scripts\python.exe`.

## 2. Tóm tắt cách làm

Bài làm hoàn thiện bảy hàm của năm milestone trong [lab/src/template.py](../../lab/src/template.py). M1 đọc cùng một nguồn theo hai cách, lấy trạng thái hiện tại bằng batch và lấy lịch sử thay đổi bằng CDC. M2 ghi vận đơn cùng sự kiện outbox trong một transaction, sau đó định tuyến sự kiện theo loại aggregate và mã vận đơn. M3 xử lý luồng CDC vào sink rồi kiểm tra ảnh hưởng của crash trước khi commit offset. M4 theo dõi WAL bị giữ khi connector dừng, còn M5 kiểm tra schema mới trước khi đăng ký.

Đối với M3, mỗi lượt đối chứng có broker và sink riêng, cùng nạp tập sự kiện `logix_cod_events.jsonl` vào topic sáu partition. Bốn lượt gồm merge không crash, merge có crash và replay, append không crash, append có crash và replay. Hai lượt có crash cùng dừng sau thông điệp thứ tư, giữ lại dữ liệu đã ghi vào sink và chạy lại từ các offset chưa commit. Cách tổ chức này cho phép so sánh trạng thái cuối và tách phần sai lệch vốn có của append khỏi phần tăng thêm do replay.

CP0 cùng CP1 đến CP5 đã có bằng chứng kiểm tra trong mục 3. Phạm vi sửa gồm mã học viên, báo cáo và kết quả trong `lab/results`, bao gồm script kiểm tra bổ sung. Engine, dữ liệu đầu vào, bộ test được cấp và manifest FROZEN giữ nguyên. Lần kiểm tra được lưu trong [frozen.txt](../../lab/results/frozen.txt) báo `FROZEN OK: 17/17 protected files match.`

Engine dùng SQLite cùng các lớp Python để mô phỏng WAL, replication slot, Kafka và registry. Kết quả vì vậy phản ánh hành vi trong mô hình cục bộ của đề, chưa phải bằng chứng vận hành một cụm PostgreSQL, Kafka hoặc Debezium thật. Crash được tạo bằng ngoại lệ trong cùng tiến trình và sink được giữ để replay, nên thí nghiệm chưa kiểm tra việc khôi phục sau khi toàn bộ tiến trình hoặc máy chủ dừng.

## 3. Kết quả và bằng chứng

[Mã nguồn nộp](../../lab/src/template.py), [log smoke](../../lab/results/smoke.txt) và các log pytest được giữ trong repo để đối chiếu kết quả. Bảng sau ghi số kiểm tra thực tế của từng lượt, không cộng các lượt chạy trùng nhau thành số test riêng.

| Lượt kiểm tra | Kết quả | Bằng chứng |
|---|---|---|
| Kiểm tra file khóa | 17/17 file khớp | [frozen.txt](../../lab/results/frozen.txt) |
| Core M1 đến M5 | 10 passed | [pytest-core.txt](../../lab/results/pytest-core.txt) |
| Biên và FROZEN | 18 passed | [pytest-edge.txt](../../lab/results/pytest-edge.txt) |
| Toàn bộ test được cấp | 33 passed | [pytest-all.txt](../../lab/results/pytest-all.txt) |
| Kiểm tra hành vi bổ sung | 10/10 passed | [extra-validation.txt](../../lab/results/extra-validation.txt), chạy bằng [verify_additional.py](../../lab/results/verify_additional.py) |
| Smoke M1 đến M5 | Chạy đến cuối, có số liệu cho từng milestone | [smoke.txt](../../lab/results/smoke.txt) |

Lượt rà soát cuối tiếp tục đạt 33 test trong [pytest-final-review.txt](../../lab/results/pytest-final-review.txt), 17/17 file khóa trong [frozen-final-review.txt](../../lab/results/frozen-final-review.txt) và 10 kiểm tra bổ sung trong [extra-final-review.txt](../../lab/results/extra-final-review.txt). Lệnh chạy toàn bộ test vẫn dùng `lab/tools/test_lab.py -q`, với `--basetemp` trỏ đến `C:\Users\Admin\Documents\Codex\2026-12-02\clo\work\pytest-final-review-20261202-v2`.

Các lệnh kiểm tra core và thu thập kết quả có thể chạy lại từ root như sau:

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/src/template.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q 2>&1 |
    Tee-Object -FilePath lab/results/pytest-core.txt
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
.\.venv\Scripts\python.exe lab/results/verify_additional.py
```

Hai log edge và toàn bộ test ở bảng trên được tạo với `--basetemp` trỏ tới thư mục làm việc ngoài repo, sau khi phát hiện cảnh báo dọn thư mục tạm của Windows như trình bày ở mục 5. Lệnh thực tế dùng trong hai lượt chạy sạch là:

```powershell
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q --basetemp 'C:\Users\Admin\Documents\Codex\2026-12-02\clo\work\pytest-edge-final' 2>&1 |
    Tee-Object -FilePath lab/results/pytest-edge.txt
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

.\.venv\Scripts\python.exe lab/tools/test_lab.py -q --basetemp 'C:\Users\Admin\Documents\Codex\2026-12-02\clo\work\pytest-all-final' 2>&1 |
    Tee-Object -FilePath lab/results/pytest-all.txt
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
```

Đường dẫn `--basetemp` trên ghi lại môi trường đã chạy. Khi tái lập trên máy khác, cần chọn thư mục tạm riêng tương ứng vì pytest quản lý nội dung thư mục này. Cấu hình pytest và tập test vẫn là bản được cấp.

### M1 — Delete Visibility

Hàm `run_delete_visibility_drill` tạo replication slot tại LSN 0 trước khi nạp 10 vận đơn. Sau ba lần cập nhật trạng thái của `LX-HOP-001` và một lần xóa cứng `LX-DEL-001`, batch còn 9 vận đơn. Kết quả `batch_saw_delete=False` và `batch_saw_intermediate_failed=False` cho thấy lần đọc trạng thái cuối không còn dòng đã xóa và không giữ lại trạng thái trung gian `DELIVERY_FAILED`.

CDC ghi nhận đúng một sự kiện `op="d"` cùng một tombstone cho `LX-DEL-001`. Lịch sử của `LX-HOP-001` có thứ tự `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. Hàm tách tombstone có `value=None` trước khi đọc trường `op` hoặc `after`, nhờ đó vẫn xử lý được tín hiệu xóa mà không truy cập vào payload rỗng.

Kiểm tra riêng bằng `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m1 -v` cho kết quả 2 passed và 8 deselected trong [pytest-m1.txt](../../lab/results/pytest-m1.txt). Các vận đơn còn lại, sự kiện xóa và chuỗi trạng thái nằm trong [smoke.txt](../../lab/results/smoke.txt). Mã hàm nằm tại [template.py](../../lab/src/template.py), với commit milestone [5b67cbe](https://github.com/ChuTungDuongg/K5-L3L4-Track2-DAY18-ChuNguyenTungDuong-2A202604016-Data-Pipelines/commit/5b67cbe).

### M2 — Transactional Outbox

Hàm `write_order_and_outbox_atomic` đặt thao tác ghi `cod_shipments` và `outbox_events` trong cùng khối `db.transaction()`. Lượt thành công để lại một vận đơn và một bản ghi outbox. Khi `fail_after_order=True`, hàm ném `RuntimeError` sau khi ghi vận đơn nhưng trước khi ghi outbox, và transaction rollback để cả hai bảng về 0 dòng trong cơ sở dữ liệu thử nghiệm riêng.

Hàm `route_outbox_event` dùng topic theo `aggregatetype`, chuyển `aggregateid` thành chuỗi làm key và giải mã payload nếu đầu vào là chuỗi JSON. Trong lượt smoke, sự kiện đi vào `logix.outbox.event.Shipment` với key `LX-SMOKE-1`, partition 2, offset 0 và COD 100.000 đồng. Headers giữ `event_id=evt-smoke-1` cùng `event_type=ShipmentCreated`. Việc dùng cùng aggregate key giúp các sự kiện của một vận đơn đi vào cùng partition trong broker mô phỏng.

Lệnh `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m2 -v` có 3 passed và 7 deselected, theo [pytest-m2.txt](../../lab/results/pytest-m2.txt). Kết quả commit, rollback và message định tuyến nằm trong [smoke.txt](../../lab/results/smoke.txt). Hai hàm nằm tại [template.py](../../lab/src/template.py), với commit milestone [3c09ea2](https://github.com/ChuTungDuongg/K5-L3L4-Track2-DAY18-ChuNguyenTungDuong-2A202604016-Data-Pipelines/commit/3c09ea2).

### M3 — Crash-and-Replay Proof

Hàm `consume_batch_with_sink` lấy các message chưa commit theo thứ tự LSN, ghi sink trước và chỉ commit offset khi cả batch kết thúc. Tombstone và delete bị bỏ qua ở append vẫn được tính là message đã xử lý. Khi crash xảy ra, hàm ném `SimulatedCrashError` trước phần commit nên các offset vẫn ở mốc cũ và lượt tiếp theo nhận lại dữ liệu.

Hàm `run_crash_and_replay_proof` thực hiện đủ bốn lượt đối chứng. Với `crash_after_n=4`, [smoke.txt](../../lab/results/smoke.txt) ghi nhận:

| Lượt đối chứng | Số dòng cuối | Tổng COD, đồng | SHA-256 |
|---|---:|---:|---|
| Merge không crash, golden | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có crash và replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash, baseline | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có crash và replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Hai lượt merge khớp cả số dòng, tổng COD và hash, nên `merge_matches_golden=True`. Sink merge của engine dùng khóa `shipment_id`, điều kiện LSN khi upsert và mốc LSN của sự kiện xóa để xử lý lại mà không làm tăng số dòng hoặc khôi phục dòng đã xóa bằng sự kiện cũ. Hash tính trên snapshot được sắp xếp và mã hóa JSON theo cùng quy tắc, bao gồm cả `last_lsn`, nên phép so sánh kiểm tra nội dung chi tiết hơn hai số tổng hợp.

Ngay khi không crash, append đã nhiều hơn golden 7 dòng và 5.200.000 đồng vì giữ các lần ghi lịch sử, kể cả cập nhật và retry, đồng thời không xóa dòng cũ. Phần tăng riêng do replay là 16 − 12 = 4 dòng và 10.900.000 − 7.850.000 = 3.050.000 đồng. Vì vậy, chênh lệch giữa append có replay và golden gồm cả ảnh hưởng của kiểu sink lẫn replay.

Cờ `append_corrupted=True` trong mã so sánh kết quả append có replay với golden. Cờ này không tự tách được nguyên nhân sai lệch, nên báo cáo dùng thêm append baseline cùng `replay_extra_rows=4` để chứng minh phần tăng do replay. Với merge, việc nhận lại message vẫn diễn ra theo cơ chế at-least-once, còn tính lặp lại an toàn của sink giúp trạng thái cuối giữ nguyên trong thí nghiệm.

Lệnh `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m3 -v` có 2 passed và 8 deselected trong [pytest-m3.txt](../../lab/results/pytest-m3.txt). Bốn lượt và toàn bộ hash nằm trong [smoke.txt](../../lab/results/smoke.txt), còn kiểm tra thêm về offset, tombstone, snapshot và dữ liệu tùy chỉnh nằm trong [extra-validation.txt](../../lab/results/extra-validation.txt). Hai hàm nằm tại [template.py](../../lab/src/template.py), với commit milestone [2f4399a](https://github.com/ChuTungDuongg/K5-L3L4-Track2-DAY18-ChuNguyenTungDuong-2A202604016-Data-Pipelines/commit/2f4399a).

### M4 — Replication Slot Hygiene

Hàm `run_slot_hygiene_drill` tạo slot `logix_cod_slot`, tạm dừng connector rồi sinh 12 sự kiện ghi nhiễu, mỗi sự kiện có phần tải bổ sung 4.096 byte. Lượng lag đo được là 50.918 byte, lớn hơn ngưỡng 32.768 byte nên `alert_triggered=True`. Tổng lag này gồm kích thước bản ghi mà engine tính, không chỉ riêng phần tải bổ sung.

Sau khi resume connector và phát heartbeat, `lag_after_heartbeat_bytes=0` vì mốc xác nhận đã tiến lên. Khi drop slot rồi reclaim WAL, `retained_wal_after_drop_bytes=0`. Hai bước minh họa cách xử lý khác nhau: heartbeat dùng khi luồng CDC còn tiếp tục, còn drop slot dành cho trường hợp kết thúc lượt CDC và chấp nhận bỏ mốc theo dõi đó.

Lệnh `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m4 -v` có 1 passed và 9 deselected trong [pytest-m4.txt](../../lab/results/pytest-m4.txt). Các số đo nằm trong [smoke.txt](../../lab/results/smoke.txt). Mã hàm nằm tại [template.py](../../lab/src/template.py), với commit milestone [5350f5b](https://github.com/ChuTungDuongg/K5-L3L4-Track2-DAY18-ChuNguyenTungDuong-2A202604016-Data-Pipelines/commit/5350f5b).

### M5 — Schema Evolution BACKWARD

Hàm `check_schema_evolution_backward` so sánh schema ứng viên với phiên bản mới nhất đã đăng ký của subject `logix.public.cod_shipments-value`. Nếu chưa có schema trước đó, hàm đăng ký ngay. Với schema tiếp theo, hàm kiểm tra trường bắt buộc mới có thiếu khóa `default` hay không và trường cũ có đổi `type` hay không.

| Schema ứng viên | Kết quả | Phiên bản đăng ký | Lý do |
|---|---|---:|---|
| v1 baseline | Chấp nhận | 1 | Chưa có schema trước đó |
| v2 thêm `cod_fee_vnd` | Chấp nhận | 2 | Trường mới có `default=0` |
| v3 thêm `customs_clearance_code` | Từ chối | Không đăng ký | Trường mới bắt buộc nhưng không có default |
| v4 đổi `cod_amount_vnd` | Từ chối | Không đăng ký | Kiểu đổi từ `int` sang `string` |

Sau bốn lần thử, registry chỉ có hai phiên bản đã chấp nhận. Khi v3 bị từ chối, schema mới nhất vẫn là v2 nên v4 tiếp tục được đối chiếu với v2. Mã kiểm tra sự tồn tại của khóa `default` để các giá trị như `0`, `False` hoặc `None` không bị coi là thiếu mặc định. Đây là tập quy tắc BACKWARD giản lược của đề, chưa kiểm tra đầy đủ các quy tắc tương thích Avro hoặc registry trong môi trường production.

Lệnh `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m5 -v` có 2 passed và 8 deselected trong [pytest-m5.txt](../../lab/results/pytest-m5.txt). Tên trường lỗi, lý do và số phiên bản nằm trong [smoke.txt](../../lab/results/smoke.txt), còn dữ liệu schema gốc nằm trong [schema_versions.json](../../lab/raw-data/schema_versions.json). Mã hàm nằm tại [template.py](../../lab/src/template.py), với commit milestone [76a149d](https://github.com/ChuTungDuongg/K5-L3L4-Track2-DAY18-ChuNguyenTungDuong-2A202604016-Data-Pipelines/commit/76a149d).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Phần này chỉ đọc và đối chiếu các file được cấp, không khởi chạy Docker, PostgreSQL, Kafka, Debezium hoặc dbt. [docker-compose.yml](../../docs/references/docker/docker-compose.yml) ghi image PostgreSQL 18, Kafka 4.3.0 và Debezium Connect 3.7.0.Final. Cấu hình Kafka có vai trò broker/controller cùng quorum KRaft và không khai báo ZooKeeper. PostgreSQL đặt `wal_level=logical` và `max_slot_wal_keep_size=2GB`. Các tên phiên bản này được chép từ cấu hình tham khảo, chưa được kiểm chứng bằng triển khai dịch vụ thực tế.

[debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json) dùng `topic.prefix=logix`, `plugin.name=pgoutput`, slot `logix_cod_slot` và publication `logix_pub`. Danh sách bảng gồm vận đơn, outbox và heartbeat, còn `tombstones.on.delete=true` giữ tín hiệu tombstone. Câu lệnh `heartbeat.action.query` ghi vào bảng heartbeat để tạo hoạt động thuộc luồng theo dõi, tương ứng với ý tưởng tiến mốc xác nhận ở M4. `signal.data.collection` chỉ định `public.debezium_signal` cho tín hiệu snapshot, còn chunk size trong file là 1.024.

Outbox Event Router lấy key từ `aggregateid` và định tuyến theo `aggregatetype`, phù hợp với cách xử lý của M2. Predicate `isOutboxTable` giới hạn transform vào topic outbox. Engine của lab mô phỏng các thao tác này bằng lời gọi Python và không chạy connector hay publication thật.

[Model dbt tham khảo](../../docs/references/docker/dbt_fct_cod_settlement.sql) chọn `on_schema_change='append_new_columns'` để cho phép thêm cột khi mô hình tăng dần thay đổi theo hướng bổ sung. Điều kiện `where op is not null` loại tombstone trước khi `row_number()` chọn bản ghi mới nhất của từng `shipment_id`. Model dùng `lsn` và `ts_ms` để xếp thứ tự, dùng `shipment_id` làm khóa merge và biểu diễn delete bằng `is_deleted`, trong khi sink merge của lab xóa dòng vật lý.

## 4. Quyết định kỹ thuật

Quyết định ảnh hưởng trực tiếp đến M3 là giữ offset lớn nhất cộng một cho từng partition và chỉ commit các mốc này sau khi xử lý xong batch. Đầu vào là danh sách message mà broker mô phỏng sắp theo LSN, còn đầu ra gồm thay đổi trong sink, số message đã xử lý và offset tiếp theo của từng partition. Vì thứ tự LSN có thể khác thứ tự offset trong một partition, lấy offset của message vừa duyệt cuối có thể không phải mốc lớn nhất. Mã dùng `max` theo partition để tránh commit lùi và kiểm tra bổ sung xác nhận lượt poll tiếp theo đã hết dữ liệu.

Việc ghi sink trước commit offset tạo khoảng thời gian mà dữ liệu đã ghi nhưng offset chưa tiến. Khi crash nằm trong khoảng này, consumer phải nhận lại message, nên sink cần xử lý lặp an toàn. Merge tận dụng khóa vận đơn và điều kiện LSN trong engine, còn append giữ hành vi ghi thêm để làm đối chứng. Đánh đổi của cách commit theo batch là có thể phải xử lý lại nhiều message sau lỗi, đổi lại quy tắc commit dễ quan sát và phù hợp mục tiêu mô phỏng at-least-once.

Bốn lượt M3 được tách broker và sink để trạng thái của một lượt không ảnh hưởng lượt khác. Bên trong từng lượt có crash, sink cũ phải được giữ khi replay để phản ánh dữ liệu đã ghi trước lỗi. Đây là kiểm tra hành vi trong một tiến trình, chưa chứng minh tính bền vững của bảng SQLite trong bộ nhớ hoặc khả năng phục hồi của broker thật sau mất điện.

## 5. Khó khăn và cách xử lý

Lượt kiểm tra starter có 10 test core thất bại, theo [pytest-starter.txt](../../lab/results/pytest-starter.txt). Các lỗi tương ứng với hành vi TODO chưa được cài đặt, chẳng hạn kết quả delete visibility, outbox và crash/replay còn là giá trị khởi tạo. Đây là trạng thái ban đầu dự kiến của đề. Sau khi hoàn thiện từng milestone, các lượt lọc `-k m1` đến `-k m5` được lưu riêng để đối chiếu, sau đó core được chạy lại toàn bộ và đạt 10 passed.

Một vấn đề môi trường xuất hiện ở lần chạy edge và toàn bộ test bằng thư mục tạm mặc định. Hai lượt đều có summary passed nhưng pytest phát cảnh báo khi dọn dữ liệu cũ dưới `pytest-of-Admin`, gồm `WinError 1392` về file hoặc thư mục không đọc được và `WinError 145` về thư mục chưa rỗng. Output ban đầu được giữ trong [pytest-edge-initial.txt](../../lab/results/pytest-edge-initial.txt) và [pytest-all-initial.txt](../../lab/results/pytest-all-initial.txt), không xóa cảnh báo khỏi log.

Cách xử lý là chạy lại cùng tập test với `--basetemp` trỏ tới hai thư mục riêng ngoài repo, như lệnh ở mục 3. Kết quả mới lần lượt là 18 passed và 33 passed, không còn cảnh báo trong log đã lưu. Việc đổi nơi đặt dữ liệu tạm không đòi hỏi sửa test, engine hoặc manifest. Các file khóa vẫn khớp 17/17 theo kết quả FROZEN.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu [RUBRIC.md](../../docs/RUBRIC.md), các bằng chứng hiện có đáp ứng các tiêu chí kỹ thuật của năm milestone:

| Checkpoint | Đối chiếu bằng chứng | Điểm tự đánh giá theo tiêu chí kỹ thuật |
|---|---|---:|
| CP0 | Môi trường có phiên bản cụ thể, smoke chạy đến cuối, FROZEN 17/17 | Không có điểm riêng |
| CP1 / M1 | Batch và CDC cho khác biệt về delete, tombstone và trạng thái trung gian | 15/15 |
| CP2 / M2 | Ghi hai bảng cùng commit hoặc rollback, routing đúng topic/key/headers | 20/20 |
| CP3 / M3 | Đủ bốn lượt, merge khớp golden cả count/COD/hash, append tăng 4 dòng do replay | 35/35 |
| CP4 / M4 | Lag vượt ngưỡng, heartbeat đưa lag về 0, drop và reclaim đưa retained WAL về 0 | 15/15 |
| CP5 / M5 | v1/v2 được nhận, v3/v4 bị từ chối với đúng trường và lý do | 15/15 |
| Tổng tự đánh giá | Theo hành vi đã kiểm tra và bằng chứng trong repo | 100/100 |

Mức 100/100 là tự đối chiếu các tiêu chí kỹ thuật và còn phụ thuộc việc giảng viên/TA chấp nhận mã nguồn, bằng chứng, phạm vi hỗ trợ AI cùng phần giải thích của học viên. Theo rubric, điều kiện đạt chính thức là ít nhất 75/100 và đủ hai tiêu chí M3. Số test passed không thay thế việc chấm hoặc vấn đáp.

Phần chưa được kiểm chứng gồm vận hành cụm dịch vụ thật, khôi phục sau khi tiến trình dừng hoàn toàn và quy tắc tương thích schema ngoài tập giản lược của đề. Stretch chỉ có đối chiếu cấu hình và không được tính thêm điểm.

Đây là bài làm cá nhân của Chu Nguyễn Tùng Dương, có sử dụng AI hỗ trợ. Phần tham gia của học viên gồm xác định yêu cầu bài nộp, quyết định phạm vi hỗ trợ và yêu cầu rà soát sản phẩm theo đề, template và rubric.

OpenAI Codex hỗ trợ trực tiếp triển khai và chỉnh sửa bảy hàm trong `template.py`, tạo script kiểm tra bổ sung, thực thi các lệnh kiểm tra và soạn thảo, biên tập báo cáo từ kết quả thực tế. Skill `humanizer-viet-academic` hỗ trợ rà cách diễn đạt tiếng Việt. Việc kiểm chứng bằng công cụ gồm đối chiếu contract hàm, chạy test và so sánh số dòng, tổng COD, SHA-256 với các lượt đối chứng, còn các log lưu output thực thi để tái lập theo mục 3. Phạm vi AI hỗ trợ mã nguồn và báo cáo được công khai theo xác nhận của học viên rằng giảng viên đã cho phép.

## 7. Tài liệu tham khảo

Nguồn kỹ thuật dùng trong bài đều thuộc repo được cấp và các kết quả chạy phát sinh từ bài làm:

1. [README.md](../../README.md), [student_guide.md](../../docs/student_guide.md), [exercises.md](../../docs/exercises.md) và [CHECKPOINTS.md](../../docs/CHECKPOINTS.md): phạm vi bài, hướng dẫn bảy hàm và hành vi cần đạt.
2. [RULES.md](../../docs/RULES.md), [SUBMISSION.md](../../docs/SUBMISSION.md) và [RUBRIC.md](../../docs/RUBRIC.md): phạm vi sửa, bằng chứng, quy định AI, cách nộp và tự đánh giá.
3. [pipeline_engine.py](../../lab/src/pipeline_engine.py): transaction SQLite, WAL/slot, broker mô phỏng, sink merge/append và cách tính SHA-256. File này chỉ được đọc để sử dụng đúng API.
4. [logix_shipments_seed.json](../../lab/raw-data/logix_shipments_seed.json), [logix_cod_events.jsonl](../../lab/raw-data/logix_cod_events.jsonl) và [schema_versions.json](../../lab/raw-data/schema_versions.json): dữ liệu và schema đầu vào.
5. [docker-compose.yml](../../docs/references/docker/docker-compose.yml), [debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json) và [dbt_fct_cod_settlement.sql](../../docs/references/docker/dbt_fct_cod_settlement.sql): đối chiếu tĩnh trong phần S1.
6. [template.py](../../lab/src/template.py) cùng [lab/results](../../lab/results): mã bài làm, log thực thi, thông tin môi trường và kiểm tra bổ sung được dẫn ở mục 3.

Không sử dụng tài liệu kỹ thuật bên ngoài repo để bổ sung khẳng định về phiên bản dịch vụ hoặc hành vi production. Công cụ AI và phạm vi hỗ trợ đã được khai báo ở mục 6.
