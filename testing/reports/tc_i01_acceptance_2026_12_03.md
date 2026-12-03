# TC-I01 · Hồ sơ QA vòng kín native H1/M3

**Ngày** 03/12/2026, giờ Việt Nam.
**SHA ứng viên** `68a2663bf4fdccbcda23f779e36e542d1daaacac`.
**Kết quả chức năng** PASS trên ứng viên. Trạng thái vận hành baseline H1 được đánh giá riêng theo kết quả lặp và độ trễ.

## Phạm vi và bằng chứng vòng kín

Pilot GitHub Actions trên Ubuntu 24.04, PostgreSQL 17, Mininet/OVS. Dùng `S1_seed11`, seed 11, H1/L30, bước 1 s, warm-up 60 s, đo 360 s, drain 10 s. HTTP 200 ms. Deadline mỗi tick là mốc measurement cộng cutoff và thêm 1 s. Schedule SHA-256 `d8d915c198caedefc62d94e5a9d543d0a6394e7b24f79b550d33622f7997131a`.

Lượt gốc `ci-h1-m3-47029212422-1` có config hash `debeeb22b0ebfa1f080e38db27a8ed0ae96a654ac65bd023c50b551b70741dfe`. QA tải lại ZIP và xác minh SHA-256 `6b17949078ed39b9eec78f9ee7a574bc7cce856a3363f27b7c3fd7ca19f4c744`. SHA, run ID và config hash nhất quán giữa plan, execution status và launcher. ZIP gốc đã được giữ lại trước khi GitHub Actions thay artifact của lượt lặp.

| Bước | Kết quả đã đối chiếu |
|---|---|
| Đăng ký, Network và Data | Đăng ký một lần và replay thêm 0. PostgreSQL khớp payload producer với 20.160 demand, 20.160 traffic, 10.320 telemetry. 6 switch, 48 probe S0, 48 tuyến ban đầu VERIFIED tại version 2. |
| Snapshot và Forecast | 330/330 Snapshot đã lưu là VALID. Runner vượt Snapshot ở 306 tick và có 306 Forecast READY, tổng cộng 14.688 dòng H1. |
| Decision và ApplyResult | 304 DecisionBatch có đúng 304 ApplyResult đối chiếu được. 4 batch có thay đổi, ở cutoff 32–35, tạo các routing version 3–6. Mỗi batch có 4 dòng APPLIED và 44 KEPT, tổng 16 lượt đổi tuyến theo flow. |
| Verify, ACK và terminal | Launcher đối chiếu ApplyResponse từ SDN với ApplyResult và routing state trong PostgreSQL. Bốn tick có PENDING_DATA_ACK trong audit đã được xử lý trước khi kết thúc. Đủ 360 tick audit, FINALIZED, Data `ok`, không còn pending. |

[Lượt gốc](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/47029212422/attempts/1) · [CI trên đúng SHA](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/47030071263/job/143992469431)

CI ứng viên đạt 429 regression, 19/19 Data/QA PostgreSQL, 3/3 SDN PostgreSQL và 4/4 fixture canonical. Bài thử bổ sung với PostgreSQL thật xác minh batch demand thêm 2 dòng, replay 0, HTTP 409 rollback toàn batch khi một dòng xung đột, HTTP 422 khi trùng flow hoặc khác bin, và payload đơn vẫn được chấp nhận.

## Độ ổn định và baseline H1

| Lượt | Run ID | Snapshot timeout / số gọi Snapshot | Snapshot VALID | Forecast READY | Kết quả |
|---|---|---:|---:|---:|---|
| Gốc, cấu hình chuẩn | `ci-h1-m3-47029212422-1` | 24/330 (7,27%) | 330 | 306 | 304 batch đối chiếu, 4 batch đổi tuyến, Data `ok`. |
| Lặp nguyên cấu hình | `ci-h1-m3-47029212422-2` | 0/6 (0%) | 6 | 6 | 323/330 tick bị chặn tại `ROUTING_GATE`, một tick bị chặn ở `RECOVERY`, Data `failed`. |
| Lặp có đo từng khâu | `ci-h1-m3-47031760439-1` | 330/330 (100%) | 330 | 0 | Vòng điều khiển dừng ở Snapshot. Data `ok` về lifecycle, gate kiểm tra vòng kín của workflow thất bại. |

Hai kế hoạch của lượt gốc và lượt lặp nguyên cấu hình trùng toàn bộ đầu vào của config hash ngoài `execution_identity`. Hash của lượt lặp là `7bcd171e2d6a65620583c8f9fb1d9d9c22d77347423d4c99531146ce0d18f05a`. Hash của lượt đo là `32d33ab8da8902ee305cf80c09637f2a9d2341139d866821b3e640b423b295eb`. Cả ba checkout cùng SHA và schedule. Lượt đo thêm bộ ghi timing trong tiến trình SDN, giữ HTTP 200 ms và deadline H1. So sánh hai lượt nguyên cấu hình để đánh giá độ ổn định. Dùng lượt đo để quy thời gian theo từng khâu trên môi trường của lượt đó.

[Artifact lượt lặp](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/47029212422/artifacts/15684039306) · [Artifact timing](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/47031760439/artifacts/15685335512)

### Phân rã 330 tick timeout

Đối chiếu đủ 330 cutoff từ 30 đến 359 giữa audit Runner và bộ đo SDN. Artifact có chi tiết timing theo cutoff. Artifact gốc chỉ có số đếm nhóm nên 24 tick timeout gốc chưa có timing từng khâu.

| Khâu | p50 (ms) | p95 (ms) | Max (ms) |
|---|---:|---:|---:|
| Lấy và kiểm tra demand history | 208,206 | 236,458 | 294,970 |
| Dựng Snapshot | 72,584 | 85,861 | 151,795 |
| Đăng ký Snapshot | 0,499 | 0,596 | 0,834 |
| Chuẩn bị và ghi outbox | 20,855 | 24,284 | 33,046 |
| Chuẩn bị phản hồi HTTP | 0,055 | 0,087 | 0,174 |
| Toàn bộ handler SDN | 304,031 | 346,218 | 397,607 |

History chiếm trung vị 68,62% thời gian handler và riêng khâu này vượt 200 ms ở 254/330 tick. Toàn bộ handler vượt ngân sách ở 330/330 tick. Số đo history gộp API Data và parse/validation ở SDN. Số đo chuẩn bị phản hồi kết thúc trong handler, trước khi transport gửi xong. Hướng tối ưu là tách SQL, encode/decode và kiểm tra dòng history để xác định phần chậm nhất, sau đó đo lại cùng tải.

Lượt lặp nguyên cấu hình có bốn DecisionBatch, sau đó audit ghi nhận chặn tại routing gate. Trạng thái cuối xác nhận Data `failed`. Payload đã tải chưa cho biết nguyên nhân cụ thể của gate. Khi tái hiện, ghi `optimization_tick_block_reason`, version SDN/Data và trạng thái reconcile hoặc Apply ACK của batch tương ứng.

### Điều kiện khóa baseline

**Giữ `PASS_SYSTEM=false` và chưa khóa H1.** Chức năng vòng kín đã được xác nhận ở lượt gốc. Hai lượt sau chưa chứng minh vòng kín ổn định. CI PostgreSQL của PR #27 đạt trên commit kiểm tra merge `51d3c786199bc6c4e5769687cafffaaaaf569bc9`, với 429 regression, 19/19 Data/QA, 3/3 SDN và 4/4 fixture canonical. PR vẫn ở trạng thái draft.

Đề xuất QA dùng mục tiêu ít nhất 95% request Snapshot trả trong 200 ms, tương đương tối đa 16 timeout trên 330 request. Chốt ngưỡng bằng hai lượt H1/M3 nguyên cấu hình trên SHA dự kiến khóa, có ghi tỷ lệ tick đi tới Snapshot để phát hiện backpressure che khuất timeout. Yêu cầu vòng kín có đổi tuyến được xác minh, Data terminal `ok`, journal xử lý hết và CI PostgreSQL xanh trên đúng SHA đó trước benchmark.

[CI kiểm tra merge](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/47032197182/job/143999505615)

[PR tích hợp #27](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/pull/27)
