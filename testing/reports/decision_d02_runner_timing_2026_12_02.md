# D-02 — Quyết định timing và recovery của Runner

**Ngày chốt:** 02/12/2026 (Việt Nam).  
**Quyết định:** CLOSED — người dùng chốt theo Runner.  
**Nghiệm thu live H1/M3:** BLOCKED tại Snapshot. TC-I01 còn mở và PASS_SYSTEM=false.  
**Căn cứ mã nguồn:** main tại efa8df71db98c83d28113e6968671f3904f69599.

Biên bản này cập nhật trạng thái quyết định D-02 trong [biên bản ngày 01/12](decision_agreement_2026_12_01.md). Runner chủ trì điều phối và audit. Network, Data và SDN phối hợp xác minh dữ liệu đầu vào và thời gian đáp ứng.

## Phương án đã chốt

| Hạng mục | Quy tắc |
|---|---|
| Lịch điều khiển | H1, L30, bước 1 s. Warm-up traffic 60 s, measurement 360 s, drain 10 s. Cutoff là chỉ số giây tính từ mốc measurement. Tick đầu đủ cửa sổ có cutoff 30. |
| Causal history | Với cutoff t, lịch sử dùng các bin trong [t−30, t). Snapshot cần 48 flow × 30 bin = 1.440 quan sát hợp lệ. Data lọc released_at_utc và available_at_utc ≤ as_of. Ghi rõ bin/flow thiếu. Cấm padding và lấy dữ liệu tương lai. |
| Ngân sách development | HTTP timeout 200 ms, chờ Snapshot ACK 200 ms, forecast timeout 300 ms, tối đa 2 lần poll ApplyResult. G0 có ngân sách tối ưu 200 ms riêng. Deadline của tick H1 là measurement_started_at_utc + t + 1 s. Các ngưỡng này là cấu hình pilot development. |
| Timeout và recovery | Runner bỏ tick thiếu dữ liệu hoặc hết hạn, ghi stage và lý do, giữ routing đã xác minh. Tick quá hạn không được gửi Apply mới. Nếu còn ApplyResult chưa xác định, đối chiếu journal và chờ trạng thái terminal theo contract trước khi mở batch tiếp theo. |

[Runtime đã đối chiếu](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/blob/efa8df71db98c83d28113e6968671f3904f69599/configs/experiments/runtime.yaml) · [Runner](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/blob/efa8df71db98c83d28113e6968671f3904f69599/integration/orchestration/runner.py)

## Bằng chứng và điều kiện nghiệm thu live

Run chẩn đoán ci-h1-m3-46893300981-1 checkout 79ab7da. Audit có đủ 360 tick, gồm 30 tick trước cutoff 30 và 330 timeout tại SNAPSHOT. PostgreSQL lưu 330 snapshot INCOMPLETE, 0 VALID, 0 Forecast READY và 0 DecisionBatch. Trung bình từ lúc bắt đầu tick đến khi Runner ghi nhận timeout là 223,82 ms. Chưa có phép đo thời gian hoàn tất request phía SDN hoặc danh sách đầy đủ flow/bin thiếu tại từng as_of. [SQL read-back và audit](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46893300981/artifacts/15611502851)

- **Network và Data** đối chiếu cutoff, as_of, released_at_utc và available_at_utc cho từng flow/bin để giải thích thiếu quan sát.
- **SDN và Runner** đo riêng thời gian đọc history, dựng snapshot, trả HTTP và chờ Data ACK trên cùng run/tick.
- **Runner và QA** nghiệm thu TC-I01 khi một lượt chạy trên SHA đã khóa có bằng chứng Snapshot VALID đúng hạn với đủ 1.440 quan sát, Forecast READY 48 dòng, Decision, Apply, Verify và Data ACK cùng run_id. Thu audit timeout và recovery của các tick tương ứng.
