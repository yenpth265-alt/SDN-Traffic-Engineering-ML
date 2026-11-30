# Runtime contract và cách chạy

Baseline sửa CF ngày 28/11/2026 gộp `main@baa4967`, SDN `d7b9bce` và G0 `b3a85bb` trên nhánh riêng. Giữ model L30/H1/W5/epsilon0; không huấn luyện lại hoặc đổi H để che lỗi timing. Kiểm thử module, PostgreSQL và nghiệm thu Mininet/OVS có phạm vi riêng.

## Hợp đồng hiện hành

| Nội dung | Quy tắc |
| --- | --- |
| ID | `flow_group_id=0x103`, `path_id=0x103_P1`, `link_id=e1>c1` theo catalog Network |
| Topology | `v1.0`; `topology_hash` là 64 ký tự hex nguyên gốc trong bundle, không thêm tiền tố khi gửi SDN |
| Config | `config_version` từ Network; `config_hash` của run được truyền nguyên vẹn cho Data/ML/SDN/G0. `optimizer_config_hash` chỉ định danh tham số solver |
| Origin | Run và traffic origin phải là thời điểm UTC thực do launcher cấp; measurement origin = traffic origin + warm-up 60 s |
| Tick đầu | Không dùng bin âm hoặc padding. Audit các tick thiếu lịch sử; chỉ tạo snapshot khi cutoff ≥ L30 |
| Forecast | PredictionRow giữ đúng 7 trường và integer measurement bins; Data chỉ trả lô READY đủ 48×H. Runner thêm metadata vào envelope từ run/snapshot |
| Giá trị dự báo | ML đã áp epsilon; G0 dùng mean của giá trị cuối cùng, không áp lần hai |
| Thời hạn | UTC window và integer bins phải cùng origin, span H×Δ. `apply_deadline_utc` không vượt forecast end; hết hạn thì skip/reconcile |
| Decision | Ghi đủ 48 dòng vào Data trước `POST /apply`; polling dùng `/apply-status` và giữ cả run/batch ID |
| Recovery | Journal lưu trước HTTP; batch chưa resolve chặn batch tiếp theo. Runner lock ngăn hai worker cùng dùng một journal |
| Audit | SQLite/JSONL bền vững trước HTTP, giữ nguyên payload khi mất ACK. RoutingHistory và VerificationEvidence đi qua `/v1/runs/{run_id}/events/sdn`, giữ đầy đủ dữ liệu trong `detail` |
| Chất lượng metric | Thiếu log/link thì NULL hoặc INCOMPLETE; receive count vượt sent là INVALID, không tạo loss âm hoặc tự clamp về 0 |
| Gate | G1–G6 là gate nghiệm thu QA. Gate Network/S0 là gate module; tên trùng không đồng nghĩa cùng tiêu chí |

## Môi trường theo process

Data API dùng `requirements-online.txt`. Controller Ubuntu dùng `sdn/requirements-osken.txt` và cấu hình trong `sdn/SDN_INTEGRATION_PROFILE_V14.md`. Network/OVS/Mininet chạy trong môi trường hệ thống Ubuntu. ML và Runner dùng Python 3.11 với artifact lock; không ép controller và model vào chung một venv.

```bash
python3.11 -m venv .venv-runner
. .venv-runner/bin/activate
python -m pip install -r integration/requirements-runner.txt
```

Runner cần các biến môi trường `SDN_RUNNER_KEY`, `SDN_READER_KEY`, `SDN_ML_KEY`, `SDN_OPTIMIZATION_KEY`, `SDN_NORTHBOUND_TOKEN`. Data/SDN dùng role key tương ứng theo profile; không ghi secret vào manifest hay báo cáo. Controller phải dùng cùng run ID, config version/hash và topology; bật Data v1 demand provider, publisher và durable idempotency theo profile SDN.

## Launcher và Runner

Launcher chịu trách nhiệm khởi động Data, controller, Mininet, 8 receiver, 8 sender và collector; cấp `run_started_at_utc` và `traffic_started_at_utc` thực vào bản manifest riêng. File mẫu `configs/experiments/runner_manifest.json` không phải một lần chạy mới. Runner đăng ký run trước traffic; endpoint Data `GET /v1/runs/{run_id}/topology` phải đọc được catalog đã nạp. Controller readiness phải xác nhận 6 switch, 48 flow VERIFIED và Data sync gate.

Sửa địa chỉ và đường dẫn log theo môi trường trong `configs/experiments/runtime.yaml`, rồi kiểm tra mapping trước:

```bash
python -m integration.orchestration.runner actual-manifest.json
python -m integration.orchestration.runner actual-manifest.json --execute
```

M0 giữ routing tĩnh. M1–M3 dùng OnlineForecastRunner và không đọc schedule tương lai. M4 phải khai báo `mode=oracle`, `schedule_file`, `schedule_id` và `schedule_sha256`; chỉ OracleProvider được đọc phần tương lai. Các giá trị timeout trong runtime.yaml là cấu hình phát triển, chưa phải ngân sách latency được nghiệm thu cho H1.

Runner không xếp hàng tick quá hạn. Nó audit từng tick bị lỡ, chặn khi routing/apply chưa đồng bộ, chờ hết measurement/drain và kiểm tra các outbox trước khi kết thúc. Các producer phải ghi log vào `network_outbox_dir`; chạy correlate sau khi receiver kết thúc và trong thời gian drain để tạo `traffic_outbox.jsonl`. Nếu thiếu journal hoặc còn pending, run kết thúc failed và giữ bằng chứng để replay. Không xóa `logs/runtime` khi còn batch chưa resolve.

## Benchmark và kiểm tra raw

Protocol JSON cần `schedules` (schedule_id/scenario_id/seed/split=test/schedule_sha256), `order_seed`; có thể thêm `faults` với fault_id F01–F12, schedule_id và seeds. Khi execute, `launcher` là mảng argv, hỗ trợ `{run_id}`, `{run_dir}`, `{method_id}`, `{schedule_id}`, `{fault_id}`, `{fault_seed}`; `run_timeout_s` là giới hạn mỗi run. Launcher phải thực thi/reset hook thật và lưu fault trace. Không sửa raw log để giả lập fault.

```bash
python -m testing.scripts.run_benchmarks protocol.json run-order.json
python -m testing.scripts.run_benchmarks protocol.json results/benchmark --execute
python -m testing.scripts.validate_results results/benchmark/RUN_ID --packet-deadline-s 0.5
```

Deadline `0.5` ở lệnh cuối chỉ là ví dụ tham số; phải thay bằng giá trị cohort deadline đã khóa trong protocol. Validator đọc `manifest.json` và `raw/` gồm sent_h*.csv, recvpkts_h*.csv và link_samples.jsonl; tính lại unique receive/loss/goodput, MLU/coverage và SHA raw. Packet log mới ghi cả `received_bytes`; log cũ thiếu byte evidence không được suy diễn goodput. `paired_differences` trong validate_results.py ghép theo schedule, báo n/missing và bootstrap CI; không coi các giây trong cùng schedule là mẫu độc lập.

Mỗi launcher return code và run lỗi được giữ trong execution.json. `COMPLETED` chỉ có nghĩa process đã thoát 0, chưa đồng nghĩa VALID metric hoặc PASS_SYSTEM. Chỉ đóng CF-23/CF-39/CF-46 sau pilot live, fault trace và xác nhận người phụ trách; không dùng kết quả unit test để tự ký các gate này.

## Runner preparation — baseline 30/11/2026

Baseline nguồn `4aca4e3`, hồ sơ QA đã merge vào main `69bf483`. Không coi mẫu `configs/experiments/runner_manifest.json` ngày 10/11 là một run mới. Xem [baseline review](reports/2026_11_30/baseline_review.md), [preflight report](reports/2026_11_30/preflight_report.json). **CHANGES_REQUIRED** mặc dù hồ sơ G1 controlled contract có evidence PASS. G2 PREPARATION_ONLY; các lệnh dưới đây chỉ chuẩn bị, không cấp phép chạy.

### Cấu trúc và trách nhiệm

| Đường dẫn | Nội dung |
|---|---|
| `integration/orchestration/context.py` | Adapter RunCreate/READY, oracle M4 |
| `integration/orchestration/runner.py` | Điều phối vòng kín trên process đã launch, readiness và audit |
| `integration/orchestration/run_manifest.py` | Tạo plan, validate seed/schedule/hash, bind origin UTC và kiểm cặp H1/H5 |
| `integration/orchestration/network_delivery.py` | Gate mode, release URL/telemetry URL, role key môi trường, options process; không launch |
| `integration/orchestration/preflight.py` | Audit môi trường, dependencies, catalog, model bytes, profile, role env; optional read-only API readiness |
| `integration/tests/test_runner_preparation.py` | Unit contract offline, không mock bằng chứng live |
| `integration/orchestration/reports/2026_11_30/` | Rà soát baseline, pin review, preflight, test log, manifest synthetic |
| `configs/experiments/runtime.yaml` | H1 deployment profile mặc định |
| `testing/baselines/2026_11_30/experimental/` | H5 candidate profile (không thay H1) |
| `experiments/runs/<run_id>/` | Run workspace riêng: manifest.plan.json, runtime.yaml, manifest.json khi có origin, preflight.json, raw/, state/; không track raw/secret/log lớn |

Không tạo thêm package Runner ở root hoặc di chuyển fixtures/tests của module khác. Baseline QA frozen giữ nguyên. Runner delta sửa parser readiness nested theo actual producer; hotfix SDN chưa merge và script SDN standalone vẫn cần owner xác nhận.

### Run Manifest

Manifest plan sinh `run_id` duy nhất, ghi rõ `git_commit` checkout và `baseline_commit` kỹ thuật, `schedule_id`, `scenario_id`, seed/split/parent family (chưa locked), schedule SHA256 bytes và đủ 48×420 dòng của schedule. Chỉ dùng CSV trích xuất từ demand_plan.zip thật; không đổi nhãn seed/split, không đưa demand plan vào ML online M1–M3. H5 candidate giới hạn M3 cho thí nghiệm model. M0 static; M1 persistence; M2 moving average; M3 RF; M4 oracle và cùng schedule test split, chỉ oracle truy cập trước demand.

Run `config_hash` tính bằng Network `compute_config_hash` (raw 64-hex, chuẩn hóa CRLF→LF cho config files, canonical static manifest) trên đầy đủ network catalog/config, deployment YAML, optimization YAML, runtime YAML riêng theo run và immutable launch spec. ID run được pin trong `execution_identity` để riêng hash per-run. Schedule SHA-256 và seed/split/family ràng buộc launch plan; model SHA-256 và ML config hash độc lập; optimizer namespace theo loader `sha256:<hex>`, không truyền thay run config_hash. Không có secret trong các tệp.

Hai bước là cần thiết: config_hash cố định **trước bootstrap SDN**. `manifest.plan.json` có origin null, không được register/launch. Launcher cấp run_started_at_utc thực và traffic_started_at_utc UTC đã chọn cho start barrier; measurement_started_at_utc = traffic origin + 60s. Bind sang `manifest.json` độc quyền (không ghi đè); hash giữ nguyên. Không khởi chạy với origin mẫu/cũ. Launcher phải đồng bộ clock, chọn origin thực đủ thời gian đăng ký run, khởi tạo topology, receiver/sender, collector; đo thực tế độ lệch launch. Origin đã bind chưa phải traffic đã chạy. Runner mapper đăng ký RunCreate từ manifest đã bind, giữ nguyên hash.

### Chuẩn bị trên checkout đã review

Tại repo root, Python 3.11 đúng ML lock và các venv riêng cho Data/SDN theo runbook. Trích xuất CSV từ `network/traffic_schedules/demand_plan.zip` vào repo dưới `experiments/scenarios/`; chọn schedule_id và seed thật từ CSV. Không dùng sample synthetic như run thật. Với biến shell `SCHEDULE_CSV`, `SCHEDULE_ID`, `SEED` đã chọn:

```bash
python -m unittest -v integration.tests.test_runner_preparation
python -m integration.orchestration.run_manifest plan \
  --profile H1 --method-id M3 --execution-mode dry-run --data-mode live \
  --schedule-file "$SCHEDULE_CSV" --schedule-id "$SCHEDULE_ID" --seed "$SEED"
```

Kết quả in run_id/config_hash và tạo manifest.plan.json + runtime.yaml riêng. H5 thêm `--profile H5`, cùng schedule/seed, M3, mode; `pair-check <H1-plan> <H5-plan>` xác nhận same schedule/seed/family/topology, phase/timing và endpoints, separate ID/hashes. Pair ID không phải bằng chứng runtime/benchmark. Khi owner duyệt, thực nghiệm ghép cặp dùng cùng network conditions, reset topology/routes/durable state từng run, cùng traffic trace/seed, version artifact pin, thứ tự chạy cân bằng/cố định bằng order_seed đã khóa. H1 48 forecast rows/tick; H5 240, G0 mean final, không calibration lần hai. Đo latency, tỷ lệ skip, coverage và MLU/loss/goodput từ raw theo protocol QA, báo N/A khi thiếu. Seed family, protocol, SLA, paired benchmark và H5 chưa phê duyệt.

```bash
# Tạo plan integration (chỉ chuẩn bị), khi đã có địa chỉ môi trường thực:
python -m integration.orchestration.run_manifest plan \
  --profile H1 --method-id M3 --execution-mode integration --data-mode live \
  --schedule-file "$SCHEDULE_CSV" --schedule-id "$SCHEDULE_ID" --seed "$SEED" \
  --data-base-url "$DATA_BASE_URL" --sdn-base-url "$SDN_BASE_URL" \
  --release-url "$DATA_BASE_URL/v1/network/demand" \
  --telemetry-url "$DATA_BASE_URL/v1/sdn/links"

# Ghi preflight riêng theo run_id, không ghi đè nếu đã có.
python -m integration.orchestration.preflight --manifest "$RUN_DIR/manifest.plan.json" \
  --stage prelaunch --output "$RUN_DIR/preflight.json"
```

Tùy chọn `--check-api` chỉ dùng khi đã có phép kiểm tra API đích và mode integration. Prelaunch kiểm Data `/health/ready` (migrations 001–004). Postregistration dùng manifest.json và GET run/topology theo role + SDN /health đúng run/config_version/topology_version/hash, 6 switches/48 VERIFIED, durable, không reconcile/in-flight, sync eligible. Role env yêu cầu DATA_API_KEY, SDN_RUNNER_KEY, SDN_READER_KEY, SDN_ML_KEY, SDN_OPTIMIZATION_KEY, SDN_NORTHBOUND_TOKEN; launcher SDN dùng SDN_DATA_API_KEY/SDN_CONFIG_HASH và strict profile riêng. Không đưa key lên dòng lệnh hoặc report.

CLI preflight **exit 2** vì gate hiện tại chưa authorise launch, kể cả config checks PASS; kiểm file report để biết từng expected/actual/status. `--stage audit` không cần plan, không gửi HTTP. Không suy diễn Data health/read topology thành ACK producer delivery. SDN baseline health không truyền config_hash, cần chứng minh qua launch env và snapshot. Offline không có delivery URLs/key; dry-run không launch. `prepare_network_delivery` phải được gọi trước mọi tiến trình native producer; caller dùng options/env trả về, không log env. Runner hiện điều phối process đã được launch; **native launcher chưa có, không chạy --execute** trước khi QA mở gate và launcher/data delivery được xác minh.

Khi có native launcher và QA cho phép, launcher bind origin bằng:
```bash
python -m integration.orchestration.run_manifest bind-origins "$RUN_DIR/manifest.plan.json" \
  --run-started-at-utc "$ACTUAL_RUN_START_UTC" --traffic-started-at-utc "$ACTUAL_TRAFFIC_ORIGIN_UTC"
```
Sử dụng profile `$RUN_DIR/runtime.yaml` với manifest đã bind; không ghi đè và không dùng profile mẫu H1 cho H5. Sau đó điều kiện postregistration phải được kiểm trước mở control ticks. Bước native launch, ACK+SQL, calibration, timing/recovery và TC-I06 nằm ngoài kết quả offline 30/11.
