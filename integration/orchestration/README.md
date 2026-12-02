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

Launcher chịu trách nhiệm khởi động Data, controller, Mininet, 8 receiver, 8 sender và collector; cấp `run_started_at_utc` và `traffic_started_at_utc` thực vào bản manifest riêng. File mẫu `configs/experiments/runner_manifest.json` không phải một lần chạy mới. Launcher đăng ký run trước traffic; Runner xác nhận replay idempotent; endpoint Data `GET /v1/runs/{run_id}/topology` phải đọc được catalog đã nạp. Controller readiness phải xác nhận 6 switch, 48 flow VERIFIED và Data sync gate.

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
| `integration/orchestration/network_delivery.py` | Gate mode, release URL/telemetry URL, role key môi trường; Launcher sử dụng options thực tế |
| `integration/orchestration/launcher.py` | Native launcher: quản lý readiness, process, run lifecycle, shutdown, ACK/read-back |
| `integration/orchestration/mininet_worker.py` | Native topology từ bundle, 8 receiver + 8 sender theo barrier UTC |
| `integration/orchestration/launch_checks.py` | Kiểm tra run/topology, SDN/routing và READY |
| `integration/orchestration/readback.py` | PostgreSQL read-only, replay cùng payload và đối chiếu DecisionBatch/ApplyResult |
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

CLI preflight **exit 2** vì gate hiện tại chưa authorise launch, kể cả config checks PASS; kiểm file report để biết từng expected/actual/status. `--stage audit` không cần plan, không gửi HTTP. Không suy diễn Data health/read topology thành ACK producer delivery. SDN baseline health không truyền config_hash, cần chứng minh qua launch env và snapshot. Offline không có delivery URLs/key; dry-run không launch. `prepare_network_delivery` phải được gọi trước mọi tiến trình native producer; caller dùng options/env trả về, không log env. Runner điều phối vòng kín; native Launcher đã có mã thực thi riêng (xem phần cuối). **Không chạy --execute** trước khi QA mở gate và môi trường được xác minh.

CLI bind thủ công chỉ dành cho kiểm tra adapter với process đã được chuẩn bị riêng; native Launcher tự bind origin khi có phê duyệt:
```bash
python -m integration.orchestration.run_manifest bind-origins "$RUN_DIR/manifest.plan.json" \
  --run-started-at-utc "$ACTUAL_RUN_START_UTC" --traffic-started-at-utc "$ACTUAL_TRAFFIC_ORIGIN_UTC"
```
Sử dụng profile `$RUN_DIR/runtime.yaml` với manifest đã bind; không ghi đè và không dùng profile mẫu H1 cho H5. Sau đó điều kiện postregistration phải được kiểm trước mở control ticks. Bước native launch, ACK+SQL, calibration, timing/recovery và TC-I06 nằm ngoài kết quả offline 30/11.


## Native Launcher — 01/12/2026

**Phạm vi:** checkout candidate mới, không sửa hợp đồng IF-01–IF-15, không cập nhật hồ sơ QA frozen.
Mã Launcher không thay thế formal owner sign-off hoặc G2/G3/G4. Không coi unit test, ACK replay, hoặc run status `ok` là PASS_SYSTEM.

### Luồng thực hiện

1. Kiểm plan/hash/seed/profile L30/H1 (mặc định) hoặc L30/H5 M3 experimental, bytes model,
   lock dependencies, source checkout và approval đúng run ID/config hash.
2. Kiểm Network delivery **trước mọi** tiến trình; cấu hình endpoint cùng Data origin; key từ env.
   Kiểm PostgreSQL read-only migrations 001–004, topology và schedule đã import. Không reset DB.
3. Bind UTC start/traffic/measurement; Data API khởi động và chờ /health/ready.
   POST /v1/runs -> inserted=1; GET run/topology; POST lại đúng payload -> inserted=0.
4. SDN Controller strict data_v1 + durable per-run outbox/idempotency, Mininet từ topology bundle;
   probe GET topology bằng NETWORK key tại từng namespace h1–h8.
   Sau khi SDN lắp rule S0, Mininet gửi ICMP qua 48 flow canonical trước traffic origin và ghi
   `state/s0_probes.json`. Kiểm 6 switch, 48 route VERIFIED, initial paths, sync gate và state
   version trong SQL trước khi mở barrier cho producer.
5. Khởi động đủ 8 receiver (packet log), 8 sender và telemetry collector;
   barrier trước traffic origin; không đưa key qua argv hoặc manifest.
6. Runner closed-loop: history chỉ sau L30; Forecast READY đúng 48×H/coverage;
   DecisionBatch có ACK hợp lệ trước apply; snapshot config/topology hash kiểm thực tế.
7. Hết measurement/drain, đợi producer kết thúc; chạy correlator, kiểm outbox/pending apply.
   Read-back demand/telemetry/traffic bằng PostgreSQL và replay một payload thật mỗi loại -> inserted=0,
   đọc lại toàn bộ không thay đổi. Với DecisionBatch: đối chiếu ACK journal, READY snapshot,
   48 dòng kết quả, actual path và published state version; batch đổi tuyến đối chiếu thêm SDN
   GET /apply-status. No-op phải giữ version và KEPT. Nếu không có batch, ghi NOT_OBSERVED.
8. PATCH status, GET status, PATCH cùng status -> updated=0; shutdown chỉ process và bridge
   do Launcher tạo, giữ raw, audit, outboxes, model identity và journal để phục hồi.

### Môi trường và giới hạn

- Dedicated Ubuntu/Mininet/OVS lab, Python 3.11 cho Runner; Data và SDN venv riêng theo README.
  Cần `ping` từ `iputils-ping` cho probe S0.
  Network dùng system Python có Mininet và PyYAML. Cần quyền root trong VM chuyên biệt.
- Chỉ hỗ trợ native integration một máy; route quản trị Data là một bridge Linux **ngoài OVS fabric**
  với veth riêng cho 8 host, không thêm default route, không đo vào 32 directed link.
  Data URL phải là địa chỉ RFC1918 đầu tiên của /28 chưa được sử dụng, ví dụ
  `http://172.31.240.1:8000`; không dùng 127.0.0.1 cho sender trong namespace.
  SDN northbound bắt buộc loopback `http://127.0.0.1:18080`; OpenFlow port 6633.
  Kiểm bridge/trùng route trước launch; không dùng `mn -c` hoặc giết process ngoài run.
- Đã import topology/schedule và chạy migrations 001–004 trên PostgreSQL thử nghiệm riêng trước launch.
  Đặt `SDN_DATABASE_URL` cho Data, `SDN_QA_READBACK_DATABASE_URL` cho tài khoản SELECT-only trên cùng DB.
  Các role key: DATA_API_KEY, SDN_RUNNER_KEY, SDN_READER_KEY, SDN_ML_KEY,
  SDN_OPTIMIZATION_KEY, SDN_SDN_KEY, SDN_NORTHBOUND_TOKEN. Không lưu secret vào file.
  Launcher map DATA_API_KEY -> SDN_NETWORK_KEY của Data và SDN_SDN_KEY -> SDN_DATA_API_KEY của SDN.
- Kiểm tra log thực tế để đánh giá timing, calibration, delivery coverage và G2–G4.
  Producer HTTP ACK gốc vẫn theo implementation hiện hành; replay strict ACK 0 và SQL exact-match
  là bằng chứng độc lập về lưu trữ/idempotency, không giả lập ACK hoặc che lỗi.
  Thiếu journal, sai body, read-back thiếu, pending delivery/apply, readiness sai hoặc startup trễ
  đều không được công nhận thành công. Recovery không tự reset run đã tồn tại.
- Không native launch với offline/dry-run. CLI mặc định chỉ kiểm plan/config, không HTTP hoặc process.
  H5 không tự nâng thành mặc định, không tự mở TC-I06.

Chuẩn bị plan (chỉ sau khi đã commit code checkout, chọn schedule thật đã nạp DB, chọn subnet lab chưa dùng):

```bash
DATA_BASE_URL=http://172.31.240.1:8000
SDN_BASE_URL=http://127.0.0.1:18080
python -m integration.orchestration.run_manifest plan \
  --profile H1 --method-id M3 --execution-mode integration --data-mode live \
  --schedule-file "$SCHEDULE_CSV" --schedule-id "$SCHEDULE_ID" --seed "$SEED" \
  --data-base-url "$DATA_BASE_URL" --sdn-base-url "$SDN_BASE_URL" \
  --release-url "$DATA_BASE_URL/v1/network/demand" \
  --telemetry-url "$DATA_BASE_URL/v1/sdn/links"
python -m integration.orchestration.launcher "$RUN_DIR/manifest.plan.json"
python -m unittest -v integration.tests.test_runner_preparation integration.tests.test_launcher
```

**Chỉ sau khi có văn bản QA/owner phê duyệt chạy trên exact checkout:** đặt approval JSON riêng
với `gate=G2_PILOT_AUTHORIZED`, `git_commit`, `run_id`, `config_hash`, `profile` khớp plan,
và `approval_ref` là mã/link approval thực tế. Đây là kiểm ràng buộc metadata, không phải
hệ thống chữ ký; operator chịu trách nhiệm xác nhận hồ sơ phê duyệt. Không tự tạo approval để bỏ gate.
H5 cần phê duyệt scope experimental rõ ràng. Với quyền chạy native đã được cấp:

```bash
python -m integration.orchestration.launcher "$RUN_DIR/manifest.plan.json" \
  --execute --approval-file "$QA_APPROVAL_FILE" \
  --data-python .venv-data/bin/python \
  --sdn-manager .venv-sdn/bin/osken-manager \
  --network-python /usr/bin/python3 --startup-lead-s 90
```

Cấu hình startup lead chỉ chọn start barrier thực tế; không đổi warm-up, H, deadline hoặc
ngưỡng acceptance. Nếu không kịp barrier, sinh run ID mới sau khi reconcile run lỗi.
Output: `manifest.json`, `launcher_evidence.json`, `raw/`, `state/*.log`,
`state/decision-acks.jsonl`, SDN outbox, SQLite audit và pending-apply journal.
Endpoint 2xx, process exit 0, hoặc metadata trạng thái `ok` không thay bằng chứng chất lượng
và formal sign-off.

## Lifecycle, control journal và recovery — delta 02/12/2026

Delta Runner ban đầu được triển khai trên `8faa0a7357c081b011e90ca5601cc44b9c90709e` (PR #16), sau đó áp dụng lại không conflict và kiểm thử trên candidate `297f4436bd9c110ea2074cdf7af604b8a8e6844c` (PR #18). Không sửa IF-01–IF-15, C01–C16, D-01–D-08, baseline frozen, model, topology, wire hoặc cấu hình timing. H1 vẫn là phạm vi bắt buộc; H5 experimental. Không mở live gate bằng unit test.

### Lifecycle và tick ledger

| Pha | Mốc UTC / điều kiện | Hành vi |
|---|---|---|
| INITIALIZATION | run_started_at_utc | Launcher kiểm tra authorization, database, readiness, initial routing và producer barrier; Runner kiểm tra registration/read-back và SDN health. |
| WARM_UP | traffic_started_at_utc | Chờ measurement origin; không phát snapshot hoặc decision. |
| MEASUREMENT | measurement_started_at_utc | Cutoff nguyên, chỉ xét `0 <= cutoff <= measurement_s - H`; cutoff < L giữ status SKIPPED_WARMUP (thiếu history trong measurement, không phải warm-up vật lý). Không bù tick đã qua hoặc padding. |
| DRAIN | measurement origin + measurement_s | Không phát tick mới; đợi thời gian drain vật lý, producer/correlator theo launcher, rồi kiểm pending apply, decision, ML receipt, audit, Network outbox và SDN sync/reconcile gate. |
| FINALIZATION | hết physical drain | Native read-back Network/Control trước khi chốt ok; ghi terminal intent, flush audit, PATCH status có ACK và GET read-back. Không thay terminal intent nếu mất ACK. |

Mỗi planned cutoff có đúng một outcome trong `audit.sqlite3`. Tick đang dở có checkpoint progress; nếu được gặp lại, ghi SKIPPED_INTERRUPTED, không tái phát control. Tick trễ ghi SKIPPED_LATE; H5 không tạo control tick ngoài target horizon (4 bin cuối không đủ H, ghi số lượng riêng trong execution status). Tick error/deadline/backpressure/in-flight được ghi độc lập với kết quả gửi event. Event ID ổn định theo run và ledger; gửi lại event chỉ dùng payload đã freeze. Tick đã có outcome không bị đổi thành lỗi khác vì audit ACK thất bại.

Chuỗi điều phối: Routing gate → Snapshot → Data snapshot read-back → Forecast → Data Forecast READY (đủ 48×H và nội dung khớp) → routing gate/version recheck → telemetry → G0 Decision → Decision ACK → SDN Apply/Verify → Data ApplyResult read-back. M0 không gọi ML/apply; M4 giữ oracle riêng. Snapshot invalid/READY mismatch/routing change không dẫn tới apply. Audit dùng run_id, cutoff/tick_id và correlation_id `run_id:cutoff`, snapshot_id, forecast_batch_id, decision_batch_id; stage trace có duration chỉ đo công việc Runner quan sát. Thời gian server-side bên trong request vẫn cần evidence của module.

### Timeout, retry và recovery

- Giữ timeout theo runtime manifest: HTTP 0,2 s; snapshot wait 0,2 s; forecast 300 ms; apply max polls 2; drain 10 s; không đổi deadline 200 ms của G0 hoặc freshness, H, hold-down. Deadline tuyệt đối của tick là measurement origin + cutoff + H; kiểm trước từng stage và ngay trước Decision/Apply POST. SDN tiếp tục thực thi guard của module. Socket timeout không phải hard real-time cancellation; công việc đã gửi có thể chưa kết thúc khi client timeout.
- Snapshot read-back 404 được poll trong budget; không re-POST snapshot theo cutoff trễ. Không retry mù POST forecast/decision/apply. ML receipt chỉ đánh dấu ACK hợp lệ trước khi ML checkpoint; forecast chưa gửi vì hết hạn không phải pending delivery.
- Decision được freeze trước POST. ACK không rõ kết quả: đọc lại đúng run/batch ID; chỉ replay nếu nội dung canonical trùng batch đã commit và yêu cầu ACK inserted=0. Apply journal giữ nguyên batch ID/payload và poll status; không gửi lại apply, không sinh batch thay thế khi pending. Nếu Data trả rejection xác định 400/409/422, chỉ bỏ blocking sau GET 404 xác nhận chưa đăng ký; nếu payload xung đột giữ pending. Nếu Decision đã commit nhưng apply chưa gửi/không resolve, giữ pending để QA/SDN reconcile; không tự tạo ApplyResult hoặc sửa routing.
- ML event, Runner event retry nguyên payload/ID; forecast mất ACK chỉ replay nếu READY read-back xác nhận nội dung đã commit. Forecast chưa rõ kết quả giữ pending; không dùng forecast mới tại drain.
- Drain là retry có giới hạn bằng monotonic clock giữa các request. Nếu còn pending hoặc output thiếu, không finalize ok. Run status `ok` chỉ là kết quả orchestration/read-back, không phải SLA hay PASS_SYSTEM.

### Artifact và cách xử lý run bị gián đoạn

Các artifact thuộc cùng run state đã pin bởi manifest, không ghi key/DSN/secret vào checkpoint:

| Artifact | Nội dung |
|---|---|
| state/<SHA256(run_id)>/audit.sqlite3 | Event outbox ACK, tick progress và outcome, terminal intent immutable |
| state/<SHA256(run_id)>/decisions.sqlite3 | Canonical Decision freeze, ACK, rejection, ApplyResult read-back |
| state/<SHA256(run_id)>/pending-apply.json | Journal G0 chưa resolve, giữ nguyên nếu chưa có terminal response |
| state/<SHA256(run_id)>/ml.sqlite3, ml-receipts.sqlite3 | ML replay và receipt của POST thực sự đã thử |
| state/<SHA256(run_id)>/execution_status.json | Phase, exact run identity/hash/origins, tick coverage/counts, pending IDs, intended/confirmed terminal status, pass_system=false |
| state/decision-acks.jsonl, launcher_evidence.json | ACK thực tế xuất từ journal; SQL/native read-back và trạng thái launcher |

Không chạy launcher lần hai cho cùng run ID. Không xóa journal. Với checkout, manifest, profile, environment và các endpoint của **chính run cũ** đã được owner/QA xác nhận vẫn có thể truy cập, dùng:

```bash
python -m integration.orchestration.runner "$RUN_DIR/manifest.json" \
  --profile "$RUN_DIR/runtime.yaml" --reconcile-pending
python -m integration.orchestration.runner "$RUN_DIR/manifest.json" \
  --profile "$RUN_DIR/runtime.yaml" --recover-finalization
```

`--reconcile-pending` chỉ poll/reconcile và retry immutable event/ACK, ghi trạng thái DRAINED/UNRESOLVED; không chạy traffic/tick mới, không đổi terminal Data status và không nâng failed thành ok. `--recover-finalization` chỉ dùng khi `FINALIZATION_PENDING`, xác minh manifest và replay đúng terminal intent cũ. Run bị ngắt trước khi có terminal intent cần QA xử lý orphan theo evidence; không resume tự động. Native launcher đã dừng service/OVS thì owner phải khôi phục môi trường phù hợp trước khi có thể reconcile. Không suy diễn DRAINED thành PASS_LIVE.
