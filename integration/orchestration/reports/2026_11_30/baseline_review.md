# Xác nhận kỹ thuật baseline Runner — 30/11/2026

- Module: Runner/Integration Orchestration.
- Người xác nhận: đầu mối Runner `ndtchumoa` theo sổ quyết định QA; chưa có chữ ký cá nhân hoặc owner approval. Đây là rà soát kỹ thuật để owner xác nhận.
- Checkout nguồn: `4aca4e3dce888f56c961f56b2d3ff697fbb56103`. Hồ sơ QA `1f8f6f0` đã merge qua PR #11 vào main `69bf4830568d56496322d0fe5b687b05b004e1f2`; 97/97 source pins khớp blob SHA và kích thước trên cả checkout nguồn và main sau merge.
- Các mã C/CF đã rà soát: C06, C10, C13 (chính); C01/C02/C03/C04/C05/C07/C11/C14/C15/C16 (phụ thuộc); CF-06/07/08/14/22/23/27, CF-16/18/39/40/41/43/46 (liên module).
- Các giao diện đã xác nhận phạm vi hợp đồng: IF-01–IF-15, trực tiếp IF-01/02/10/12/14/15 theo signoff_records.json. Các IF còn lại là trách nhiệm điều phối/giám sát, không thay xác nhận producer/consumer.
- Kết luận: **CHANGES_REQUIRED** đối với checkout gốc trong phạm vi Runner; thống nhất hợp đồng chuẩn về ID/hash/origin/wire. Sai tên trường health CF-27 phải sửa trước launch; D-01/D-02/D-08 chưa formal lock. Kết quả này không phải nghiệm thu module hoặc toàn hệ thống.
- Các điểm chưa thống nhất: native launcher, Data endpoint/role env của môi trường đích, ACK/read-back, live port mapping/calibration, H1 timing và skip/recovery, family independence, H5 experimental/TC-I06. Không đưa hotfix SDN `008587c` chưa merge vào baseline, không tự thay đổi gate.
- Bằng chứng: [pin review](source_pin_review.json), [preflight](preflight_report.json), [unit tests](unit_tests.log), [Run Manifest synthetic](run_manifest_example.json), [baseline QA](../../../../testing/baselines/2026_11_30/README.md), [CI 46281652583](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46281652583).

## Ma trận IF-01–IF-15

| IF | Trách nhiệm Runner và hợp đồng | Kết luận tại baseline |
|---|---|---|
| IF-01 | Register trước traffic với RunCreate, origin thực, ACK insert/replay và status terminal | Đồng nhất schema; launcher/SQL live chưa kiểm |
| IF-02 | Catalog v1.0, raw 64-hex topo hash, mapping đúng RunCreate | Hash recompute và CSV cross-check PASS; OVS mapping chưa xác minh |
| IF-03 | Sender có release URL, role NETWORK, stable ID, ACK/replay | Hợp đồng rõ; native launch/delivery pending D-01 |
| IF-04 | Correlate traffic trong drain; giữ outbox chưa ACK | Hợp đồng rõ; live raw/SQL pending |
| IF-05 | Collector có telemetry URL; 24 measured link, 16 fabric; missing không zero | Hợp đồng rõ; live ACK/mapping pending |
| IF-06 | SDN demand history causal; cutoff/as_of, không đọc tương lai | Đồng nhất kiểm soát; TC-I02 CI lịch sử |
| IF-07 | SDN gửi 48 routes/version; VERIFIED trước apply result | Đồng nhất; live SDN owner pending |
| IF-08 | Snapshot v1.4 nested, 48×L=1440, VALID; origin, state, content hash | Đồng nhất; live và hash của launch context pending |
| IF-09 | ML READY 48×H, 7 trường, H1=48/H5=240 | Đồng nhất; TC-M05 local reported, TC-I06 NOT_RUN |
| IF-10 | G0 đọc READY qua Runner, bind run/snapshot/hash/H/deadline, H final mean | Đồng nhất code contract; H5 experimental/latency pending |
| IF-11 | Decision 48 trước apply; tick/order/version/deadline | Đồng nhất CI contract; live pending |
| IF-12 | SDN health/routing/snapshots/apply/poll/reconcile; changed-only và version | **CHANGES_REQUIRED CF-27:** actual health keys khác evaluator |
| IF-13 | SDN ApplyResult 48; verified routing publish trước kết quả | Đồng nhất CI controlled; OVS live pending |
| IF-14 | Audit bền vững, ACK/idempotency; khóa apply pending, drain | Đồng nhất design; terminal recovery thực tế pending |
| IF-15 | Raw store manifest/execution/log hashes, paired protocol, quality flags | Chuẩn run-specific raw/state; protocol & benchmark chưa khóa |

## Quyết định C/CF/D

| ID | Kết luận kỹ thuật | Phần chưa chốt / bằng chứng |
|---|---|---|
| C06 | UTC origin launcher; measurement = traffic + 60s; traffic bin 160 = measurement 100 | TC-I03 CI; run thật chưa có origin |
| C10 | Δ1, warmup60, measurement360, drain10 development, L30 cutoff ≥30, skip thiếu history | seed template train 1–10/validation 11–15/test 16–20 chưa khóa; family independence + benchmark registry D-04 |
| C13 | Role env, deadlines, no parallel unresolved batch; durable outbox/audit | pilot retry, expiry, latency/ACK recovery D-01/D-02 |
| CF-06/07 | Run config_hash raw SHA-256 khác network/optimizer/ML/model; mapper RunCreate | Manifest plan + validation; model bytes chưa có trong môi trường rà soát |
| CF-08/14 | ClosedLoopRunner/READY binding đã có | TC-I01 thực tế NOT_RUN |
| CF-22/23 | First cutoff 30 measurement; skip/deadline và không fallback | D-02 chưa owner lock/SLA |
| CF-27 | `sdn/adapters/http_control_api.py:_handle_health` trả `sdn_readiness.connected_switch_count`, `verified_flow_count`. `sdn/scripts/preflight_and_launch_v14.py:evaluate_sdn_readiness_payload` đọc `connected_switches`, `verified_flow_groups`; baseline Runner gọi evaluator này. Healthy payload có thể bị đọc thành 0/0. | Runner delta dùng đúng nested fields, unit tests kiểm schema thật/dữ liệu thiếu. SDN owner cần thống nhất script launcher/hotfix và chạy regression/live. |
| CF-16/18 | Durable audit/journal và replay | Bằng chứng CI lịch sử; native retention/recovery chưa xác nhận |
| CF-39/40/41/43/46 | Full loop/fault, benchmark executor, tài liệu/gate, môi trường, owner lock | Không coi unit PASS là live, chưa benchmark |
| D-01 | Ưu tiên cùng origin Data, đúng hai endpoint, role NETWORK env; mode explicit; ACK và drain/retry terminal | Cùng-origin là đề xuất fail-closed theo hợp đồng một DATA_HOST/PORT; nếu cần khác origin phải chốt lại. Native producer launcher chưa tích hợp gate |
| D-02 | `wait_for_measurement_history` + `skip`; H1 không đổi horizon để che latency; kiểm hash/state/deadline | Profile timeout .2s/.2s/300ms, max polls 2, drain timeout 10s là development, chưa SLA |
| D-08 | H1 default (M0–M4 theo hợp đồng); H5 experimental M3 trong bản chuẩn bị, L30/H5/Δ1, 240 rows, mean 5 final, không epsilon lần hai | Phép đối chứng cùng schedule/seed/parent family/infra/method, riêng run ID/config/model/ML/optimizer hash. H5 POSTGRES TC-I06 NOT_RUN + owner signoff pending |

## Phạm vi bằng chứng mới

Rà soát mã nguồn qua GitHub, chạy offline 14 unit cases với synthetic 48×420 rows, không dùng schedule Network thật. Topology hash recomputed và CSV crosscheck, ML config bytes SHA256 H1/H5 xác minh. Python 3.12.14 ở môi trường rà soát, thiếu model.joblib lớn và demand_plan.zip (chỉ có metadata pin từ GitHub), Mininet/OVS, một số package đúng lock; không có DB/API/controller của môi trường đích. Không chạy regression đầy đủ trên checkout repo, model inference, native launch hay live HTTP. Existing CI (302+19+3) thuộc baseline trước delta, không cộng 14 vào CI.

Baseline gốc giữ nguyên. Runner candidate delta cần owner review, CI và QA xác nhận; kết luận G1 evidence pass/signoff pending, G2 preparation only, PASS_SYSTEM=false. H5 không thay H1 mặc định.
