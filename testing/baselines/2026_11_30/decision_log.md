# Sổ quyết định và xung đột tích hợp
**Baseline kỹ thuật:** `main@4aca4e3dce888f56c961f56b2d3ff697fbb56103` — 30/11/2026. **Trạng thái:** TECHNICALLY_FROZEN; owner sign-off G1 PENDING, G2 PREPARATION_ONLY, PASS_SYSTEM=false. Nguồn phiên bản: [baseline_manifest.json](baseline_manifest.json).

## 1. Quy ước trạng thái
CODE_FIXED/TEST_FIXED = thay đổi nằm trong baseline hoặc suite đã chạy; CONTRACT_PASS = evidence CI đúng SHA; OWNER_PENDING = chưa có approval record; LIVE_PENDING/PILOT_REQUIRED = thiếu thực nghiệm. Không tự điền người/ký duyệt; owner dưới đây là vai trò và đầu mối tham chiếu từ sổ quyết định API, không phải người đã xác nhận.

**Lịch sử được bảo toàn:** `e9948d1` merge SDN v1.4 (d7b9bce); `a64916e` merge G0 (b3a85bb) và repair; `fa53213` ghi evidence và capture; `29b95149` fix frozen artifact portability. CI job 140936807608 pass, thay thế trạng thái local-only/CI chưa chạy trong báo cáo repair. Repo main đã chứa hai nhánh bàn giao; không merge lại.

## 2. C01–C16 / REQ-01–16

| Quyết định | Hợp đồng hiện hành / commit | Owner (đầu mối) | File/module / test | Status và phần cần chốt |
|---|---|---|---|---|
| C01 | Canonical ID topology v1.0/raw hash; a2d9768,d7b9bce,a64916e | Network (daylauyen2006-alt), SDN | topology_bundle, topology_registry; TC-N01 | CODE_FIXED; live ports pending |
| C02 | Forecast vector strict bins, H deploy1, mean H tại G0; baa4967/a64916e | Data/ML (VanNgHong,yenpth265-alt), G0 | selected.yaml, online_models, input_validator; TC-M01/I03 | CONTRACT_PASS; H1 latency pending |
| C03 | SDN reads demand history from Data, DB available_at, no future; a64916e | Data/SDN/ML | online_store, snapshot_creator; TC-I02 | CONTRACT_PASS; native live |
| C04 | Data Decision 48 before changed-only /apply, poll with run+batch; b3a85bb/a64916e | G0/SDN (dangtquang0509,PhamAn56) | serializer, apply_models; TC-I04/S03 | CONTRACT_PASS; live |
| C05 | ApplyResult 48 + verified routing first, events lossless; a64916e,004 | Data/SDN | management_api, data publisher; TC-I04/D06 | CONTRACT_PASS |
| C06 | UTC real origins, warm-up60; traffic160=measurement100; 003/a64916e | Data/Network/Runner | manifest_to_run, store; TC-I03 | CONTRACT_PASS; launcher origin live |
| C07 | Epsilon ML once, G0 mean final; frozen eps0; baa4967/a64916e | ML/G0 | selected.yaml, ml_contract/load_estimator; TC-M01/O02 | UNIT_PASS; no second epsilon |
| C08 | Trigger/MILP feasible verified, objective with change penalty; b3a85bb | G0 | milp, solution_validator; TC-O02 | UNIT_PASS; owner check formula/calibration |
| C09 | TH=.85,N3,h=.05,T_hold10,B4,lambda=.01; a64916e | G0/QA | optimization.yaml, trigger; TC-O02 | CODE_FIXED; pilot lock pending |
| C10 | Warm-up60, L30 cutoff≥30, seed split example; a64916e | QA/Network/ML/Runner (ndtchumoa) | runner/config, selected; TC-R02/E02 | owner tick/family/benchmark lock pending |
| C11 | 24 measured links; 16 fabric for MLU; unknown/reset/null; fe6ad50/a64916e | Network/SDN/Data/G0 | collector, validator; TC-D04/N03/E01 | CONTRACT_PASS; k_e & live calibration pending |
| C12 | canonical initial paths P1, static ARP, same-edge separate; a2d9768/d7b9bce | Network/SDN | topology/SDN app; TC-N01/S01 | historical S0, current live pending |
| C13 | Role keys, API deadlines, no overlapping pending, durable audit/replay; b3a85bb/a64916e | G0/SDN/Runner/Data | service_client, runner; TC-I04/S03/R03 | CONTRACT_PASS, pilot H1/retry pending |
| C14 | M0–M4 provider, oracle isolated, metrics raw/paired; a64916e | QA/all | run_benchmarks, validate_results; TC-E01/E02/E03 | UNIT_PASS; protocol/benchmark pending |
| C15 | READY completeness 48×H, int bins, same ID exact replay; 4d632b3/f812559/a64916e | Data/ML | online_store, 003; TC-I03/M01 | CONTRACT_PASS |
| C16 | VERIFIED actual state, UNKNOWN no path, version once/batch, sync gate; a64916e | SDN/Data/G0 | state_manager, management_api; TC-I04/I05/S02 | CONTRACT_PASS; live faults pending |

Formal confirmation on the new checkout: PENDING. SDN approval is recorded for checkout 9da1570; Data agreement is relayed; Network technical scope is not owner sign-off; ML/G0 requested changes; Runner not received. Owner review, date/time, chosen config/hash and evidence reference required. REQ numbering follows corresponding C number; prior draft v2 must not override current runtime wire.

## 3. CF repairs from integration findings

Source: `testing/reports/cf-repair-2026-11-28/cf-status.json` (29 items). File retained in reference/. The resolution text below separates code convergence/CI from live evidence.

| CF | Finding / owner | Source status at repair | Current QA disposition / test |
|---|---|---|---|
| CF-01 | Còn8file merge conflict G0–main/ML — Optimization | RESOLVED_LOCAL | MERGED_MAIN a64916e — TC-B01, regression 289 |
| CF-02 | SDN/G0 mới chưa được hội tụ vào main — QA | LOCAL_ONLY | MERGED_MAIN (not local-only): e9948d1/a64916e — TC-B01 |
| CF-03 | Merge trực tiếp G0–SDN có20modify/delete conflict — QA | RESOLVED_LOCAL | MERGED_MAIN a64916e; SDN retained — TC-B01 |
| CF-06 | run config_hash và optimizer parameter hash vẫn lẫn namespace — QA/Runner | CODE_FIXED | CODE_FIXED, binding hash — TC-R01/O01 |
| CF-07 | Thiếu mapper manifest Network → RunCreate/runtime context — QA/Runner | CODE_FIXED | CODE_FIXED mapper — TC-R01 |
| CF-08 | Runner đóng vòng vẫn chưa triển khai — QA/Runner | IMPLEMENTED_PENDING_LIVE | RUNNER_IMPLEMENTED; TC-I01 live still pending |
| CF-11 | Thiếu ID vẫn sinh run_default/snap_default — Optimization | CODE_FIXED | UNIT_PASS guards — TC-O01 |
| CF-12 | H1/Δ1 vẫn nhận window UTC5giây; fixture test dùng Δ10 — Optimization | CODE_FIXED | UNIT_PASS bounds — TC-O01/I03 |
| CF-14 | Data READY forecast chưa có bounds/origin/deadline cho planner — QA/Runner | CODE_FIXED | UNIT_PASS READY envelope — TC-O01 |
| CF-16 | Audit tick đã có code nhưng chưa có sink bền vững được cấu hình chung — Optimization | CODE_FIXED | UNIT_PASS durable audit — TC-R02/O03 |
| CF-18 | Journal có thể ghi đè batch chưa resolve; recovery chưa bắt buộc — Optimization | CODE_FIXED | UNIT_PASS recovery — TC-O03/S03 |
| CF-19 | G0 chưa nạp/verify selected.yaml như hợp đồng ML trên main — Optimization | CODE_FIXED | UNIT_PASS frozen artifact — TC-M01/O02 |
| CF-22 | Chốt lịch tick đầu và audit các tick thiếu lịch sử — QA/Runner | OWNER_CONFIRMATION_PENDING | OWNER_PENDING first cutoff L30 — TC-R02 |
| CF-23 | Chưa nghiệm thu H1/latency/timeout/fallback/replay sau expiry — QA/Runner | PILOT_REQUIRED | PILOT_REQUIRED H1, retention, latency — TC-I01 |
| CF-26 | M8: routing history/verification evidence còn CONTRACT_BLOCKED — Data | CODE_FIXED | CONTRACT_PASS events — TC-D06 |
| CF-28 | Test SDN–PostgreSQL vẫn có thể STALE và suite timeout — SDN | TEST_FIXED | CONTRACT_PASS SDN 3/3 CI — TC-I05 |
| CF-30 | Loss còn âm khi thiếu packet log/receive raw count vượt sent — Network | CODE_FIXED | UNIT_PASS overcount invalid — TC-E01 |
| CF-32 | Telemetry chưa write-ahead vào outbox trước HTTP — Network | CODE_FIXED | UNIT_PASS write-ahead — TC-D04/N03 |
| CF-35 | 4test snapshot/capture còn payload compact cũ — QA | TEST_FIXED | CONTRACT_PASS refreshed captures — TC-I02/I03/I04 |
| CF-36 | 2test telemetry còn trái coverage Data — QA | TEST_FIXED | CONTRACT_PASS 24 links + empty reject — TC-D04 |
| CF-37 | Test dùng clock thật/client–DB nên không ổn định theo tải — QA | TEST_FIXED | CONTRACT_PASS DB clock — TC-I02/I05 |
| CF-38 | CI chưa chạy main/PR và producer pins còn cũ — QA | CI_UPDATED_NOT_RUN_ON_GITHUB | CI_PASS exact SHA run 46131298984 — TC-B01 |
| CF-39 | Chưa có TC-I01/fault vòng kín trên baseline chung — QA | LIVE_EVIDENCE_REQUIRED | LIVE_EVIDENCE_REQUIRED TC-I01/F01–F12 |
| CF-40 | Benchmark executor/results validator vẫn0byte — QA | IMPLEMENTED_BENCHMARK_NOT_RUN | IMPLEMENTED; benchmark NOT_RUN — TC-E02/E03 |
| CF-41 | ID/warmup/gate trong tài liệu vẫn mâu thuẫn — QA | DOC_FIXED | DOC_FIXED canonical runtime — TC-I03/R01 |
| CF-43 | Profile môi trường/lệnh test chưa thống nhất cho triển khai — QA | RUNBOOK_ADDED_LINUX_LAUNCH_PENDING | ENV_RUNBOOK; target Linux launch pending — TC-N01/I01 |
| CF-44 | README G0 còn endpoint cũ và code fence chưa đóng — Optimization | DOC_FIXED | DOC_FIXED native /apply — TC-I04/S03 |
| CF-45 | Main/ML còn9file pyc đã track — Optimization | RESOLVED_LOCAL | MERGED_MAIN cleanup — TC-B01 |
| CF-46 | Sổ quyết định/calibration/deployment chưa cập nhật đầy đủ — QA | OWNER_CONFIRMATION_REQUIRED | OWNER_CONFIRMATION_REQUIRED/calibration — all gates |

Additional handoff items not in the 29 open-finding repair list:

| CF / item | Current disposition | Owner and evidence |
|---|---|---|
| CF-05 | topology v1.0 raw 64 hex = ec6c6969019b1c36744339fb54f0f608c95402ae972859b30710dc44b5dc3956; not legacy 1.0; port mapping false → live pending | Network/SDN; a2d9768,d7b9bce; TC-N01 |
| CF-20 | ML durable forecast/event replay introduced b903706; frozen portability 29b95149 | ML; TC-M01/M03, CI exact sha |
| CF-21 | L30 snapshot 1440 and 48 VERIFIED; native SDN PostgreSQL case passes | SDN/ML/Data; TC-I05 |
| CF-27 | strict SDN preflight profile with Data health/readiness, native runner launch pending | SDN/Runner; TC-R03 |
| CF-29/31/33 | Network telemetry/loss/config repairs fe6ad50; no live delivery proof | Network; TC-N03/E01 |
| Runner delivery preflight (R05/R06/R11) | external package based on baa4967; 18 PASS_UNIT, CLI config validation. Not in current main tree; incorporate in launcher, then verify actual ACK+DB. Explicit same-origin policy needs review if dev deployment separates endpoints. | Runner/Network/Data; TC-R03 |
| Baseline portability | model bytes config LF/platform consistent; 289 vs 288 tests due portability regression | ML; 29b95149, TC-M01 |

## 4. Open operational decisions
- D-01 (Runner/Network/Data): endpoint/host/port, role env injection, preflight placement, actual ACK and drain/retry terminal semantics. Evidence TC-R03/TC-N03.
- D-02 (Runner/ML/SDN/G0): L30 first tick and skip policy; measured H1 budget, timeout/fallback/expiry and reconciliation. Evidence TC-R02/I01.
- D-03 (Network/SDN/G0): live mapping, counter location, k_e/calibration, pacing/headroom/probe/queue; packet deadline and drain. Evidence TC-N01/N03/E01.
- D-04 (Network/ML/QA): seed family independence, split, benchmark scenario/repeat/order/boot/fault seeds. Evidence TC-E02.
- D-05 (All): TC-I01, real fault pilot F01–F12, final QA sign-off and benchmark unlock. Evidence TC-I01/E03.

Owner confirmation record required: decision ID, named role owner, approved contract, commit/config hash, UTC confirmed_at, evidence, signature/approval link, disposition. See signoff_records.json. Approval statuses are scoped to the checkout supplied; no inferred agreement from commit author.


## 5. Delta ngày 30/11 và trạng thái phê duyệt

| Item | Evidence | Disposition |
|---|---|---|
| CF-30 | 687de78, `_compute_cohort_loss`, regression CI | CODE_FIXED; Network owner/live pending |
| CF-32 | e946eef, write-ahead/recovery, regression CI | CODE_FIXED; Network owner/live ACK pending |
| CF-06, CF-11, CF-12, CF-16, CF-19, CF-44; C04/C07/C08/C13 | PR #9 / 16243e0; canonical fixture, strict SDN/Data validators, run hash separate, mandatory tick, bounded reasons, NO_TRIGGER evidence | REMEDIATION_MERGED_CI_PASS; G0 re-confirm |
| C02/C07/C15; CF-19/20/21 | PR #10 / 17442c63, H5 model and deployment artifact | H1 default; H5 experimental scope + TC-M05 local contract PASS reported; actual PostgreSQL verification and owner scope pending |
| CF-28/37 (test reliability) | 4aca4e3 UTC instants, CI 3/3 | PASS_CONTRACT; SDN delta re-confirm |
| D-01/D-03 (G2) | hotfix/sdn-g2-bootstrap-readiness@008587c, diverged, not in main | EXCLUDED_FROM_G1; review and merge/test separately; no sign-off inferred |

CI current: [46281652583](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46281652583), 302 + 19 + 3, exact checkout.

## 6. Quyết định cần xác nhận, không tự chốt

| ID | Nội dung | Hiện trạng / phương án đề xuất | Owner |
|---|---|---|---|
| D-06 | reason NO_IMPROVEMENT vs BELOW_IMPROVEMENT | Code dùng NO_IMPROVEMENT; đề xuất giữ để đồng bộ Data/SDN, chưa approval | G0/Data/SDN |
| D-07 | Feasible và max_gap | Code hiện chấp nhận Optimal hoặc Feasible có hậu kiểm; cần thống nhất policy/max_gap trước G4 | G0/SDN/QA |
| D-08 | H1/H5 | H1 default; H5 experimental riêng (mean H final, same schedule/seed, separate run_id/hashes); TC-M05 PASS_LOCAL_REPORTED; TC-I06 NOT_RUN cần ML/G0/Runner/Data xác nhận | ML/G0/Runner/Data/QA |

## 7. Hồ sơ sign-off

Xem [signoff_records.json](signoff_records.json) và [signoff_review.md](signoff_review.md). Giữ trạng thái G1 EVIDENCE_PASS_SIGNOFF_PENDING cho đến khi nhận đủ xác nhận cùng checkout, xử lý blocker và thống nhất phạm vi H5; không giả định owner approval hoặc PASS_SYSTEM.

### Evidence update — TC-M05, 30/11/2026

- PASS_LOCAL_REPORTED: 1/1, 22.40 s, Windows, Python 3.11.15; [terminal evidence](evidence/tc_m05_local_20261130.log). Provider H1/H5, Data schema, Runner binding and G0 mean verified within synthetic L30 scope.
- TC-I06 (native H5 through PostgreSQL) remains NOT_RUN. D-08 approval, G1 formal sign-off and G2 launch are unchanged. No owner signature is inferred.

### Evidence update — TC-I01, 06/12/2026

- **TC-I01: PASS_LIVE** trên `main@6a83e5bf68b206df1dfa65ada763c95c3ebc2092`, run [47612935023](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/47612935023): 2/2 pilot H1/M3 `S1_seed11`, 330/330 tick vào Optimization còn ≥ 400 ms, Snapshot 330/330 ≤ 200 ms, validator 0,5 s VALID, APPLIED đã xác minh, DB ok/completed/delivery verified. Chi tiết: [evidence/tc_i01_live_20261206.md](evidence/tc_i01_live_20261206.md).
- **D-02 — phương án A (APPROVED):** nghiệm thu TC-I01 trên máy được QA duyệt `AMD EPYC 9V45 96-Core Processor; Intel(R) Xeon(R) 6975P-C` (input `qualified_cpu_models`). Giữ nguyên 400 ms (deadline_ms 200 + apply_guard_ms 200); phương án hạ ngân sách bị loại theo số đo (tick có Apply dùng tối đa 274,5 ms trên EPYC 7763). Phê duyệt: Thanh Nguyen Duc (ndtchumoa) — 2026-12-06 08:00 UTC.
- Bản sửa: PR #40 (ML `n_jobs=1`, Runner checkpoint/poll, Data pool), PR #41 (SDN lấy lịch sử tăng dần, migration 005, kiểm soát máy nghiệm thu).
- CF-08: điều kiện "native launcher và TC-I01" đạt cho TC-I01. CF-39: phần TC-I01 đạt; fault pilot F01–F12 vẫn LIVE_EVIDENCE_REQUIRED. CF-23: có số đo H1 trên máy được duyệt; giới hạn EPYC 7763 (321/329) và EPYC 9V74 (HISTORY_READINESS) theo dõi riêng.
- PASS_SYSTEM, G4 (F01–F12) và benchmark G5/G6 không suy ra từ verdict này.

### Nghiệm thu F08 — 08/12/2026

- **F08: PASS_LIVE** cho timeout mô phỏng không có nghiệm khả thi. Runner/QA Thanh Nguyen Duc (`ndtchumoa`) chốt trên `main@80753870a3920a79721fb4c12311b777c72c6abb`, [run 48100842193](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48100842193). Cả hai pilot đủ chuẩn D-02 đều ghi 328 timeout với `KEPT / NO_SOLUTION`, read-back đủ 48 luồng giữ nguyên cho mỗi batch và 0 luồng đổi tuyến. [Hồ sơ F08](evidence/tc_f05_f08_live_20261208.md#f08--pass_live-cho-ca-timeout-mô-phỏng)

### Hồi quy H1/M3 sau F08 — 09/12/2026

- [Run 48111526498](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48111526498) kiểm thử `main@2307ed2aa8ad5540bc32f6198ca3c9eee0cc7e38` trong chế độ H1/M3 chuẩn trên lịch `S1_seed11`. Cả 2 pilot đủ chuẩn D-02 đều qua gate vòng kín và thời gian, read-back `VERIFIED`, Data `ok` và validator dữ liệu thô `VALID` với độ phủ packet/fabric 100%. Mỗi pilot xác nhận 16 lượt đổi tuyến.
- Pilot 1: 326 Forecast READY / 322 DecisionBatch. [Job](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48111526498/job/147637563538) · [Artifact](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48111526498/artifacts/16190499243)
- Pilot 2: 328 Forecast READY / 326 DecisionBatch. [Job](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48111526498/job/147646232803) · [Artifact](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48111526498/artifacts/16190664974)
- Pilot 2 ở attempt 1 dừng do CPU AMD EPYC 9V74 ngoài danh sách đã duyệt. Lượt chạy lại trên AMD EPYC 9V45 đạt. [Job bị loại](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48111526498/job/147637564425)
- PR #52 bổ sung kiểm thử và tài liệu QA trên `main@0f12409`. CI đúng commit đạt 495 ca. [CI 48113338339](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48113338339)

### Đối chiếu nguồn lịch cho G3/G5 — 09/12/2026

- `demand_plan.zip` có SHA-256 `25efaa3679ad921fd7bdd55beee5b07bbdd957ae759a85bb5e790f1485c5cf4c`, khớp provenance model H1. Kiểm tra đủ 120 lịch trên 6 scenario, gồm 60 train, 30 validation và 30 test. Mỗi lịch đủ 420 bin × 48 luồng, không trùng ô. Fingerprint chỉ gồm giá trị nhu cầu theo thứ tự bin và flow ID, bỏ tên lịch và thời điểm tuyệt đối. Kết quả không trùng fingerprint hoặc seed giữa các split.
- Hash seed manifest trong provenance khớp bản CRLF của `configs/experiments/runner_manifest.json` tại [commit 13097d3](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/blob/13097d38a9f3a1d8b3a486d136619fe83e50a134/configs/experiments/runner_manifest.json). Cả 20 phân bổ seed/split bằng manifest hiện tại. CSV không có trường `parent_family_id`. Network cần cung cấp xác nhận độc lập của các họ lịch trước khi Runner/QA khóa tập benchmark.
- Kiểm tra tạo ma trận với lịch test `S1_seed16` cho đủ M0–M4, cùng hash lịch và không có ca fault. Đây là kiểm tra bước lập ma trận. Runner/QA chốt tập lịch, thứ tự và số lượt lặp sau khi đủ điều kiện mở G5.

### Quyết định S0 và phạm vi G5 — 09/12/2026

- Runner/QA Thanh Nguyen Duc (`ndtchumoa`) chốt S0 đạt dựa trên [run 48121157660](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48121157660) và [artifact 16194807986](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48121157660/artifacts/16194807986). Mapping OVS và veth khớp 32/32 hướng của 16 liên kết. Với UDP payload 1.000 byte ở 2/4/6 Mbps, 72/72 lượt hợp lệ, đối chiếu 108.000 gói gửi/nhận và `k_e=1,042` ở đủ 16 hướng fabric, mỗi hướng có 9 mẫu. Phiên bản hiệu chuẩn của khối thử là `s0-48121157660`.
- Runner/QA duyệt mở G5 cho **một khối thử H1 M0–M4 với `S1_seed16`** (test, seed 16), một lượt mỗi phương pháp. Giữ cùng dữ liệu lịch, 60 s warm-up, 360 s measurement, 10 s drain và ngưỡng packet 0,5 s. M4 chạy chế độ oracle riêng. Quyết định này chỉ áp dụng cho khối thử đã nêu.

### Nghiệm thu khối thử G5 S1_seed16 — 09/12/2026

- Runner/QA Thanh Nguyen Duc (`ndtchumoa`) chốt **khối thử `S1_seed16` đạt** theo [run 48127174994, attempt 3](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48127174994/attempts/3) tại checkout `4b3dda5`, hiệu chuẩn `s0-48121157660`. Cả năm phương pháp chạy tuần tự trên cùng Xeon 6975P-C và cùng hash lịch. Validator báo `VALID` với coverage packet/fabric 100% từng lượt. Artifact giữ log, manifest và 310 tệp thô đã đối chiếu SHA-256. [Artifact 16203476495](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48127174994/artifacts/16203476495)
- Kết quả khối thử theo thứ tự M0–M4. Loss là 49,85% / 8,04% / 7,99% / 8,09% / 8,11%. Goodput là 37,40 / 68,58 / 68,62 / 68,55 / 68,53 Mbps. Phạm vi kết luận được duyệt là một lịch thử.

### Ma trận test seed 16–20 chờ Runner/QA duyệt

- [Ma trận dự thảo](g5_seed16_20_protocol.json) gồm S1, S2a, S2b, S3, S4 và S5, mỗi scenario có đủ 5 seed test 16–20. Tổng cộng 30 khối ghép cặp, 150 lượt, một lượt mỗi cặp lịch/phương pháp. Riêng S1 gồm 5 khối và 25 lượt.
- Dùng seed thứ tự 0. Trong từng scenario, mỗi phương pháp xuất hiện đúng một lần ở mỗi vị trí chạy 1–5. Mỗi khối dùng cùng dữ liệu lịch và runner đủ chuẩn D-02, reset topology, tuyến, counter và outbox giữa các phương pháp. M0–M3 dùng mode benchmark, M4 dùng mode oracle.
- Phạm vi scenario, số lượt lặp, chính sách retry hạ tầng, revision chạy và cách nhóm họ lịch chờ Runner/QA xác nhận. Dữ liệu nguồn thiếu `parent_family_id`, nên draft nhóm tạm theo seed. 30 lịch được xây từ 5 seed test. Trạng thái của ma trận là **chờ duyệt**.
