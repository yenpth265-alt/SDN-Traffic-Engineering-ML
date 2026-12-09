# Danh mục ca kiểm thử và trạng thái
**Baseline kỹ thuật:** `main@4aca4e3dce888f56c961f56b2d3ff697fbb56103` — 30/11/2026. **Trạng thái:** TECHNICALLY_FROZEN; owner sign-off G1 PENDING, G2 PREPARATION_ONLY, PASS_SYSTEM=false. Nguồn phiên bản: [baseline_manifest.json](baseline_manifest.json).

**Evidence** [CI job](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46281652583/job/141404973647) and [excerpt](evidence/ci_46281652583_excerpt.log). PASS below means the identified scope passed; no current real Mininet/OVS acceptance. Use exactly baseline and test DB; fixtures are controlled producer/synthetic test samples, not live traffic. Case IDs canonical to this package; legacy C/REQ trace in decision_log.

| Case | Gate / AC / interface | Action / expected | Actual / status | Evidence / entry point / owner |
|---|---|---|---|---|
| TC-B01 | G1 AC-D01 | Same-checkout paths, migrate 1–4, 302 module +19 Data/QA +3 SDN PostgreSQL zero skip | checkout 4aca4e3; versions [1,2,3,4]; 302 passed, 19 OK, 3 OK; PASS_CONTRACT | workflow/job; QA/Data |
| TC-R01 | G1 AC-R01/D02 IF01,02 | Register with bound actual origins; replay same payload→HTTP200 inserted0 & one row; invalid origins 422, conflicting content rejected | 1 run, 200 inserted0; PASS_CONTRACT | test_runner_registration_replay, management_api.RunCreate; Runner/Data |
| TC-R02 | G1/G3 AC-R02 IF14 | event replay one row; wrong role 401, differing same ID 409, terminal run not reopened; first cutoff≥30, no backlog, audit skips | one event row, 401/409, terminal guard; runner tests PASS; first tick live NOT_RUN | test_runner_and_event_replay, integration/tests/test_orchestration.py; Runner |
| TC-R03 | G2 AC-R01 IF03/05 | explicit mode; missing URLs/key fails before launch; correct config not delivery; actual run ACK/db | external 18/18 unit, CLI valid exit0 delivery=false, missing URL exit2; CONFIG_PASS only; native launch NOT_RUN | evidence/runner_delivery; Runner/Network/Data |
| TC-N01 | G2 AC-N01/S01 IF02 | canonical 8/6/48/96/32; real port map/routes 48 VERIFIED + health | bundle summary matches, flag false; NOT_RUN_LIVE | topology_bundle/TopologyRegistry and SDN /health; Network/SDN |
| TC-N02 | G3 AC-N02/M02 | hashes and parent families across split; test only benchmark | sample registry 1–10/11–15/16–20; actual family confirmation not received | Network schedule + ML selected config; OWNER_PENDING |
| TC-N03 | G2 AC-N03/N04 IF03/04/05 | pacing/raw sequence/counter points, network delivery & calibration; ACK and exact read-back | dry-run telemetry contract only, NOT_RUN_LIVE | sender.py/correlate/collector + Data SQL; Network |
| TC-D01 | G1 AC-D02/D03 IF03 | invalid demand bin/timestamp/null semantics; nonnegative rates; release DB clock | Data suite PASS; late case I02 | test_network_concurrent_retry_and_invalid_timestamps, Demand / ingest_demand; Data/Network |
| TC-D02 | G1 AC-D02 IF03 | simultaneous same ID replay one logical row; changed same ID 409 | PASS_CONTRACT; I02 SQL demand count 95 | Data suite, test_i02...; Data |
| TC-D03 | G1 AC-D02 IF04 | traffic batch invalid FK 422 and no partial rows | PASS_CONTRACT | test_traffic_fk_rolls_back_batch, TrafficBatch/ingest_traffic; Data |
| TC-D04 | G1 AC-N03 IF05 | dry-run 24 links, duplicate returns0, empty invalid, bad port/count/conflict reject | SQL24 after replay and invalid/conflict; PASS_CONTRACT | test_telemetry_retry_and_topology, LinkBatch/ingest_links, fixture telemetry; Data/Network |
| TC-D05 | G1 AC-D03 IF08 | exact snapshot bytes + header digest, hash mismatch/invalid shape 422, same ID mismatch 409; missing history not VALID | Data online/QA suite PASS_CONTRACT; I02 | Snapshot/ingest_snapshot, tests test_routing_and_snapshot_causality; Data/SDN |
| TC-D06 | G1 AC-D05 IF14 | RoutingHistory + VerificationEvidence stored unmodified, duplicate no new event | PASS_CONTRACT | test_sdn_history_and_verification_events_persist_and_replay; SDN/Data |
| TC-M01 | G3 AC-M01/D04 IF09 | artifact/hash portability, seven fields, L30 H1 48 rows; native Predictor, Data schema accept | 302 suite including test_artifact_portability, test_data_handoff/native_sdn_fixture PASS; 48 rows handoff | fixtures/ml_data_v14, selected.yaml; ML/Data |
| TC-M02 | G3 AC-M02 IF08/09 | future isolation, invalid snapshot/model/NaN/shape rejects; strict int bins | suite PASS; I02 M1–M3 invariant; M4 live separate | ML tests, forecast float negative fixture; ML |
| TC-M03 | G3 AC-M03 IF09/14 | missing/timeout skip & audit; replay bytes before POST, restarts/competing journal; expiry guards | unit tests PASS; H1 pilot pending | ml/tests/test_online.py + replay.py; ML/Runner |
| TC-O01 | G1 AC-O01 IF10 | READY, state VERIFIED/sync, no default IDs, matching run/snapshot/hash/horizon/time windows | Optimization + Runner tests PASS_UNIT | input_validator/ready_forecast_context; G0 |
| TC-O02 | G4 AC-O02 IF10/11 | exact toy load/objective, strict threshold trigger, hold-down/B/hysteresis, no double eps, deadline; safe feasible incumbent | suite PASS_UNIT; no network pilot yet | optimization/tests, selected.yaml, optimization.yaml; G0 |
| TC-O03 | G4 AC-O03/O04 IF11/12 | 48 decision rows before apply, changed-only, no-op, bounded polling, durable unresolved journal block | unit/contract PASS, live recovery pending | test_optimization_sdn_contract/test_conflict_regressions; G0 |
| TC-S01 | G2/G4 AC-S01/S03 IF07/12 | apply and verify changed real path, same-edge not disturbed, data sync eligible | old SDN standalone live report not same baseline; NOT_RUN_LIVE | /health/rule dump/probe; SDN |
| TC-S02 | G4 AC-S03/S04 IF12/13 | verification fail/rollback/partial/unknown must reflect actual; no Barrier-only APPLIED | mock/contract tests PASS, F09–12 live pending | decision_handler, test_phase12*.py; SDN |
| TC-S03 | G4 AC-S04/O04 IF12 | reject expired prewrite, stale version/non-VALID, duplicate replay/recover with run/batch; no overlap | regression + I04/05 PASS_CONTRACT; live pending | SDN schema/controller/adapter, G0 service_client; SDN/G0 |
| TC-I01 | G4 AC-I01 IF01–15 | closed-loop actual Network→Data→SDN→ML→G0→OVS→Data with raw and terminal | PASS_LIVE 06/12: main@6a83e5b, run 47612935023, 2/2 pilot 330/330 ≥400 ms, validator VALID ([evidence](evidence/tc_i01_live_20261206.md)); PASS_SYSTEM chốt riêng | launch/actual-run evidence; all |
| TC-I02 | G1 AC-I02/D03 IF03/06/08/09 | late/future excluded, missing bin 95/96, identical history with schedule edit, M1–M3 stable; reject invalid forecast and forced VALID | first 95 rows [158,159]; refresh 96 vs DB97; same history=true; two snapshots after replay; M1–M3 invariant; PASS_CONTRACT | test_i02_cutoff_late_missing_and_future_schedule; Data/ML/SDN/QA |
| TC-I03 | G1 AC-I03 IF03/06/08/09 | UTC cutoff traffic160=measurement100, H5=240 strict-int rows; reject float/missing; invalid→[0,0], replay one batch | [160,100], float reject=true, invalid [0,0], replay [1,240]; PASS_CONTRACT | test_i03_warmup_and_forecast_horizon; H5 SQL regression, not actual experimental model; QA |
| TC-I04 | G1 AC-I04 IF07/11/12/13 | stale/changed version reject, expired decision no DB tick/batch, then 1 APPLIED/47 KEPT and v2, replay same | expired [0,0]; actual [2,1,47]; routing versions [1,2]; PASS_CONTRACT | test_version_change_deadline_and_apply_replay; QA/Data/SDN/G0 |
| TC-I05 | G1 AC-I05 IF08/11/13 | true PG SDN VALID chain → 1 APPLIED +47 KEPT; STALE decision 409; L30 DB exactly1440 rows+48 verified | 3/3 PASS zero skipped; assertions in integration test; no live OVS | sdn.tests.integration_postgres_v14 (3 methods below); SDN/Data/QA |
| TC-E01 | G5 AC-E01 IF04/05/15 | raw packet cohort, dedup, overcount unknown, missing link MLU NULL/coverage, received_bytes; 100/90×1200 bytes T1→goodput .864 Mbps, loss10% | module tests PASS_UNIT; no benchmark raw | network/tests/test_conflict_regressions.py, testing/tests/test_benchmark_tools.py; QA/Network |
| TC-E02 | G5 AC-E02 IF15 | same schedule bytes, disjoint test seeds, Latin order, M0–M4 exactly, separate fault runs | executor available, tests PASS_UNIT, real protocol pending | run_benchmarks.py; QA/Runner |
| TC-E03 | G6 AC-E02 IF15 | paired schedule metrics, bootstrap, n/missing, raw run hashes and exclusions retained; no selection by outcome | validator tests PASS_UNIT; real aggregate NOT_RUN | validate_results.py; QA |

### SDN PG assertion detail (G1)
- `test_end_to_end_contracts_1_2_3_against_real_postgres`: register/actual DB history 48, snapshot VALID, Data decision 48, dry/mock driver result and count {"APPLIED":1,"KEPT":47}; verified by unittest.
- `test_stale_snapshot_rejected_for_optimization_decision`: expected HTTP409; assertion PASS.
- `test_cf21_ml_l30_snapshot_48x30_1440_observations`: 48×30 from PostgreSQL; expected/valid/history=1440; routing_state48; PASS.
- CI unittest runner fails on skip, zero skip confirmed. SQL read-back for I02/I03/I04 is logged explicitly; for SDN tests assertion evidence is source + test result.

## Fault pilot trên môi trường kiểm thử riêng
| Fault | Owner / case | Expected behavior |
|---|---|---|
| F01 | Data/SDN TC-I02 | missing history → INCOMPLETE/null; block forecast. **2/2 pilot native đạt trên `78c8505`** với một quan sát đến sau hạn đọc. Runner ghi `SKIPPED_INCOMPLETE_HISTORY`, PostgreSQL có 0 Snapshot/Forecast/Decision ở tick đích. [Hồ sơ F01](../../../docs/reports/release-closure-2026-12-09.md#f01-và-f03-trên-lab-native) |
| F02 | Data TC-D01 | invalid negative/type/unit inconsistency → reject/invalid. **Đủ bằng chứng ở lớp API/PostgreSQL.** Ba payload sai trả 422, ghi 0 dòng. |
| F03 | Network/Data/SDN TC-I05 | stale sample/release → STALE; block optimization, audit. **2/2 pilot native đạt trên `78c8505`** khi mô phỏng ngưỡng stale ở một tick. PostgreSQL lưu `STALE / DATA_STALE`, Runner ghi `SKIPPED_INVALID_SNAPSHOT`, 0 Forecast/Decision ở tick đích. [Hồ sơ F03](../../../docs/reports/release-closure-2026-12-09.md#f01-và-f03-trên-lab-native) |
| F04 | ML/Runner TC-M03/R02 | insufficient L, no padding → skip audit. Kế thừa regression warm-up và 2/2 pilot F01 đã duyệt cho nhánh thiếu history trong kỳ đo. |
| F05 | ML TC-M03 | inference timeout/error → skip with reason, keep method |
| F06 | ML TC-M02 | invalid numeric/shape → reject, finite >capacity not automatically invalid. **2/2 pilot native đạt cả 5 biến thể** với `FORECAST_INVALID`, 0 Forecast/Decision ở tick đích và routing version giữ nguyên khi tiếp tục. [Bằng chứng](evidence/tc_f06_f07_live_20261210.json) |
| F07 | ML TC-M01 | wrong model hash/feature order → reject startup or skip fail-closed. **Bốn cấu hình sai bị launcher từ chối trước traffic ở cả hai lượt.** Hai lượt đối chứng với cấu hình đúng hoàn tất native. Thứ tự feature sai có bằng chứng regression loader. [Bằng chứng](evidence/tc_f06_f07_live_20261210.json) |
| F08 | G0 TC-O02 | solver timeout → only feasible validated incumbent if within deadline, else keep/skip. **PASS_LIVE** cho timeout mô phỏng không có nghiệm khả thi, 2/2 pilot trên `8075387`. [Hồ sơ F08](evidence/tc_f05_f08_live_20261208.md#f08--pass_live-cho-ca-timeout-mô-phỏng) |
| F09 | SDN TC-S02 | verification timeout → reconcile actual, UNKNOWN if not verified; no false APPLIED |
| F10 | SDN TC-S02 | failed write → FAILED/PARTIAL/rollback status reflects verified actual |
| F11 | SDN/Data TC-S02/I04 | partial batch → 48 per-flow outcomes, version and actual consistent |
| F12 | SDN TC-S02 | discrepant installed path → verification failure, no APPLIED until correct proof |

Each fault run isolated from benchmark, record hook trace, run_id, timestamps, expected/actual/observed SQL/OVS, recovery, raw hashes. No injection into shared production.

### Bằng chứng cho F01–F04 và F06

CI [48109518800](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48109518800) trên `main@2307ed2` chạy 471 ca regression, 19 ca hợp đồng PostgreSQL và 3 ca SDN–PostgreSQL.

| Ca | Bằng chứng và kết quả cần đối chiếu khi nghiệm thu |
|---|---|
| F01 | `test_i02_cutoff_late_missing_and_future_schedule` xác nhận lịch sử còn 95/96 dòng tại mốc đọc ban đầu và Forecast bị từ chối (409). `test_unreleased_demand_never_closes_an_incomplete_snapshot` kiểm tra Runner ghi `SKIPPED_INCOMPLETE_HISTORY` trước khi gọi Snapshot hoặc Forecast. |
| F02 | `test_f02_invalid_demand_is_rejected_without_persisting` kiểm tra rate âm, chuỗi số và trường đơn vị ngoài hợp đồng đều bị từ chối (422) với 0 dòng ghi vào PostgreSQL. Mẫu đối chứng hợp lệ được đọc lại đúng 7,25 Mbps. |
| F03 | `test_stale_snapshot_rejected_for_optimization_decision` kiểm tra Data/SDN từ chối quyết định dựa trên snapshot STALE. `test_f03_stale_snapshot_is_audited_without_forecast_or_apply` kiểm tra Runner ghi `SKIPPED_INVALID_SNAPSHOT`, có dấu vết STALE và dừng trước Forecast/Apply. |
| F04 | `test_initial_ticks_are_audited_without_padding_history` kiểm tra tick 0 và 29. Hai pilot F08 ghi 30 tick `SKIPPED_WARMUP` mỗi lượt. [Hồ sơ pilot](evidence/tc_f05_f08_live_20261208.md#f08--pass_live-cho-ca-timeout-mô-phỏng) |
| F06 | `test_whole_batch_fallback_not_mixed` xác nhận model trả NaN hoặc sai kích thước bị từ chối với cấu hình skip. `test_i03_warmup_and_forecast_horizon` kiểm tra batch sai kiểu hoặc thiếu dòng bị từ chối (422) và PostgreSQL vẫn có 0 batch/0 prediction trước mẫu đối chứng hợp lệ. |

Mức bằng chứng dùng để đóng từng ca do Runner/QA chốt.

## Record schema
`case_id, ac_ids, if_ids, owner, gate, scope, git_commit, config_hash, fixture_path, fixture_sha256, expected, actual, status, evidence_uri, tested_at_utc, defect_id, fix_commit, retest_status`. Source of actual above is exact CI log/source tests or clearly labeled external preflight unit; newly generated negative fixtures not re-executed. Live cases not run; no invented result. For every future attempt retain separate record and raw evidence. 


## Bổ sung regression chi tiết từ protocol v2
Các case bổ sung dưới đây bảo toàn kiểm tra định lượng; chưa có log assertion riêng trong gói này, không tự ghi PASS độc lập dù suite module đã PASS. Giá trị toy không phải profile chạy.

| Case | Tiêu chí | Fixture/expected | Status |
|---|---|---|---|
| TC-M04 | AC-O02/AC-M01 | raw=4, epsilon=.1 (toy), final=4.4; G0 dùng 4.4, không 4.84; deployed eps0. H5 toy vector mean kiểm separate vs H1 deploy. | regression scope, individual evidence pending |
| TC-O04 | AC-O02 | J=U+λ×n_changes/F; cùng context/coeff, strict trigger >TH đủ N, J_old−J_new≥h theo ngưỡng tuyệt đối, áp dụng khi có ít nhất một luồng thay đổi; test biên ±δ, B=0, no change and zero case; toy λ=.1 F2 U_new=.6 một đổi → J=.65; profile λ=.01 F48. | regression scope, individual evidence pending |
| TC-O05 | AC-O02/O03 | timeout incumbent feasible/integer/validated before deadline only; otherwise skip/keep; reject stale state, ensure pending worker does not block health. | regression scope, individual evidence pending |
| TC-S01X | AC-S01/S03 | real rule dump/probe cả 2 P1/P2, 0-demand probe, chiều ngược/nhóm ngoài batch giữ nguyên; verified hold-down timestamps, no false APPLIED. | NOT_RUN_LIVE |
| TC-E01X | AC-N04/E01 | epoch reset, Δt≤0 invalid, packet duplication/reordering/late, no received_bytes → NULL; counter before shaping flagged offered load; denominator zero→N/A. | Có regression định danh mẫu `RESET` là thiếu, lấy lại baseline cho mẫu sau và bỏ utilization cũ tại tick reset. Goodput là `NULL` khi thiếu byte nhận. Phần kiểm chứng native cho các điều kiện đo còn theo dõi ở [hồ sơ đóng dự án](../../../docs/reports/release-closure-2026-12-09.md#đối-chiếu-bằng-chứng-hiện-có). |

## Ca bổ sung 30/11

| ID | Tiêu chí / IF | Expected | Actual / status | Entry point / owner |
|---|---|---|---|---|
| TC-O06 | AC-O01/O03 IF-11/12 | Canonical fixture parse; Data Decision; absent tick rejects; hash namespaces; fixed reasons and trigger audit | 302 regression CI on 4aca4e3; PR #9 tests PASS | optimization/tests/test_conflict_regressions.py; G0/Data/SDN |
| TC-M05 | AC-M05 IF-08/09/10 | H1 48 and H5 240; native RF on same synthetic L30 history; hash/model load; Data validation; Runner registration; G0 mean final H; separate run IDs | PASS_LOCAL_REPORTED: 1/1, 22.40s; Python 3.11.15; [log](evidence/tc_m05_local_20261130.log); no PG/live claim | testing/tests/test_baseline_h5_contract.py; QA/ML/G0/Runner |
| TC-I06 | AC-I06 IF-09/10 | Actual H5 output via PostgreSQL API, READY=240, exact replay, no partial writes, matched horizon at G0 | **PASS_CI (H5-A)** trên `main@d3050f8`, PostgreSQL 17 và Python 3.11. Model H5 thật đọc 1.440 hàng lịch sử và ghi 240 hàng READY. Batch thiếu hàng hoặc sai kiểu trả 422 và ghi 0 hàng. Replay chèn 0 hàng, payload đổi trả 409. G0 tính trung bình trên H=5 và cấu hình H1 từ chối batch H5. [Log TC-I06](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48249255468/job/148115281943#step:9:1) | `testing/scripts/test_postgresql_h5_i06.py` (QA/Data/ML/G0) |

Kết quả TC-M05 được ghi nhận từ log chạy cục bộ ngày 30/11. TC-I06 bổ sung bằng chứng PostgreSQL trong CI ngày 09/12. H5-B và H5-C ghi nhận riêng kết quả chạy native.

## Kiểm chứng H5 native ngày 09/12

| Mốc | Phạm vi kiểm chứng | Kết quả |
|---|---|---|
| H5-B | Hai pilot H5/M3 `S1_seed11` trên Intel Xeon 6975P-C đạt D-02, cùng tiêu chí vòng kín và timing của TC-I01 | **2/2 lượt đạt**. PostgreSQL xác nhận 326 và 325 batch READY, đủ 240 hàng mỗi batch. Kiểm tra vòng kín `VERIFIED`, validator dữ liệu thô `VALID`. Cả 326/326 và 325/325 tick vào Optimization đều còn ít nhất 400 ms. [Pilot 1](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48250358871/job/148126389665) · [Pilot 2](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48250358871/job/148119540892) |
| H5-C | M3-H5 ghép với M3-H1 đã có theo lịch, seed và SHA-256 lịch, cùng hiệu chuẩn `s0-48121157660` và ngưỡng gói 0,5 s | **30/30 cặp VALID**, độ phủ packet/fabric 100% ở cả hai phía. Mỗi batch H5 READY có 240 hàng. [Run H5-C](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48256291881) · [Bằng chứng từng cặp](evidence/h5_c_pairs_20261209.csv) |
