# Bảng đối chiếu G1–G4 — candidate `f1e7525` (QA đã xác nhận A1, A2)

**Ngày lập:** 06/12/2026 · **QA xác nhận:** Thanh Nguyen Duc (ndtchumoa), 06/12/2026 · Chưa phải sign-off của owner
**Candidate:** `main@f1e75258778483a1a878ad032e1f6c80933ab0b2` (từ `6a83e5b` chỉ đổi tài liệu QA)
**Pilot nghiệm thu:** run 47612935023, SHA `6a83e5bf68b206df1dfa65ada763c95c3ebc2092`, 2 pilot H1/M3 trên Xeon 6975P-C
**Nguồn:** `testing/baselines/2026_11_30/readiness_checklist.md`, `signoff_review.md`, `test_cases.md`, hồ sơ TC-I01

Nhãn trạng thái: **CÓ BẰNG CHỨNG** (đã thấy dữ liệu), **CẦN XÁC NHẬN** (có dữ liệu gián tiếp hoặc ở run cũ), **THIẾU** (chưa có), **CHỜ OWNER** (cần chữ ký). Không ký thay owner.

## G1 — Contract QA
| Mục checklist | Trạng thái | Bằng chứng / việc cần làm |
|---|---|---|
| Pin `main`, PR #9/#10, fixture | CẦN XÁC NHẬN | Checklist còn pin `4aca4e3`. Cần ghi pin mới `f1e7525` và liệt kê các PR kể từ baseline (#35–#43) |
| CI đúng checkout, 3 nhóm test, 4 migration | CÓ BẰNG CHỨNG | QA đã mở [run 47647714864](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/47647714864): checkout `f1e75258778483a1a878ad032e1f6c80933ab0b2`, 463 đạt = 441 + 19 + 3, 0 skip, 4/4 fixture JSON. **Lưu ý:** PR #41 thêm migration 005 nên dòng "migration 1–4" của checklist đã cũ |
| TC-I02, TC-I03, đăng ký/replay, 24 telemetry | CÓ BẰNG CHỨNG | Có trong 19 ca hợp đồng của run trên: `test_i02_cutoff_late_missing_and_future_schedule`, `test_i03_warmup_and_forecast_horizon`, `test_runner_registration_replay`, `test_telemetry_retry_and_topology` |
| Fixture L30 1440 VALID/STALE | CÓ BẰNG CHỨNG | Chuỗi live TC-I01: Snapshot VALID 1.440 quan sát (hồ sơ TC-I01) |
| Sign-off các owner đúng candidate | CHỜ OWNER | Network: pending. Data: APPROVED_RELAYED (chưa có tên). ML: CHANGES_REQUIRED. Optimization: chờ xác nhận lại. SDN: APPROVED trên checkout cũ `9da1570`. Runner: chưa phản hồi. QA: pending |
| Chốt D-06, D-07 | CHỜ OWNER | `decision_log.md` mục 6 vẫn ghi chưa approval |
| Phạm vi D-08, TC-I06 | CẦN XÁC NHẬN | Bản tóm tắt nói phương án B; `decision_log.md` hiện **chưa ghi** bản duyệt. Cần ghi người duyệt và ngày |

## G2 — Network/S0 và launcher
Cột "Trường dữ liệu" đã kiểm bằng `gateEvidence.py` trên artifact của run 47612935023: **15/15 đạt ở cả hai pilot** (log: `evidence/gate_evidence_47612935023.txt`).

| Mục checklist | Trạng thái | Trường dữ liệu / việc cần làm |
|---|---|---|
| Rà soát hotfix SDN `008587c` | THIẾU | Chưa có kết luận trong tài liệu đã đọc |
| Profile Ubuntu/Mininet/OVS, đồng bộ giờ UTC | CẦN XÁC NHẬN | Ubuntu 24.04 GitHub-hosted. Chưa có bằng chứng riêng về đồng bộ giờ; ghi nhận giới hạn |
| Topology 6/6/48 VERIFIED, sync gate | CÓ BẰNG CHỨNG | `sdn.connected_switches`, `sdn.verified_flows`, `sdn.sync_gate`, `initial_routing_db.verified_rows` |
| Đối chiếu cổng với OVS thật (cờ bundle false) | THIẾU | Cần Network/SDN xác nhận mapping cổng; 48 probe không thay thế việc này |
| 24 link đo / 16 fabric | CÓ BẰNG CHỨNG | `link_rows` = 24 × `expected_telemetry_bins` |
| Launcher: đăng ký trước traffic, 8 receiver, 8 sender, collector | CÓ BẰNG CHỨNG | `registration`, `launch_barrier` |
| Preflight tích hợp, URL/key bắt buộc | CẦN XÁC NHẬN | Workflow gọi `required_env`; ca thiếu URL (exit 2) có ở TC-R03 mức đơn vị. Chưa có lượt live âm tính |
| Data health, ACK, read-back, outbox, run `ok` | CÓ BẰNG CHỨNG | `delivery_verified`, `network.*`, `run_status` |
| S0 pacing, `received_bytes`, vị trí counter, calibration | THIẾU | Validator 0,5 s `VALID` coverage 100% chỉ chứng minh độ phủ. Hiệu chuẩn là việc G5, cần Network |

## G3 — ML, nhân quả, H1 runtime
| Mục checklist | Trạng thái | Bằng chứng / việc cần làm |
|---|---|---|
| Hash model/config, môi trường | CÓ BẰNG CHỨNG | `model_sha256` = `cc3e7a24…26d1`, `config_hash` theo từng run |
| Độc lập họ lịch, split/fingerprint | THIẾU | Cần ML cung cấp registry seed và fingerprint |
| Chính sách tick đầu (`wait_for_measurement_history`) | CẦN XÁC NHẬN | 30 tick `SKIPPED_WARMUP` đã audit; chữ ký owner còn thiếu |
| Số đo H1: ngân sách, freshness, timeout, retention, recovery | CẦN XÁC NHẬN | Ngân sách: thấp nhất 606,2 và 649,9 ms. Chưa có số đo late-ACK retention và phục hồi trước hạn. Đây là hồ sơ phát triển, **không phải SLA** |
| TC-I06 (H5 qua PostgreSQL) | HOÃN | Theo D-08, cần bản duyệt ghi lại |

## G4 — Optimization/SDN vòng kín
| Mục checklist | Trạng thái | Bằng chứng / việc cần làm |
|---|---|---|
| Test context, deadline, journal, 48 row quyết định | CÓ BẰNG CHỨNG | Trong 463 ca CI; có `test_version_change_deadline_and_apply_replay`, `test_stale_snapshot_rejected_for_optimization_decision` |
| Khóa tham số/hệ số | THIẾU | Cần G0/Optimization ghi giá trị đã khóa |
| Chuỗi TC-I01 đầy đủ, một lần reroute thật, một no-op | CÓ BẰNG CHỨNG | Tick 32–35, mỗi batch APPLIED 4 flow; 328 batch; `NO_TRIGGER` 2, `KEPT` 324; `CONTROL_READBACK` VERIFIED |
| Fault pilot F01–F12 | THIẾU | Giai đoạn B |
| Artifact thô, log lỗi, nguyên nhân gốc, không blocker/major | CẦN XÁC NHẬN | Cần sổ lỗi: EPYC 7763 (321/329), EPYC 9V74 (`HISTORY_READINESS` timeout), mỗi mục có owner |

## Tổng hợp
- **Đủ bằng chứng:** chuỗi live H1 (TC-I01), topology/SDN, delivery Data.
- **QA đã tự xác nhận:** CI `f1e7525` (463 ca) và `gateEvidence.py` 15/15 trên hai pilot. Còn lại QA nên kiểm các dòng CẦN XÁC NHẬN.
- **Cần owner:** Network (mapping cổng, hiệu chuẩn), ML (họ lịch, tick đầu), Optimization (khóa tham số), tất cả (chữ ký trên `f1e7525`), SDN (hotfix `008587c`).
- **Giai đoạn B:** F01–F12.
