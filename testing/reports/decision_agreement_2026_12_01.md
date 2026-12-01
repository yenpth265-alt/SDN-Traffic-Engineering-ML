# Biên bản tổng hợp và phê duyệt nguyên tắc tích hợp D-01–D-08

**Ngày:** 01/12/2026 (Việt Nam)  
**Chủ trì:** Testing/QA  
**Baseline lịch sử:** `4aca4e3dce888f56c961f56b2d3ff697fbb56103` (không sửa hồ sơ frozen).  
**Candidate đối chiếu:** `44f8151cb5acbe3594977acfcfca82f6dacb05ae` (PR #13); chưa phải baseline tích hợp cuối.  
**Trạng thái:** APPROVAL_REVIEW — đã được QA cho phép chuyển sang giai đoạn tổng hợp/phê duyệt, không mở rộng hợp đồng khi chưa phát hiện lỗi mới. Formal owner sign-off cùng checkout, G1 và G2 vẫn pending; PASS_SYSTEM=false.

## 1. Nguyên tắc quản lý thay đổi

Giữ nguyên C01–C16, IF-01–IF-15 và các tiêu chí đã thống nhất trong [baseline 30/11](../baselines/2026_11_30/README.md). Biên bản này là delta về quyết định và bằng chứng, không thay wire/schema/fixture/runtime hoặc ghi đè lịch sử. Nếu phát hiện lỗi mới, ghi finding có expected/actual, source SHA, evidence, ảnh hưởng, owner và đề xuất sửa; chỉ điều chỉnh hợp đồng sau phê duyệt liên module. Không thay H, freshness, deadline hoặc ngưỡng chất lượng chỉ để đạt PASS.

Phân biệt phản hồi hợp đồng, formal sign-off đúng checkout và nghiệm thu live. AGREED là đồng thuận đã xác nhận bởi các owner liên quan; CLOSED cần bằng chứng nghiệm thu. READY_FOR_AGREEMENT/READY_FOR_AGREEMENT_WITH_CONDITIONS là đề xuất chờ xác nhận chính thức, không thay trạng thái gate.

## 2. Phản hồi đã nhận (nguồn: thành viên chuyển qua QA)

| Module | Phản hồi gốc | Phạm vi | Checkout/evidence được báo cáo | Việc còn lại |
|---|---|---|---|---|
| Runner | PROPOSED (báo cáo D-01–08, chưa có formal owner riêng) | Chủ trì D-01/02; đề xuất toàn bộ | PR #12, d3c1d1e; 14 offline tests | native launcher; formal approval; preflight/ACK/drain |
| Network | CHANGES_REQUIRED; không đề nghị đổi hợp đồng | D-01/03/04/05, phối hợp D-02 | 29b95149; 687de78, e946eef; HEAD d3c1d1e | AC-N01/N03/N04, calibration, live owner sign-off sau pilot |
| Data | APPROVED trong phạm vi Data | D-01–08 | CI 46281652583 trên 4aca4e3 | ACK/retry/read-back, TC-I06, exact checkout sign-off; 0,5–1 ngày khi có môi trường |
| SDN (An) | APPROVED | D-01/02/03/05/06/07; phối hợp D-04/08 | 9da1570; 008587c; 6c2c46d; perf/sdn-snapshot-pipeline candidate | Ubuntu/restart hydration/reconciliation, stability và final release SHA; ETA 2–3 ngày có điều kiện |
| ML | CHANGES_REQUIRED đối với live; H1 contract đạt | D-02/04/05/08, phối hợp D-01 | d3c1d1e; 85/85 local báo cáo; CI 46465866548 | seed/family, native H5 TC-I06 hoặc hoãn có approval, H1 pilot; không cam kết ETA |
| Optimization (G0) | APPROVED IF-10/11/12, D-02/03/06/08; D-07 APPROVED có điều kiện | Theo phản hồi 01/12 | 44f8151; PR #9/#13; 47/47 optimization tests báo cáo | timing, max_gap và tham số sau pilot; TC-I01 |
| Testing | Đồng ý chuyển giai đoạn approval review, chưa ký thay owner | Tổng hợp D-01–08 | báo cáo baseline 30/11 và delta 01/12 | xác nhận cuối, baseline mới, evidence và gate |

Tên người xác nhận duy nhất được cung cấp trực tiếp: An – SDN. Không tự điền danh tính, UTC timestamp hoặc link chữ ký chưa được cung cấp. CHANGES_REQUIRED của ML/Network được giữ nguyên cho live readiness, không diễn giải thành phản đối hợp đồng.

## 3. Ma trận phương án thống nhất trình phê duyệt

| ID | Chủ trì; phối hợp | Phương án giữ nguyên | Điều kiện đóng / bằng chứng | Gate | Trạng thái đề xuất |
|---|---|---|---|---|---|
| D-01 | Runner; Network/Data/SDN/ML | explicit integration/offline/dry-run; đăng ký trước traffic, readiness và sync gate, ACK/replay/drain | TC-R03/N03/I01; native launcher, ACK + SQL cùng run; unresolved audit/restart/reconcile | G2 | READY_FOR_AGREEMENT |
| D-02 | Runner; ML/SDN/G0/Network | L30/H1, Δ1, warm-up60, measurement360, skip/audit; T_stale=2s, T_hold10, B4; deadline dev 200ms | TC-R02/M03/I01; 1440 valid observations, latency/skip/timeout/coverage và recovery sau pilot | G2–G4 | READY_FOR_AGREEMENT |
| D-03 | Network; SDN/G0/Data/QA | v1.0, 8 hosts, 6 switches, 48 flows, 96 paths, 32 links, 24 measured, 16 fabric MLU | TC-N01/N03/E01; live OVS mapping, 6/6 và 48/48, calibration/counter/packet deadline và metric | G2; lock trước G5 | READY_FOR_AGREEMENT |
| D-04 | QA; Network/ML/Runner | M0–M4, seed split đề xuất 10/5/5; paired same schedule, riêng run ID | TC-N02/E02/E03; family independence, hashes, repeat/order/exclusions được duyệt | G3/G5 | READY_FOR_AGREEMENT |
| D-05 | QA; toàn nhóm | G1–G6, gate theo evidence đúng SHA; tách mở pilot và nghiệm thu pilot | TC-B01/I01 và các ca bắt buộc; sign-off đầy đủ; không blocker/major mở | G1–G6 | READY_FOR_AGREEMENT |
| D-06 | G0; Data/SDN/QA | NO_IMPROVEMENT; bảng 8 reason của PR #13, no-op giữ version | TC-O06/O03/I04; producer/consumer thống nhất, verify actual; SDN profile Remaining cập nhật | G1/G4 | READY_FOR_AGREEMENT |
| D-07 | G0; SDN/QA | Optimal hoặc Feasible nếu accept_feasible=true; hậu kiểm và deadline; max_gap nếu cấu hình mà không có gap đo được thì KEPT/NO_SOLUTION | PR #13 regression; TC-O02/O05 và pilot; max_gap, tham số chính thức sau pilot; không đổi optimizer_config_hash | G1 nguyên tắc/G4 nghiệm thu | READY_FOR_AGREEMENT_WITH_CONDITIONS |
| D-08 | ML; Data/G0/Runner/QA/SDN | H1 default, H5 experimental riêng; mean H cuối, epsilon một lần | TC-M05; TC-I06 native H5/PG READY 240/replay hoặc formal scope deferral | G1/G3; G5 nếu mở rộng | READY_FOR_AGREEMENT_WITH_CONDITIONS |

### D-06: bảng reason đã xác minh trong optimization/planner.py

| Reason | Ý nghĩa |
|---|---|
| NO_TRIGGER | Chưa kích hoạt |
| FORECAST_BELOW_THRESHOLD | Dự báo dưới ngưỡng |
| BUDGET_ZERO | Ngân sách đổi đường bằng 0 |
| NO_SOLUTION | Không có nghiệm đáp ứng policy |
| INVALID_RESULT | Hậu kiểm không đạt |
| NO_IMPROVEMENT | Không đủ cải thiện |
| NO_EFFECTIVE_CHANGE | Không có thay đổi thực tế |
| REROUTED | G0 đề xuất đổi tuyến, không phải SDN APPLIED |

### D-07: phạm vi code đã triển khai

PR #13 sửa planner, solver và test; CBC incumbent tại time-limit được phân loại Feasible; mặc định accept_feasible=true, max_gap chưa khóa. Hiện planner từ chối Feasible nếu max_gap được đặt vì chưa có gap đo được. Không tuyên bố hỗ trợ đo gap. Không thêm trường wire, không sửa hash/config để ép PASS. Chính sách chấp nhận nghiệm có gap đo được sẽ chỉ được nghiệm thu nếu có bằng chứng tương ứng.

## 4. Delta hợp đồng và acceptance (không mở rộng wire)

| IF / AC | Diễn giải tiêu chí hiện hữu cần giữ | Trace |
|---|---|---|
| IF-01/03/04/05, AC-R01/N03 | Preflight integrated, role env, actual UTC, ACK/read-back, retry same ID, drain | D-01; TC-R01/R03/N03 |
| IF-06/08/09, AC-D03/M01/M03/I03 | traffic bin = measurement bin +60; origin measurement = origin traffic +60s; đủ L30 causal không padding; H1=48/H5=240 | D-02/08; TC-I02/I03/M05/I06 |
| IF-02/05/07, AC-N01/N04/S01/E01 | canonical mapping, counter/calibration, missing không thành zero | D-03; TC-N01/N03/E01 |
| IF-10/11/12, AC-O01/O02/O03 | tick ID, hash namespace, reason table; Feasible guard và deadline | D-06/07; PR #9/#13, TC-O06/O05 |
| IF-11/12/13, AC-S03/S04/D05 | DecisionBatch ACK trước apply, RoutingState ACK trước ApplyResult; no-op không FlowMod thừa/version mới; verified path mới là apply thực | D-01/06/07; TC-I04/S02/S03 |
| IF-14/15, AC-R02/E02/I01 | unresolved delivery, recovery, raw quality; không lấy exit 0 làm benchmark PASS | D-01/04/05; TC-I01/E02/E03 |

Mục Remaining của SDN Integration Profile cần SDN owner cập nhật theo PR #9/#13; không sửa tài liệu thuộc SDN khi chưa bàn giao.

## 5. Bằng chứng đã kiểm tra từ GitHub

| Nguồn | Scope và actual | Trạng thái |
|---|---|---|
| [CI 46281652583](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46281652583) | 302 + 19 + 3; baseline 4aca4e3, theo hồ sơ frozen | Historical contract PASS |
| [CI 46465866548](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46465866548) | 317 module, 19 Data/QA, 3 SDN PG; job success; delta Runner | CI PASS |
| [CI 46593412628 / job 142456545453](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46593412628/job/142456545453) | 322 module PASS, 8 warnings; 19 Data/QA, 3 SDN PG (zero skip); PR merge checkout 31469903c7dfc923c7cbd8eb37003cdd73a0d15d, 5077212 + d3c1d1e | CI PASS, không phải lượt chạy trực tiếp trên 44f8151 |
| [Compare PR merge / main](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/compare/3146990...44f8151) | Không có file khác biệt theo compare; hai merge SHA khác | Content delta reviewed; giữ provenance CI |
| [PR #13](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/pull/13) | merged 44f8151; 3 file thay đổi: planner.py, solver/solver.py, tests/test_conflict_regressions.py | D-06/07 code reviewed |
| TC-I02/03/04 (CI PR #13) | 95→96 history, traffic160=measurement100, H5 fixture 240, [2,1,47] | PASS_CONTRACT |
| TC-I06 | native H5 qua PostgreSQL | NOT_RUN |
| SDN evidence do module báo cáo | 192/192 regression, 14/14 focused, 30/30 executions PG qua 10 lượt, 4/4 canonical, 8/8+7/7 historical; live bootstrap, P1→P2 APPLIED, reverse STALE rejected, 0% ping loss checkpoint | REPORTED; exact release/source/log pending |
| ML 85/85, G0 47/47 local | module báo cáo | REPORTED |

Không cộng test các lượt khác nhau; không suy ra live acceptance từ CI.

## 6. Điều kiện phê duyệt và chuyển gate

- G1: evidence PASS trên checkout kiểm soát; formal sign-off pending. Cần owner xác nhận đúng candidate/final SHA và approval phạm vi H5.
- D-08: hai phương án hợp lệ — chạy TC-I06 hoặc hoãn H5 khỏi G1 bằng phê duyệt rõ phạm vi. QA khuyến nghị hoãn nếu chặn H1 pilot nhưng chưa có quyết định chọn; không tự đánh dấu PASS.
- G2: PREPARATION_ONLY. Nhánh perf/sdn-snapshot-pipeline hiện có 3 commit ahead, 17 behind main; chờ release SDN, review hội tụ và regression chung. Không merge lặp các nhánh tổ tiên.
- Trước mở pilot: native launcher và target preflight đạt, thống nhất readiness/ACK, profile actual UTC, criteria dừng/recovery, owner approval và G1 formal sign-off trong scope được duyệt.
- Sau mở pilot: G2 mapping/delivery/calibration, G3 H1 latency, G4 TC-I01 và kiểm tra độ tin cậy; khóa D-02/D-03/D-07 theo evidence. G5 chỉ sau G1–G4 và D-04 protocol lock. G6 nghiệm thu kết quả.
- Không có quyết định CLOSED. Không chạy live hoặc benchmark dựa trên biên bản này.

## 7. Phê duyệt chung

QA đã cho phép chuyển sang tổng hợp/phê duyệt và dừng mở rộng hợp đồng. Đây không phải chữ ký thay các owner hoặc approval chạy live. Các owner cần xác nhận nội dung tại mục 3, phạm vi, exact SHA/config, ngày UTC, evidence và điều kiện còn mở. Runner cần xác nhận riêng thay vì chỉ báo cáo đề xuất; G0/Data/SDN xác nhận đầy đủ bảng reason; G0 xác nhận D-05 theo phạm vi toàn nhóm; ML/Data/Runner/QA quyết định TC-I06 hoặc hoãn. Sau khi có approval, chuyển AGREED/AGREED_WITH_CONDITIONS theo từng mục, cập nhật signoff records và hồ sơ baseline mới; không ghi đè lịch sử.

**Kết luận:** 6/6 module kỹ thuật đã gửi phản hồi hoặc đề xuất; 8/8 có phương án đồng thuận về định hướng, chưa phát hiện phản đối wire mới. Formal sign-off và integration readiness vẫn chưa hoàn tất.

