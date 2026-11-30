# Baseline kiểm thử chung — 30/11/2026

**Mốc mã nguồn kỹ thuật:** [`main@4aca4e3dce888f56c961f56b2d3ff697fbb56103`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/commit/4aca4e3dce888f56c961f56b2d3ff697fbb56103).  
**Trạng thái:** TECHNICALLY_FROZEN; G1 evidence PASS / formal sign-off PENDING; G2 PREPARATION_ONLY; PASS_SYSTEM=false.

Mốc này đồng bộ Network CF-30/32, Optimization PR #9, ML H5 PR #10 và SDN timestamp test. Giữ nguyên bộ [baseline 28/11](../2026_11_28/README.md) làm lịch sử. Không đưa nhánh hotfix SDN G2 chưa merge vào checkout G1.

| Hồ sơ | Vai trò |
|---|---|
| [baseline_manifest.json](baseline_manifest.json) | Commit/tree, pin nguồn, model, config, CI và trạng thái gate |
| [decision_log.md](decision_log.md) | C01–C16, CF, delta và quyết định vận hành mở |
| [signoff_records.json](signoff_records.json) | Phản hồi nhận được, phạm vi, owner, checkout và trạng thái formal |
| [signoff_review.md](signoff_review.md) | Hồ sơ phản hồi và đối chiếu ngày 30/11 |
| [interfaces.md](interfaces.md) | Hợp đồng producer/consumer |
| [acceptance_criteria.md](acceptance_criteria.md) | Tiêu chí nghiệm thu theo module |
| [test_plan.md](test_plan.md) | Phạm vi và gate |
| [test_cases.md](test_cases.md) | Expected/actual, ca và bằng chứng |
| [fixtures/](fixtures/README.md) | 20 producer files đúng Git blob; 3 fixture G0 cập nhật SHA256; negative variants giữ nguyên và NOT_RUN |
| [evidence/](evidence/README.md) | CI đúng SHA và phân biệt bằng chứng lịch sử |
| [experimental/](experimental/README.md) | Profile H5 riêng và phép kiểm ML–Data schema–Runner–G0, TC-M05 PASS_LOCAL_REPORTED; TC-I06 NOT_RUN |
| [readiness_checklist.md](readiness_checklist.md) | Điều kiện mở G2 và các gate sau |

## Kết quả thực tế
[CI #46281652583](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46281652583) trên đúng SHA pin: 302/302 module, 19/19 Data/QA, 3/3 SDN PostgreSQL zero skip, migrations 001–004. TC-I02 95→96 (97 DB), TC-I03 160→100 và H5 regression 240, TC-I04 [2,1,47]. Đây là bằng chứng controlled contract, không phải live OVS/Network delivery hay inference model H5 thật.

H1 L30/H1 là deployment mặc định; L30/H5 là experimental riêng, chưa thay thế H1, cần sign-off ML/G0/Runner. Các tham số live, seed family, calibration, SLA chưa khóa. Không coi merge/CI là owner approval. Kết quả mới của review branch chưa được cộng vào CI lịch sử.

## Tái xác minh pin

Từ checkout của nhánh hồ sơ này: `python testing/baselines/2026_11_30/verify_baseline.py`. Script đọc Git object, kiểm 97 source pins, 20 producer fixture SHA-256 và 4 negative digest, không chạy module hoặc tuyên bố nghiệm thu.

## TC-M05 — kết quả local ngày 30/11

1/1 PASS (22.40 s) trên Windows, Python 3.11.15, pytest 8.4.2; [terminal evidence](evidence/tc_m05_local_20261130.log) do QA cung cấp. Kiểm H1/H5 model thật trên synthetic L30 snapshot, Data schema, Runner binding và G0 mean. Kết quả này độc lập với CI 302 + 19 + 3; không phải TC-I06 PostgreSQL hoặc nghiệm thu live. H1 vẫn là deployment mặc định; H5 experimental và formal owner sign-off vẫn chờ xác nhận.
