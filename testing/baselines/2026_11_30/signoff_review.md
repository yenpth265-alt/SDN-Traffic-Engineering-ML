# Rà soát xác nhận baseline kiểm thử chung — 30/11/2026

**Trạng thái:** DỰ THẢO RÀ SOÁT — BASELINE CANDIDATE, OWNER SIGN-OFF PENDING.   
**Phạm vi:** G1 (unit/contract/PostgreSQL), chưa nghiệm thu runtime G2–G6.   
**Baseline lịch sử:** `main@29b95149e728078fd8f1840ffd021afb37536c7f`; checkout đã xác nhận trước đây `9da1570bf2430617dc74aa611896522e8b2ec5e5`.   
**Ứng viên checkout cập nhật:** [`main@4aca4e3dce888f56c961f56b2d3ff697fbb56103`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/commit/4aca4e3dce888f56c961f56b2d3ff697fbb56103). Không ghi đè frozen baseline 28/11.
   
## 1. Hồ sơ phản hồi đã tiếp nhận

| Vai trò | Người/nguồn xác nhận | Kết luận phản hồi | Trạng thái QA |
|---|---|---|---|
| Network | Không có bản ghi owner; rà soát kỹ thuật được chuyển qua QA | APPROVED kỹ thuật IF-02–05, IF-14–15 | OWNER_PENDING; cần xác nhận bản sửa Network trên SHA mới |
| Data | QA chuyển tiếp: phía Data đồng ý baseline QA quyết định; chưa có tên cá nhân/thời gian | Đồng ý baseline | APPROVED_RELAYED; cần hồ sơ định danh và xác nhận delta G0/H5 |
| ML | Team ML | CHANGES_REQUIRED IF-08/09; H1/H5 | H5 artifact đã merge, còn config/evidence và kiểm thử H5 thực tế |
| Optimization | Không nêu tên; phản hồi 28/11 | CHANGES_REQUIRED IF-10/11/12 | PR #9 merge và CI PASS; chờ xác nhận lại, quyết định mở |
| SDN | An – SDN | APPROVED G1 trên checkout 9da1570 | APPROVED_RECORDED (checkout cũ); cần xác nhận delta G0 và test timestamp mới |
| Runner | Chưa có phản hồi | NOT_RECEIVED | OWNER_PENDING |
| QA | Chưa có sign-off chính thức checkout mới | PENDING | Kiểm tra kỹ thuật PASS; chưa khóa |

Chỉ coi các phản hồi là phạm vi đã nêu; không suy diễn đồng thuận từ commit hoặc trạng thái CI.

## 2. Đối chiếu thay đổi và bằng chứng

- Network: `687de78` (CF-30 loss guards), `e946eef` (CF-32 outbox crash recovery/write-ahead). AC-N01–04 và AC-I01: owner, live ACK/read-back, mapping, calibration và family registry còn chờ theo D-01, D-03, D-04, D-05. Cần xác nhận delta; không xem unit PASS là live delivery.
- Optimization: [PR #9](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/pull/9) đã merge tại `16243e0eff908eb9c100a00d4277ea78d9eb8fce`. Fixture mới dùng flow `0x108`, `0x203`, `0x204`, path `_P1/_P2`, cửa sổ 1 giây; test strict SDN ApplyRequest và Data Decision, missing tick, namespace hash, reason, NO_TRIGGER evidence. Chưa ký owner cho tên reason NO_IMPROVEMENT (hiện code) vs BELOW_IMPROVEMENT, policy Feasible/max_gap và các tham số/timing sau pilot. C09 giữ giá trị code, không coi đã khóa benchmark. Cần SDN cập nhật ghi chú Remaining trong profile sau đối chiếu từng mục.
- ML: [PR #10](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/pull/10) merge `17442c63580ae3a6184925f5b97b13db81ea96bc`. Artifact H5 có tại `ml/saved_models/offline-L30-H5/`; ba đường dẫn do phản hồi nêu (`configs/ml/experimental-h5.yaml`, `testing/reports/ml-h5-artifact-2026-11-28/verification.json`, `testing/baselines/2026_11_28/reference/ml/saved_models/offline-L30-H5/deployment.yaml`) chưa có ở checkout ứng viên. H5 metadata ghi MAE pooled validation = 0.05829789718631269 Mbps; đây không phải kết quả live. H1 tiếp tục là deployment mặc định; H5 đề xuất experimental riêng.
- SDN: `4aca4e3` sửa test so sánh timestamp dưới dạng UTC instant, không thay đổi controller runtime. Xác nhận An vẫn được lưu ở đúng checkout cũ; yêu cầu xác nhận delta.
- Data: cần rà soát Decision/forecast schema đối với thay đổi G0 và H5.
- Runner: cần xác nhận D-01/D-02, IF-01/02/10/12/14/15, C06/C10/C13; chứng minh có thể chọn deployment riêng H1/H5 và đăng ký run nhất quán, giữ các mục live ở G2/G3.
   
## 3. CI chính xác trên checkout ứng viên

[Workflow 46281652583](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46281652583), [job 141404973647](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46281652583/job/141404973647): SUCCESS, 29/11/2026 UTC. Ubuntu/Python 3.11/PostgreSQL 17.12, database dùng riêng.

| Hạng mục | Actual | Trạng thái |
|---|---|---|
| Module regression | 302 passed, 7 warnings | PASS |
| Data/QA | 19 tests, OK | PASS |
| SDN PostgreSQL | 3 tests, OK, zero skip theo workflow | PASS |
| Migrations | 001–004 | PASS |
| TC-I02 | 95 tại as_of, 96 sau refresh, 97 trong DB | PASS |
| TC-I03 | traffic 160 = measurement 100, H5 fixture 240 dòng | PASS_CONTRACT |
| TC-I04 | state_version=2, APPLIED=1, KEPT=47; stale/expired guard | PASS_CONTRACT |
| TC-I05 | L30, STALE và PostgreSQL | PASS_CONTRACT |
| Model H5 trong loop thực tế | Chưa có bằng chứng CI riêng | NOT_VERIFIED |
| G2–G6 live | Chưa xác nhận | PENDING |

CI không chứng minh live OVS, Network delivery hoặc H5 model thực tế.

## 4. Delta pins cần cập nhật khi chốt phiên bản mới

74/78 source pins và 17/20 producer fixture pins giữ nguyên so với manifest 28/11. 20/20 frozen fixture copies vẫn khớp pin lịch sử. Cần tạo mốc kế tiếp và pin nguồn mới, không sửa lịch sử để báo cáo khớp giả.

| Source path | Blob cũ | Blob ứng viên |
|---|---|---|
| `network/traffic_generator/correlate_traffic.py` | `779219e5e1d1e80c6611dcc6906bd319b94c295b` | `78583540fcbaaaf87d650fce98fcd378baf2082f` |
| `optimization/planner.py` | `b808ad9a5a706036947dc93d548f5d2de3d2aacf` | `71a5d6bf31981c48f4310ed89c3c3f7a0e9bc9ec` |
| `optimization/result_serializer.py` | `fec0e49f41d0188aad6fb6f71abca091bc618909` | `c14ea7217f2b4833d0f0f8d4ab6189ac3961b970` |
| `sdn/tests/integration_postgres_v14.py` | `c6562e5de3703aeac4c570336c80fda736531334` | `ba4cbeee697901a9cdaed46192769aa74d1143ae` |

| Producer fixture | Blob cũ | Blob ứng viên |
|---|---|---|
| `optimization/fixtures/wire/apply_request_reroute.json` | `826f245b615ad421b40b4e93d056fb16625bc98c` | `c12616fcc3e85018a62059674edaf3e253bf07da` |
| `optimization/fixtures/wire/decision_batch_wire_reroute.json` | `20d0f0d49138bd4dd5888770f729fc84a0e03bcf` | `7459f4b41eed7cf861722e4d75c21cecc1c0f025` |
| `optimization/fixtures/wire/decision_batch_wire_zero_b.json` | `5116a62a195c29d4fdc504d125a8d0ba9315f998` | `359bb5091dd7cdaf61573c65a346221fa70d8899` |

Kiểm lại byte SHA-256, size, nguồn fixture và validator ở lần đóng baseline mới: Git blob SHA là chứng cứ đối chiếu, không thay cho SHA-256 bytes.

## 5. H5 experimental — đề xuất bổ sung vào manifest/kế hoạch

| Tham số | H1 deployment | H5 experimental |
|---|---|---|
| Model artifact | `ml/saved_models/offline-L30-H1/` | `ml/saved_models/offline-L30-H5/` |
| L/H/Δ | 30/1/1s | 30/5/1s |
| Dòng history | 1440 | 1440 |
| Dòng forecast/tick | 48 | 240 |
| Phương pháp G0 | mean H=1 | mean H=5 (cần ML/G0/QA chốt) |
| run_id | Riêng | Riêng |
| Traffic, seed, config ngoài horizon/model | Cùng schedule và seed trong từng cặp đối chứng | Cùng schedule và seed trong từng cặp đối chứng |
| Kết quả | Baseline chính | Experimental, không thay thế H1 |

H5 model SHA-256 theo metadata: `4c65aaed87073901889489c8ee216fa91f1dd106161438793a074c168d26fb27`; ML config SHA-256: `7b479afe521483de9a187ca769a08016cfcac668c06deea289b26a4f0db7fd22`. Kiểm tra hash bytes/load/inference, Data READY=240, G0 binding đúng H và phép mean, không fallback hoặc padding. TC-I03 regression không thay cho bằng chứng model H5. Chưa khóa seed family hoặc benchmark protocol.

H5 artifact Git pins ứng viên:

| Path | Git blob SHA | Bytes |
|---|---|---:|
| `ml/saved_models/offline-L30-H5/.gitattributes` | `4f7fc3ef1406bfab189a4a14744c344f36d77d9a` | 29 |
| `ml/saved_models/offline-L30-H5/MODEL_CARD.md` | `6d0e2773a31dee19c7743e50db9254f35cb5e481` | 659 |
| `ml/saved_models/offline-L30-H5/deployment.yaml` | `9ac885eca6241340a1c45626fd6b5c506ed76a81` | 1631 |
| `ml/saved_models/offline-L30-H5/metadata.json` | `2d4f7dc3054ee757209d12c7df30f023700289ee` | 2470 |
| `ml/saved_models/offline-L30-H5/ml_config.json` | `3cb944f7ca544a681c49a7e914244cd228d9838a` | 3228 |
| `ml/saved_models/offline-L30-H5/model.joblib` | `2535e92059603126702d7d411b6a8b15067aa1b4` | 91569314 |
| `ml/saved_models/offline-L30-H5/requirements-lock.txt` | `9a2d881985208be3ae07b0157c75a96b700dc494` | 95 |
| `ml/saved_models/offline-L30-H5/validation.json` | `6df0af29ff3c0677b321571ed242c6de1625ed10` | 2737 |

## 6. Điều kiện khóa baseline G1

1. Chốt checkout ứng viên và xác nhận các thay đổi nguồn/fixture.
2. Network owner xác nhận C01/C06/C10/C11/C12 và CF-29–32 ở SHA ứng viên; Data xác nhận có định danh; SDN xác nhận delta.
3. Optimization xác nhận PR #9 đã giải quyết các blocker; thống nhất reason, policy Feasible/max_gap hoặc ghi rõ phạm vi hoãn/kế hoạch và người duyệt.
4. ML, Optimization, Runner và QA thống nhất H5 experimental, cung cấp deployment/cấu hình, evidence thử nghiệm H5 trên checkout chính thức; ML xác nhận lại hoặc đồng ý phạm vi loại trừ khỏi G1.
5. Runner sign-off hợp đồng, QA sign-off phần tổng hợp; không giả định các hạng mục live đã PASS.
6. Tạo phiên bản baseline mới cùng fixture index, pin và evidence chính xác. Ghi người phê duyệt, tên vai trò, decision IDs, commit/config hash, thời điểm UTC, link bằng chứng, kết luận và các điểm chuyển gate sau.

**Hiện trạng:** BASELINE_CANDIDATE_VERIFIED; OWNER_SIGNOFF_PENDING; G1_CONTRACT_EVIDENCE_PASS; G2_PREPARATION_ONLY; PASS_SYSTEM=false. Không sửa decision_log/manifest frozen, không khóa baseline và không merge khi chưa đủ xác nhận.

### Ghi chú khi lập baseline kỹ thuật 30/11

Checkout chính thức kỹ thuật vẫn 4aca4e3; hồ sơ sign-off chưa hoàn tất. Bản rà soát này ghi lại phản hồi đã nhận, không thay bản ghi owner. Hotfix G2 008587c là nhánh chưa merge và không thuộc checkout hiện tại. Ba fixture G0 đã tính lại SHA-256 trong source_manifest. H5 profile do QA bổ sung tại experimental; chưa có kết quả thực thi mới.

### Update sau khi QA thực thi TC-M05

TC-M05 PASS_LOCAL_REPORTED 1/1 (22.40s), Windows/Python 3.11.15; [evidence](evidence/tc_m05_local_20261130.log). Các ghi nhận NOT_RUN ở phần rà soát ban đầu phản ánh thời điểm trước khi chạy. TC-I06, owner approvals và G2 live không đổi.
