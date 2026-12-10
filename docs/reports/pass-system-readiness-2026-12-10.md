# Rà soát điều kiện PASS_SYSTEM · 10/12/2026

**Trạng thái · `PASS_SYSTEM` đã ký cho `bf6f98c4fda2d31cf696fa52327818b4010826c9`.**

## Đợt rà ban đầu

Ứng viên kỹ thuật được đối chiếu là `6fc727af4f096851482134a2804bfa0020745684`. Phạm vi đang rà là H1 với ngưỡng còn lại 400 ms trên Xeon 6975P-C. H5 giữ phạm vi thực nghiệm D-08. Biên bản đóng đề tài ghi các giới hạn của bàn giao. Kế hoạch nghiệm thu vẫn yêu cầu mọi ca bắt buộc đạt mức bằng chứng phù hợp, không còn blocker/major trong phạm vi và có phê duyệt theo vai trò trên ứng viên. [Tiêu chí](../../testing/baselines/2026_11_30/acceptance_criteria.md) · [Kế hoạch kiểm thử](../../testing/baselines/2026_11_30/test_plan.md) · [Quyết định đóng đề tài](project-closeout-2026-12-10.md)

## Đối chiếu G1–G6

| Gate | Bằng chứng truy được | Trạng thái khi rà |
|---|---|---|
| G1 · Hợp đồng | CI trên đúng ứng viên đạt 475 regression, 21 ca PostgreSQL và 3 ca SDN–PostgreSQL, 0 skip ở nhóm SDN–PostgreSQL. Log áp dụng migrations 1–5. TC-I06 dùng model H5 thật và đọc lại 240 hàng `READY`. D-06, D-07 và D-08 đã có quyết định kỹ thuật. [CI](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48361098533) · [Nhật ký quyết định](../../testing/baselines/2026_11_30/decision_log.md) | Có bằng chứng kỹ thuật. Cần phê duyệt ứng viên theo quy tắc ký áp dụng cho release. |
| G2 · Launcher, Network, S0 | S0 `s0-48121157660` có 72/72 lượt hợp lệ. Audit TC-I01 ghi 6 switch, 48/48 probe khởi tạo, 48 route `VERIFIED`, 8 sender, 8 receiver, 24 link/bin, replay và read-back. Regression kiểm khởi động thiếu URL/key và phân biệt dry-run. [S0](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48121157660) · [Audit TC-I01](../../testing/baselines/2026_11_30/evidence/gate_evidence_47612935023.txt) · [Regression Launcher](../../integration/tests/test_launcher.py) | Có bằng chứng native cho khởi tạo và vòng đời bình thường. Với yêu cầu TC-S01X, cần trace chi tiết cho P1/P2, chiều ngược và luồng ngoài batch nếu các assertions này được yêu cầu ở mức native riêng. |
| G3 · Dữ liệu và ML | Có 120 lịch với 60 train, 30 validation, 30 test. Hồ sơ kiểm seed và fingerprint tách split, TC-I02 kiểm dữ liệu nhân quả, TC-I01 kiểm L30 và chính sách bỏ tick, F01/F04 kiểm thiếu lịch sử. [Nguồn lịch và D-04](../../testing/baselines/2026_11_30/decision_log.md#đối-chiếu-nguồn-lịch-cho-g3g5--09122026) · [TC-I01](../../testing/baselines/2026_11_30/evidence/tc_i01_live_20261206.md) | AC-N02 và phần họ lịch của AC-M02 **bị chặn**. Chưa có `schedule_id → parent_family_id` từ nguồn sinh cho đủ 120 lịch. |
| G4 · G0, SDN, lỗi và phục hồi | Có native cho F01/F03, F05–F08 trong phạm vi từng hồ sơ và F09–F12. F02 có PostgreSQL ingress. F04 kế thừa F01 và regression warm-up. Hồi quy có CBC timeout với incumbent, journal/replay, ACK mất và expiry. [Hồ sơ các lỗi](release-closure-2026-12-09.md) · [Hồ sơ F09–F12](../../testing/baselines/2026_11_30/evidence/tc_f09_f12_live_20261208.md) · [Regression recovery](../../integration/tests/test_runner_lifecycle_recovery.py) | Mức bằng chứng khác nhau theo nhánh. Cần chốt danh sách ca live bắt buộc, đặc biệt recovery khi journal còn pending qua restart/drain và F08 có incumbent. Nhánh F03 với ngưỡng thật có bằng chứng PostgreSQL, còn pilot native dùng ngưỡng mô phỏng. |
| G5 · Benchmark | 30 khối, 150 lượt H1 M0–M4 hợp lệ, khớp hiệu chuẩn và có 100% độ phủ packet/fabric. 30 lượt M3-H5 cùng lịch và hiệu chuẩn có bằng chứng lưu riêng. [Manifest G5](../../testing/baselines/2026_11_30/evidence/g5-h1-archive/manifest.json) · [Manifest H5](../../testing/baselines/2026_11_30/evidence/h5-archive/manifest.json) | Bằng chứng thực thi đạt trong tập đã chạy. Phần khóa độc lập theo họ và kế thừa kết quả vẫn phụ thuộc D-04. |
| G6 · Phân tích và release | G6 đã duyệt cho 30 lịch H1. Phân tích H5–H1 có 30 cặp hợp lệ với giới hạn về họ lịch được công bố. [G6](g6-final-analysis.md) · [Kết quả H5–H1](project-handoff.md#kết-quả-h5-a-đến-h5-c) | Thiếu quyết định release ghi tên người phê duyệt, UTC, SHA/profile/hash, bằng chứng kế thừa và trạng thái cuối của các phát hiện. Hồ sơ chữ ký ngày 30/11 thuộc ứng viên cũ. |

## Kiểm tra bổ sung trong đợt rà này

- **Kiểm lại 2.419.200 dòng của ZIP lịch** có SHA-256 `25efaa3679ad921fd7bdd55beee5b07bbdd957ae759a85bb5e790f1485c5cf4c`. Mỗi lịch đủ 420 bin × 48 luồng. Không có seed hoặc chuỗi nhu cầu giống hệt xuyên split. Header CSV thiếu `parent_family_id`. Hash tệp model và `ml_config.json` của H1/H5 đều khớp khai báo deployment. [ZIP lịch](../../network/traffic_schedules/demand_plan.zip) · [Deployment H1](../../ml/saved_models/offline-L30-H1/deployment.yaml) · [Deployment H5](../../ml/saved_models/offline-L30-H5/deployment.yaml)
- **133 ca hồi quy đạt** trên ứng viên với Python 3.11 và bộ thư viện khoá trong CI. Phạm vi gồm launcher và plan, ACK/replay/recovery của Runner, CBC timeout có incumbent và hậu kiểm, kiểm epsilon và chuẩn hóa ML/G0, reset/missing và tính lại chỉ số. Đây là kiểm tra hồi quy cục bộ. [Hồi quy Runner](../../integration/tests/test_runner_lifecycle_recovery.py) · [Hồi quy G0](../../optimization/tests/test_conflict_regressions.py) · [Hồi quy benchmark](../../testing/tests/test_benchmark_tools.py)
- **33 ca kiểm thêm về hợp đồng G0–SDN, restart SDN và audit Runner đạt khi chạy lại.** Lần đầu trên Windows cục bộ, một ca MILP trả `KEPT` thay vì `APPLY_REQUESTED`. Ca riêng đạt khi chạy lại, lặp cùng fixture 30/30 lần ra `APPLY_REQUESTED`, và chạy lại cả nhóm đạt 33/33. Chưa xác định nguyên nhân lần trượt. CI Ubuntu trên ứng viên và pilot Xeon đều có bằng chứng reroute đã xác minh. [Ca hợp đồng MILP](../../optimization/tests/test_optimization_sdn_contract.py)
- **Launcher thực đã từ chối 3/3 biến thể cấu hình** khi gọi với `--execute` và fixture lập lịch tổng hợp. Thiếu URL demand, thiếu URL telemetry hoặc thiếu `DATA_API_KEY` đều thoát mã 1 đúng nguyên nhân. Bản đối chứng chỉ kiểm cấu hình, thoát 0. Không có manifest đã bind hay tệp tiến trình mới trong cả bốn lượt. Phần ca âm startup TC-R03 có bằng chứng CLI trên ứng viên. [Kết quả CLI](../../testing/baselines/2026_11_30/evidence/pass_system_launcher_preflight_20261210.json) · [Launcher](../../integration/orchestration/launcher.py)
- **Đối chiếu 11.160 SHA-256 của tệp thô** trong các ZIP theo `raw_sha256` của bản tóm tắt cùng block và attempt. Có 9.300 tệp cho 150 lượt H1 và 1.860 tệp cho 30 lượt H5-C. Tất cả 180 lượt có verdict `VALID`, độ phủ packet/fabric 100% và hiệu chuẩn `s0-48121157660`. Tính lại trung bình G6 từ các tóm tắt và toàn bộ 150 chênh lệch chỉ số của 30 cặp H5−H1 đều khớp báo cáo trong độ chính xác đã công bố. [G5/H1](../../testing/baselines/2026_11_30/evidence/g5-h1-archive/manifest.json) · [H5](../../testing/baselines/2026_11_30/evidence/h5-archive/manifest.json) · [30 cặp H5−H1](../../testing/baselines/2026_11_30/evidence/h5_c_pairs_20261209.csv)
- **Tính lại trực tiếp từ tệp thô của cặp `S1_seed16`** bằng validator trên ứng viên với hạn gói 0,5 giây. M3-H1 `ci-g5-48141036116-1-m3` và M3-H5 `ci-h5-c-b01-48256291881-1-m3` đều `VALID` với độ phủ 100%. Bảy giá trị đều khớp bản tổng hợp, gồm số gói gửi, số gói nhận duy nhất, loss, goodput, MLU mean/p95 và delay p95. [Validator](../../testing/scripts/validate_results.py)
- **Đối chiếu 7.516 DecisionBatch M3** trong 60 lượt H1/H5. Mỗi kết quả có 48 dòng, số luồng `APPLIED` không vượt số luồng được đề nghị đổi và mỗi batch đề nghị tối đa 4 luồng. Có 7.184 batch giữ cả 48 luồng và không tăng version. 332 batch có đổi tuyến đã xác minh và tăng version đúng một lần. Tất cả 60 lượt có 48/48 probe khởi tạo, read-back `VERIFIED` và terminal `FINALIZED` không còn pending. Phạm vi probe khởi tạo khác phạm vi probe từng P1/P2 của TC-S01X. [Đối chiếu trước đó](release-closure-2026-12-09.md)

### Hai batch PARTIAL trong benchmark H1

| Lịch và tick | Kết quả kiểm read-back | Diễn biến sau batch |
|---|---|---|
| `S2a_seed19`, cutoff 252 | 3 `APPLIED` với `DEADLINE_MISSED`, 1 `ROLLED_BACK` với `VERIFY_TIMEOUT`, 44 `KEPT`. Version lên 7. | `PENDING_APPLY` → `SKIPPED_IN_FLIGHT` → hai tick `SKIPPED_BACKPRESSURE` → `NO_TRIGGER` ở cutoff 256. [Artifact gốc](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141128561/artifacts/16244271497) |
| `S2a_seed17`, cutoff 215 | 2 `APPLIED` với `DEADLINE_MISSED`, 1 `ROLLED_BACK` với `VERIFY_TIMEOUT`, 45 `KEPT`. Version lên 7. | `PENDING_APPLY` → `SKIPPED_IN_FLIGHT` → hai tick `SKIPPED_BACKPRESSURE` → `NO_TRIGGER` ở cutoff 219. [Artifact gốc](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141128301/artifacts/16211630294) |

Hai lượt được giữ trong benchmark với read-back hợp lệ và terminal không còn pending. SDN ghi `DEADLINE_MISSED` khi kết quả hoàn tất sau hạn để lưu trạng thái tuyến thực đã xác minh. Đã chạy lại 5 ca SDN về chặn ghi khi quá hạn, hoàn tất sau hạn, rollback, PARTIAL và reconcile, cả năm đều đạt. Hai artifact bổ sung bằng chứng native cho pending và phục hồi khi tiến trình tiếp tục chạy. Ca restart có journal đang pending vẫn thiếu trace native riêng. [Xử lý deadline SDN](../../sdn/controller/decision_handler.py) · [Hồi quy SDN](../../sdn/tests/test_phase4_decision_and_snapshot.py)

### TC-I01 trên đúng ứng viên

Run `48361870034` có **2/2 pilot đạt** trên H1/M3, `S1_seed11`, deadline gói 0,5 giây và Xeon 6975P-C. Mỗi pilot có 330/330 Snapshot trong 200 ms, 330/330 tick vào Optimization còn ít nhất 400 ms, 330 batch Forecast `READY`, 328 DecisionBatch và 4 batch đổi tổng cộng 16 luồng đã xác minh. PostgreSQL `ok`, Runner `FINALIZED` và validator `VALID` với 100% độ phủ packet/fabric. Các job trước đó trên EPYC 9V74/7763 dừng ở preflight trước khi chạy lab. [Run native](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48361870034)

| Pilot | Run ID và thời gian còn lại nhỏ nhất | Bằng chứng |
|---|---|---|
| 1 · attempt 2 | `ci-h1-m3-48361870034-2-1` · 608,417 ms | [Job](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48361870034/job/148511322254) · [Artifact](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48361870034/artifacts/16312563449) |
| 2 · attempt 3 | `ci-h1-m3-48361870034-3-2` · 579,085 ms | [Job](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48361870034/job/148520849515) · [Artifact](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48361870034/artifacts/16315556759) |

Model và cấu hình dùng chung gồm `model_sha256=cc3e7a24a5ad9f2e39471efca210650b1f6562cc06505c06592f9404970726d1`, `ml_config_hash=27a1e1076203b06b3ce4fbbf6eeb9df3d2526a62315b5479d43e3c6c1ea96887`, `optimizer_config_hash=sha256:8df92c41eb2db5f266e05e2431347d7dde6094d9ccd2f7caa19cc7e951106a60` và hiệu chuẩn `s0-48121157660`.

Hash cấu hình gắn với `run_id` của pilot 1 là `5e4a510c5782741b73900603f7733eb1c3c8e6dd06180532d7ffc54fa3f084c8`, của pilot 2 là `5476596936879b6b0e719dec0ecdb057610c365391c94d77f1c373ba8cee5efb`.

### Phạm vi native có thể kế thừa

Hồ sơ SDN standalone có counter OVS và traffic chạy thật khi đổi `0x103` theo P1→P2→P1, cùng kiểm hold-down. Một báo cáo sau đó ghi có khôi phục 96 hàng demand và drain 8 event qua restart. Các lượt này ở nhánh SDN cũ với bản vá tại worktree và môi trường riêng. Chúng bổ sung lịch sử xác minh, còn ứng viên hiện tại cần bằng chứng cho phần vòng kín và các biến thể chưa có trace tương đương. [Báo cáo P1/P2](../../sdn/DYNAMIC_ROUTING_LIVE_VALIDATION_REPORT.md) · [Báo cáo restart SDN](../../sdn/SDN_FINAL_INTEGRATION_READINESS.md)

| Ca cần thu thêm khi khóa danh sách live | Bằng chứng cần có |
|---|---|
| TC-S01X · AC-S01/S03 | Rule dump và probe thật trước/sau P1→P2→P1, gồm flow có demand bằng 0, chiều ngược và flow ngoài batch. Ghi hold-down theo timestamp xác minh và đối chiếu path/version với PostgreSQL. |
| Recovery qua restart · AC-M03/O04/R02 | Làm gián đoạn khi journal còn pending, phục hồi trên cùng bound manifest và `run_id`. Ghi journal trước/sau, ACK và read-back SQL. Kiểm không phát Apply mới trong khi batch cũ chưa giải quyết, không ghi trùng, rồi xác minh drain và trạng thái cuối. [Lệnh recovery của Runner](../../integration/orchestration/runner.py) |
| F08 có incumbent và F03 ngưỡng thật | Nếu cần live riêng, F08 phải ghi hậu kiểm nghiệm, deadline và Apply hoặc giữ tuyến đúng chính sách D-07. F03 phải quan sát STALE theo cấu hình phát hành và xác nhận không Apply ở tick đó. [Danh mục ca](../../testing/baselines/2026_11_30/test_cases.md) |

## Các mục cần xử lý trước khi ghi verdict

| Mục | Hiện trạng | Điều kiện đóng |
|---|---|---|
| D-04 · AC-N02, AC-M02, AC-E02 | **Bị chặn vì thiếu dữ liệu nguồn.** Tính tách họ giữa các split chưa xác minh. | Có nguồn sinh được xác minh và ánh xạ đủ 120 lịch. Kiểm 0 họ xuất hiện ở nhiều split, rồi xác nhận đơn vị độc lập và tính lại phân tích nếu cách nhóm thay đổi. Nếu có họ xuyên split, tạo split theo họ, huấn luyện/chọn lại model và chạy lại phần benchmark bị ảnh hưởng. Nếu nguồn cũ không thể phục hồi, chủ đề tài quyết định có tạo bộ lịch có provenance và chạy lại hay dừng ở phạm vi bàn giao hiện có. |
| Phạm vi phần cứng · D-02 | Bàn giao đã giới hạn trên Xeon 6975P-C. AMD 9V45 có tick chỉ còn 318,113 ms, nên chưa đạt bằng chứng timing cho AMD. Hai CPU khác từng bị preflight từ chối. | Ghi rõ release H1/Xeon trong phê duyệt cuối. Nếu muốn bao gồm AMD 9V45, cần khoanh nguyên nhân và kiểm native trên đúng AMD với ngưỡng 400 ms. [Lượt AMD](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48274338973/job/148200055770) |
| Danh sách live bắt buộc · G2/G4 | Có bằng chứng hợp đồng, regression và native trong các phạm vi ghi ở trên. | Chốt theo từng ca mức bằng chứng yêu cầu và mức kế thừa được phép trên release. Các nhánh bắt buộc ở mức native còn thiếu trace phải chạy đúng ca rồi ghi expected/actual. Kế hoạch hiện hành quy định waiver không được tính là ca đạt. |
| Sổ lỗi và phê duyệt release · G1–G6 | Đợt rà xác định D-04 và mức bằng chứng native là việc cần giải quyết. Kết quả timing AMD là giới hạn phần cứng đã ghi. [Checklist](../../testing/baselines/2026_11_30/readiness_checklist.md) | Đối chiếu tất cả ca bắt buộc với kết quả, ghi fix/retest cho các phát hiện trong phạm vi và xác nhận zero blocker/major. Chủ đề tài chốt cách ghi phê duyệt theo vai trò. Nếu quy tắc release thay đổi sang một đầu mối ký, ghi rõ quy tắc đó cùng SHA, profile, hash, UTC và quyết định cuối. [Hồ sơ ký của baseline 30/11](../../testing/baselines/2026_11_30/signoff_records.json) |

## Chỉ đạo xử lý sau rà soát · 10/12/2026

Runner/QA Thanh Nguyen Duc (`ndtchumoa`) xác nhận là đầu mối duy nhất ký release. Quyết định ký cuối cần ghi SHA, profile, CPU, hash model/config và hiệu chuẩn, giờ UTC, verdict, liên kết bằng chứng và tình trạng blocker/major.

- D-04 dùng bộ lịch mới có họ truy xuất được nếu nguồn cũ vẫn thiếu. Huấn luyện lại H1 và H5, rồi chạy lại 30 khối H1 M0–M4 và 30 lượt M3-H5 trên bộ test mới, ghép cặp theo lịch và phân tích theo họ. Kết quả cũ vẫn là bằng chứng lịch sử của bộ lịch cũ.
- Chạy live TC-S01X và restart Runner khi Apply journal đang pending. F03 và F08 kế thừa bằng chứng hiện có trong phạm vi đã ghi. Hai nhánh F03 ngưỡng thật và F08 incumbent đã có bằng chứng ở mức PostgreSQL hoặc regression tương ứng.
- Phạm vi timing tiếp tục dùng H1 trên Xeon 6975P-C và ngưỡng 400 ms. Phê duyệt cuối chờ đối chiếu các lượt bổ sung và kết quả benchmark mới.

Tiến độ triển khai ghi tại [bộ lịch thay thế D-04](d04-replacement-2026-12-10.md) và [bằng chứng TC-S01X/restart](native-acceptance-2026-12-10.md).

## Bằng chứng dùng để ký

- **D-04, G3/G5/G6.** Bộ thay thế có đủ 120 ánh xạ cho 20 họ, với 0 họ xuất hiện ở nhiều split. Đã huấn luyện lại cả hai model và hoàn thành 30 khối H1 M0–M4 cùng 30 cặp M3 theo horizon. Phân tích dùng năm họ test làm đơn vị tái mẫu. H5 tiếp tục ở phạm vi thực nghiệm D-08. [D-04 và kết quả benchmark](d04-replacement-2026-12-10.md)
- **G2/G4.** TC-S01X đạt `PASS_LIVE_OVS`, với trace P1 → P2 → P1 và các flow ngoài batch giữ nguyên. Restart Runner khi journal còn pending đạt `PASS_LIVE`, với đúng một batch đã áp dụng, đúng phiên bản và 0 pending sau drain. F03 và F08 dùng lại mức bằng chứng đã duyệt. [Hồ sơ native bổ sung](native-acceptance-2026-12-10.md) · [F03/F08 và phạm vi kế thừa](release-closure-2026-12-09.md)
- **Phạm vi timing.** Bằng chứng 400 ms thuộc profile H1 mặc định trên Xeon 6975P-C, với hiệu chuẩn `s0-48121157660`. Hai model D-04 dùng profile benchmark riêng. Việc đưa model H1 D-04 thành mặc định sẽ cần xác minh lại gate 400 ms trên profile đó. AMD 9V45 tiếp tục ngoài phạm vi timing đã xác minh. [Hồi quy native H1 mặc định](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48361870034) · [Deployment H1 mặc định và hash](../../ml/saved_models/offline-L30-H1/deployment.yaml)
- **Phê duyệt phạm vi.** Thanh Nguyen Duc (`ndtchumoa`) đã duyệt PR #73 và xác nhận không còn blocker/major trong phạm vi H1 mặc định trên Xeon 6975P-C. [PR #73](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/pull/73) · [Tiêu chí release](../../testing/baselines/2026_11_30/acceptance_criteria.md)

## Quyết định ký release

Runner/QA Thanh Nguyen Duc (`ndtchumoa`) ký **`PASS_SYSTEM`** cho [`bf6f98c4fda2d31cf696fa52327818b4010826c9`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/commit/bf6f98c4fda2d31cf696fa52327818b4010826c9). Phạm vi đã ký là **H1 mặc định trên Intel Xeon 6975P-C**, với ít nhất **400 ms còn lại khi vào Optimization**. Runner/QA xác nhận không còn blocker hoặc major trong phạm vi này. H5 và các model D-04 thuộc phạm vi thực nghiệm. AMD 9V45 nằm ngoài phạm vi timing đã xác minh.

- **Thời điểm ghi nhận vào hồ sơ (UTC)** · 2026-12-10 11:55:41 UTC
- **Hiệu chuẩn** · `s0-48121157660`
- **SHA-256 model H1** · `cc3e7a24a5ad9f2e39471efca210650b1f6562cc06505c06592f9404970726d1`
- **Hash cấu hình ML** · `27a1e1076203b06b3ce4fbbf6eeb9df3d2526a62315b5479d43e3c6c1ea96887`
- **Hash cấu hình Optimization** · `sha256:8df92c41eb2db5f266e05e2431347d7dde6094d9ccd2f7caa19cc7e951106a60`
- **Hash cấu hình Network** · `7d1c31a7e4d8ec6e7a4a7807521a9f473644381cf84caa2fc577b998bd344258`

CI sau merge kiểm đúng SHA release. Kết quả gồm 475 ca hồi quy, 21 ca hợp đồng PostgreSQL và 3 ca tích hợp SDN–PostgreSQL, 0 ca bỏ qua ở nhóm SDN–PostgreSQL. TC-I06 đọc đủ 240 hàng H5 `READY` qua PostgreSQL. [Run CI sau merge, attempt 1](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48535224422/job/149112672272)

SHA chạy hai pilot H1 là `efcae2a0e82eeb51f36e7c999bd930face58a1fe`, có cùng Git tree `29f51fd9d65711187842f438b45533619e808ed5` với SHA release. Cả hai pilot chạy `S1_seed11`, đạt 330/330 tick vào Optimization còn ít nhất 400 ms và kết thúc `FINALIZED` với 0 pending. [Run hai pilot H1, attempt 1](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48530382984)

| Pilot | Ngân sách nhỏ nhất khi vào Optimization | Hash cấu hình lượt chạy | Artifact |
|---|---:|---|---|
| 1 | 537,103 ms | `73b424ea83874451ffb49411c05c134eefce1de5f6b751d15102cb6ecd34d014` | [Artifact 1](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48530382984/artifacts/16399557981) |
| 2 | 630,525 ms | `fde0c3d0cbd7dd8bcf6dd0f6c2baa0ab9490e4fb93f55bae5fc013eee04a32af` | [Artifact 2](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48530382984/artifacts/16399183223) |
