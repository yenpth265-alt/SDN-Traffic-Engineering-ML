# Bàn giao cuối dự án SDN Traffic Engineering ML

Ngày 10/12/2026, Runner/QA Thanh Nguyen Duc chỉ đạo đóng đề tài. H1 là cấu hình mặc định, H5 đã hoàn thành phạm vi thực nghiệm. Quyết định đóng ghi rõ giới hạn D-04 về họ lịch và phạm vi timing trên Xeon 6975P-C. Khi đóng đề tài ban đầu, `PASS_SYSTEM` vẫn chờ đợt nghiệm thu bổ sung. [Quyết định đóng đề tài](project-closeout-2026-12-10.md)

Runner/QA Thanh Nguyen Duc đã ký **`PASS_SYSTEM`** cho `bf6f98c4fda2d31cf696fa52327818b4010826c9` trong phạm vi H1 mặc định trên Xeon 6975P-C, ngưỡng 400 ms. [Quyết định ký PASS_SYSTEM](pass-system-readiness-2026-12-10.md#quyết-định-ký-release)

Ngày 09/12/2026, Runner/QA Thanh Nguyen Duc chốt **G6 đạt trong phạm vi 30 lịch benchmark H1 đã chạy**. Báo cáo G6 được merge vào main tại commit 9c59af84747785b4830d9e137c647bd23348e6d1. Phạm vi nghiệm thu toàn hệ thống vẫn theo tiêu chí PASS_SYSTEM của hồ sơ QA. [PR #59](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/pull/59) · [Sổ quyết định QA](../../testing/baselines/2026_11_30/decision_log.md)

Runner/QA chốt **đóng dự án trong phạm vi 30 lịch H1 đã chạy** ngày 09/12/2026. [Quyết định đóng dự án](../../testing/baselines/2026_11_30/decision_log.md#quyết-định-đóng-dự-án-h1--09122026)

## Bằng chứng nghiệm thu

| Mốc | Phạm vi đã kiểm | Nguồn |
|---|---|---|
| Pilot vòng kín H1 | TC-I01 PASS_LIVE trên cấu hình D-02 đã duyệt. Hồi quy H1/M3 sau F08 đạt ở cả hai pilot đủ chuẩn. | [TC-I01](../../testing/baselines/2026_11_30/evidence/tc_i01_live_20261206.md) · [Run hồi quy](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48111526498) |
| Fault lane | F05 ghi SKIPPED_FORECAST=330 ở mỗi pilot. F08 PASS_LIVE cho timeout mô phỏng, mỗi pilot có 328 batch giữ tuyến và 0 luồng đổi tuyến. | [Hồ sơ F05/F08](../../testing/baselines/2026_11_30/evidence/tc_f05_f08_live_20261208.md) · [Run F08](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48100842193) |
| S0 | Mapping OVS/veth khớp hai đầu của 16 liên kết. Có 72/72 lượt hiệu chuẩn tải thấp hợp lệ, cho phiên bản s0-48121157660. | [Run S0](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48121157660) · [Artifact hiệu chuẩn](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48121157660/artifacts/16194807986) |
| G5 | Khối thử S1_seed16 đạt. Ma trận sau đó có 30/30 khối M0–M4 và 150/150 lượt hợp lệ, độ phủ packet/fabric 100% trên sáu scenario và seed test 16–20. Danh mục đối chiếu ghi 9.300 tệp thô. | [Khối thử](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48127174994/attempts/3) · [Ma trận](../../testing/baselines/2026_11_30/g5_seed16_20_protocol.json) · [Danh mục 30 bộ log, dữ liệu thô và tóm tắt](../../testing/baselines/2026_11_30/decision_log.md#kết-quả-30-khối-g5-seed-1620--09122026) |
| G6 | Runner/QA chốt đạt cho tập benchmark G5. Báo cáo ghép M3 với M1 và M2 theo cùng scenario và seed, mỗi phép so sánh có 30 cặp. | [Báo cáo phân tích](g6-final-analysis.md) |

## Kết quả M3 trên 30 lịch

| So sánh | Δ goodput | Δ loss | Δ MLU p95 | Δ delay p95 | Δ đổi tuyến/lượt |
|---|---:|---:|---:|---:|---:|
| M3 − M1 | −0,005 Mbps | +0,008 điểm % | +0,00156 | +0,234 ms | −3,633 |
| M3 − M2 | +0,041 Mbps | −0,089 điểm % | +0,00027 | +0,753 ms | −0,333 |

Chênh lệch goodput so với M2 tập trung ở S5, đặc biệt ở `S5_seed17` (+1,303 Mbps). Trung bình trên năm scenario ngoài S5 là −0,004 Mbps. Dữ liệu thiếu `parent_family_id`, nên báo cáo dùng năm nhóm seed tạm cho phân tích độ nhạy. Suy luận trên các họ lịch cần xác minh nguồn sinh và tính độc lập giữa các họ. [Kết quả từng lịch](g6-final-analysis.md#chi-tiết-từng-cặp-lịch)

## Kết quả H5-A đến H5-C

**Hệ thống vận hành vòng kín (TC-I01 PASS_LIVE) và đã được đánh giá trên 30 lịch H1, tổng 150 lượt M0–M4 hợp lệ. H5 đã chạy native. Dữ liệu 30 cặp chưa cho thấy H5 cải thiện hiệu quả định tuyến nhất quán.** H1 là cấu hình mặc định và kết quả H5 thuộc phạm vi thực nghiệm D-08. [Cập nhật D-08](../../testing/baselines/2026_11_30/decision_log.md#cập-nhật-d-08-sau-h5-a-đến-h5-c--09122026)

| Mốc | Kết quả | Bằng chứng |
|---|---|---|
| H5-A | TC-I06 PASS_CI trên PostgreSQL 17. Model H5 thật dùng 1.440 hàng lịch sử để tạo 240 hàng READY. Replay chèn 0 hàng, payload đổi trả 409 và G0 lấy trung bình trên H=5. | [Log TC-I06](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48249255468/job/148115281943#step:9:1) |
| H5-B | Hai pilot H5/M3 `S1_seed11` trên Xeon 6975P-C đạt D-02. PostgreSQL xác nhận 326 và 325 batch READY, mỗi batch 240 hàng. Forecast p95 lần lượt 97,1 ms và 98,8 ms. Toàn bộ tick vào Optimization đạt ngân sách còn lại ≥400 ms. | [Pilot 1](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48250358871/job/148126389665) · [Pilot 2](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48250358871/job/148119540892) · [PR #64](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/pull/64) |
| H5-C | 30 lượt M3-H5 ghép với 30 lượt M3-H1 của G5. Mỗi cặp khớp lịch, seed, SHA-256 lịch và hiệu chuẩn `s0-48121157660`. Hai phía đạt độ phủ packet/fabric 100% ở ngưỡng gói 0,5 s, với 22/30 cặp trùng model CPU. | [Run H5-C](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48256291881) · [CSV từng cặp và artifact nguồn](../../testing/baselines/2026_11_30/evidence/h5_c_pairs_20261209.csv) |

| Chỉ số | Trung bình H5 − H1 | Phân vị tham khảo 2,5%–97,5% |
|---|---:|---:|
| Goodput duy nhất | −0,015 Mbps | −0,057 đến +0,027 Mbps |
| Mất gói | +0,017 điểm % | −0,056 đến +0,078 điểm % |
| MLU p95 | +0,00008 | −0,00076 đến +0,00157 |
| Trễ gói p95 | +0,234 ms | −0,324 đến +0,680 ms |
| Đổi tuyến đã xác minh | −0,633 lượt/run | −1,267 đến +0,067 lượt/run |

H5 có goodput cao hơn trên 12/30 lịch. Trung bình theo scenario, goodput tăng ở S4 và S5, giảm ở bốn scenario còn lại. Các phân vị lấy từ 3.125 cách tái mẫu năm nhóm seed theo cách đánh giá G6. H1 lấy từ các lượt đã lưu ở G5. Phân tích độ nhạy mang tính thăm dò vì quan hệ giữa các họ lịch chưa được xác minh. [Phương pháp G6](g6-final-analysis.md#độ-nhạy-và-giới-hạn-về-họ-lịch)

## Tra cứu và tái kiểm tra

1. Lấy ma trận G5 và checkout thực thi. Đối chiếu SHA-256 ma trận và lịch, thứ tự phương pháp, hiệu chuẩn và attempt với bản ghi G5. [Checkout thực thi](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/commit/b948d93633d63217dcf56828247e2ba6dfb2a541)
2. Từ bảng G5, chọn đúng run và attempt, rồi lấy artifact log/dữ liệu thô và artifact tóm tắt. GitHub Actions giữ artifact theo thời hạn của từng run. Khi cần lưu bằng chứng lâu hơn, lưu bản ZIP cùng SHA-256, manifest và định danh run/attempt.
3. Từ checkout tương ứng, chạy `python -m testing.scripts.validate_results <run_dir> --packet-deadline-s 0.5` với từng thư mục dữ liệu của một lượt. Đối chiếu `VALID`, độ phủ, số liệu tóm tắt và khóa ghép `schedule_id` với báo cáo G6. [Kế hoạch kiểm thử](../../testing/baselines/2026_11_30/test_plan.md)
4. Với H5-C, dùng định danh lượt và liên kết artifact H1/H5 trong CSV để đối chiếu từng cặp. Cột `loss_pp` tính bằng điểm phần trăm. Các cột chỉ số trong CSV đều lấy H5 trừ H1. [CSV 30 cặp](../../testing/baselines/2026_11_30/evidence/h5_c_pairs_20261209.csv)
5. Đối chiếu 63 tệp bằng chứng H5-A đến H5-C trong bản sao lưu cục bộ `H5-archive-2026-12-09`. Manifest ghi đúng run, attempt và URL nguồn cho từng tệp. [Manifest H5](../../testing/baselines/2026_11_30/evidence/h5-archive/manifest.json) · [SHA256SUMS.txt](../../testing/baselines/2026_11_30/evidence/h5-archive/SHA256SUMS.txt)

Runner/QA giữ quyền phê duyệt cho các đợt chạy, cấu hình hoặc phạm vi nghiệm thu tiếp theo.
