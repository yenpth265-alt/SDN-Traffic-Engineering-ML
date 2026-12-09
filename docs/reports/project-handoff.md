# Bàn giao cuối dự án SDN Traffic Engineering ML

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

Chênh lệch goodput so với M2 tập trung ở S5, đặc biệt ở `S5_seed17` (+1,303 Mbps). Trung bình trên năm scenario ngoài S5 là −0,004 Mbps. Dữ liệu thiếu `parent_family_id`, nên báo cáo dùng năm nhóm seed tạm cho phân tích độ nhạy. Suy luận trên các họ lịch cần xác minh nguồn sinh và tính độc lập giữa các họ. H5 thuộc hồ sơ thực nghiệm riêng. [Kết quả từng lịch](g6-final-analysis.md#chi-tiết-từng-cặp-lịch) · [Phạm vi H5](../../testing/baselines/2026_11_30/experimental/README.md)

## Tra cứu và tái kiểm tra

1. Lấy ma trận G5 và checkout thực thi. Đối chiếu SHA-256 ma trận và lịch, thứ tự phương pháp, hiệu chuẩn và attempt với bản ghi G5. [Checkout thực thi](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/commit/b948d93633d63217dcf56828247e2ba6dfb2a541)
2. Từ bảng G5, chọn đúng run và attempt, rồi lấy artifact log/dữ liệu thô và artifact tóm tắt. GitHub Actions giữ artifact theo thời hạn của từng run. Khi cần lưu bằng chứng lâu hơn, lưu bản ZIP cùng SHA-256, manifest và định danh run/attempt.
3. Từ checkout tương ứng, chạy `python -m testing.scripts.validate_results <run_dir> --packet-deadline-s 0.5` với từng thư mục dữ liệu của một lượt. Đối chiếu `VALID`, độ phủ, số liệu tóm tắt và khóa ghép `schedule_id` với báo cáo G6. [Kế hoạch kiểm thử](../../testing/baselines/2026_11_30/test_plan.md)

Runner/QA giữ quyền phê duyệt cho các đợt chạy, cấu hình hoặc phạm vi nghiệm thu tiếp theo.
