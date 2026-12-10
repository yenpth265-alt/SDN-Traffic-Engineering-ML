# Bộ lịch thay thế D-04 · 10/12/2026

Nguồn sinh và bảng họ của bộ lịch cũ chưa tìm được. Bộ `d04-v1` là một bộ dữ liệu mới có thể tái tạo. Các kết quả trước đây vẫn gắn với lịch và SHA cũ. [Quyết định tiếp tục PASS_SYSTEM](pass-system-readiness-2026-12-10.md)

## Thiết kế và cách tái tạo

Mỗi seed tạo một họ từ khóa SHA-256 của phiên bản generator và số seed. Mỗi họ có ma trận demand nền, thứ tự hotspot, chu kỳ và pha dao động, cùng lịch burst riêng. Sáu scenario S1, S2a, S2b, S3, S4 và S5 là biến thể có chủ đích của cùng một họ. Họ được gán split trước khi tạo cửa sổ. Có 10 họ train, 5 họ validation và 5 họ test, tương ứng 60/30/30 lịch. Mỗi lịch có 420 bin và 48 luồng.

Generator lưu demand trước và sau giới hạn 10 Mbps trên tổng gửi và tổng nhận của mỗi host. Provenance ghi mức tải fabric thấp nhất và cao nhất thực tế trên tuyến khởi tạo trong kỳ đo, bao gồm những scenario mà hotspot hoặc burst làm tải thay đổi. `parent_family_id` nằm trong từng dòng CSV. Data lưu mã họ trong `public.schedules.seed_family` và Runner kiểm nó khớp manifest cùng hash catalog trước khi mở lab. [Generator](../../network/traffic_schedules/generate_d04.py) · [Provenance](../../network/traffic_schedules/d04-v1/provenance.json) · [Ánh xạ họ](../../network/traffic_schedules/d04-v1/schedule_families.csv)

Từ thư mục repo, dùng Python 3.11 với các thư viện trong `requirements-online.txt` và lock H1 hiện hành.

```text
python network/traffic_schedules/generate_d04.py --out <catalog>
python -m testing.scripts.train_d04 --dataset <catalog> --out <training>
python -m testing.scripts.stage_d04 <catalog> <training>
```

Cả hai Random Forest dùng chung danh sách cửa sổ L30/H tối đa 5, lấy 50.000 mẫu train với seed 2026. Giữ W=5, epsilon=0 và 150 cây như cấu hình huấn luyện đã khóa. H1 và H5 dùng nhãn một bước và năm bước tương ứng. Tập test chỉ dùng ở bước đánh giá. Hai deployment mới có profile riêng và giữ cấu hình H1/H5 cũ cho các hồ sơ đã phát hành.

Huấn luyện và đánh giá ngoại tuyến đã hoàn tất. Bundle chứa 207.360 cửa sổ train, 103.680 validation và 103.680 test. Trên test, RF có MAE 0,007411 Mbps cho H1 và 0,011621 Mbps cho H5. Persistence lần lượt có MAE 0,004776 và 0,009850 Mbps. Các số này mô tả sai số dự báo theo từng horizon. Benchmark native đánh giá kết quả định tuyến riêng. [Model H1](../../ml/saved_models/d04-v1-h1/deployment.yaml) · [Model H5](../../ml/saved_models/d04-v1-h5/deployment.yaml)

## Benchmark mới

Mỗi khối chạy H1 M0–M4 theo thứ tự đã lập và thêm M3-H5 kế bên M3-H1 trên cùng VM Xeon 6975P-C. Các lượt trong khối dùng cùng lịch, seed, topology và hiệu chuẩn `s0-48121157660`. Vị trí H5 so với H1 đổi theo số khối. M4 đọc oracle theo profile riêng. Điều kiện hợp lệ gồm dữ liệu thô đầy đủ, độ phủ packet/fabric 100% và các kiểm tra vòng đời của launcher.

Mẫu dùng so sánh gồm 30 lịch thuộc năm họ test độc lập theo thiết kế. Phân tích tính chênh lệch ghép cặp theo lịch, rồi tái mẫu năm họ thay vì 30 lịch. Một khối thiếu phương pháp, sai họ, sai SHA hoặc có lượt không hợp lệ sẽ làm trình phân tích dừng. [Chạy benchmark](../../testing/scripts/d04_benchmark.py) · [Phân tích theo họ](../../testing/scripts/analyze_d04.py)

## Phục hồi benchmark

Lượt đầu hoàn tất đủ năm phương pháp H1 ở 28 khối. Cấu hình H5 thiếu `calibration_version` và hệ số `k_e`, nên H5 dừng trước khi chạy. Khối 14 và 24 bị loại ở bước kiểm tra CPU. Cấu hình H5 đã bổ sung cùng hiệu chuẩn với H1 và runner kiểm cả hai cấu hình trước mỗi khối. [Ma trận đầu](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48374502485)

Phân tích giữa các phương pháp H1 kế thừa 28 khối đủ dữ liệu và chạy đủ sáu lượt cho khối 14 và 24. So sánh horizon dùng cặp M3-H1/M3-H5 mới trên cùng VM cho cả 30 lịch. Bộ dữ liệu, trọng số model, cấu hình H1 và tiêu chí hợp lệ đều có thể đối chiếu theo SHA và artifact từng khối.

## Kết quả native và phân tích

Cả 30 khối phục hồi hợp lệ trên Xeon 6975P-C, với độ phủ packet và fabric đều đạt 100%. Phân tích dùng đủ 150 lượt H1 M0–M4 và 30 cặp M3-H5/M3-H1. Tổng cộng có 208 lượt riêng biệt, gồm 28 lượt M3-H1 đối chứng chạy lại cùng VM với H5. Mọi cặp dùng cùng lịch, seed và hiệu chuẩn `s0-48121157660`. SHA benchmark phục hồi là `692c1695c13a5fc0d952c37f5281ef7bccd9cfe2`. 28 khối H1 kế thừa có SHA `5d076957088e4d2a0b98507e4f925434a45f2cca`. [Lượt phục hồi đầu](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48459454604)

Trong 30 cặp M3, trung bình H5 trừ H1 là −0,000777 Mbps goodput, +0,002960 điểm % mất gói, +0,000327 MLU p95 và −0,020765 ms trễ p95. Khoảng bootstrap 95% theo năm họ test chứa 0 cho cả bốn chỉ số. Dữ liệu chưa cho thấy H5 cải thiện định tuyến nhất quán. Với H1, khoảng theo họ của chênh lệch M3–M1 chứa 0 cho cả năm chỉ số. So với M2, M3 có goodput cao hơn trung bình 0,006061 Mbps, mất gói giảm 0,022131 điểm % và số luồng được đổi tuyến giảm 0,6 mỗi lượt. Khoảng theo họ của MLU p95 và trễ p95 vẫn chứa 0. Các khoảng này mô tả độ nhạy trong phạm vi năm họ test. [Kết quả từng lịch và từng họ](../../testing/baselines/2026_11_30/evidence/d04-v1/benchmark-analysis.json)

Đã tính lại kết quả từ 58 ZIP tóm tắt và đối chiếu SHA-256 của từng ZIP. Manifest ghi run, attempt, job và URL từng artifact. SHA-256 của ZIP thô lấy từ metadata GitHub Actions. [Manifest 30 khối phục hồi](../../testing/baselines/2026_11_30/evidence/d04-v1/benchmark-artifact-manifest.json) · [Manifest 28 khối H1 kế thừa](../../testing/baselines/2026_11_30/evidence/d04-v1/h1-original-benchmark-artifact-manifest.json)
