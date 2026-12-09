# Báo cáo cuối G6 về hiệu quả định tuyến H1

**Runner/QA chốt G6 đạt trong phạm vi 30 lịch H1 đã chạy** · 09/12/2026

M3 đạt goodput gần hai baseline dự báo trên 30 lịch test. So với M1, goodput trung bình chênh **-0,005 Mbps**, mất gói chênh **+0,008 điểm %** và số lượt đổi tuyến thấp hơn **3,633 lượt/run**. So với M2, các mức chênh tương ứng là **+0,041 Mbps**, **-0,089 điểm %** và **-0,333 lượt/run**.

## Dữ liệu và cách ghép cặp

- Runner/QA đã chốt G5 đạt cho 30 khối H1 trên sáu scenario S1, S2a, S2b, S3, S4 và S5, mỗi scenario có seed test 16–20. Trong từng khối, năm phương pháp chạy cùng lịch, cùng runner và cùng hiệu chuẩn `s0-48121157660`. Danh mục nguồn ghi đủ workflow và artifact thô của 30 khối. [Ma trận đã merge](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/pull/57) · [Kết quả G5 đã merge](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/pull/58)
- Cả 150 lượt có trạng thái `VALID` và độ phủ packet/fabric 100%. Bộ kiểm tra trong workflow tính các chỉ số từ dữ liệu thô với ngưỡng gói 0,5 s. Đối chiếu G6 tải lại 30 artifact tóm tắt, kiểm tra SHA-256 của chúng và xác nhận danh mục 9.300 tệp thô khớp các bản ghi kiểm tra. Dữ liệu đầu vào G6 khớp bản tổng hợp G5.
- Đơn vị phân tích là cặp cùng `schedule_id`, scenario và seed. Mỗi chênh lệch bằng M3 trừ M1 hoặc M2. Mỗi phép so sánh có 30 cặp, 5 cặp mỗi scenario. Giá trị trung bình dùng trọng số bằng nhau theo lịch. Loss ghi bằng điểm phần trăm. MLU p95 và delay p95 là chênh giữa p95 của hai lượt. Số lượt đổi tuyến đếm các thay đổi luồng được xác minh.

## Kết quả theo scenario

| Scenario | So sánh | Cặp | Δ goodput (Mbps) | Δ loss (điểm %) | Δ MLU p95 | Δ delay p95 (ms) | Δ đổi tuyến/run |
|---|---|---:|---:|---:|---:|---:|---:|
| S1 | M3 − M1 | 5 | -0,006 | +0,028 | -0,00090 | -0,682 | -2,600 |
| S1 | M3 − M2 | 5 | -0,038 | +0,052 | -0,00109 | -0,597 | 0,000 |
| S2a | M3 − M1 | 5 | -0,032 | +0,067 | +0,00616 | +1,793 | -10,200 |
| S2a | M3 − M2 | 5 | -0,014 | +0,030 | +0,00165 | +1,556 | -0,200 |
| S2b | M3 − M1 | 5 | -0,017 | +0,036 | -0,00020 | -0,566 | -8,000 |
| S2b | M3 − M2 | 5 | +0,041 | -0,087 | -0,00052 | -0,653 | +1,200 |
| S3 | M3 − M1 | 5 | +0,045 | -0,122 | +0,00234 | -0,174 | +0,200 |
| S3 | M3 − M2 | 5 | -0,008 | +0,022 | +0,00108 | +5,333 | -2,000 |
| S4 | M3 − M1 | 5 | -0,007 | +0,018 | +0,00188 | +0,544 | -0,400 |
| S4 | M3 − M2 | 5 | +0,002 | -0,004 | +0,00056 | +0,639 | -1,400 |
| S5 | M3 − M1 | 5 | -0,010 | +0,020 | +0,00004 | +0,487 | -0,800 |
| S5 | M3 − M2 | 5 | +0,265 | -0,547 | -0,00009 | -1,762 | +0,400 |
| Tất cả | M3 − M1 | 30 | -0,005 | +0,008 | +0,00156 | +0,234 | -3,633 |
| Tất cả | M3 − M2 | 30 | +0,041 | -0,089 | +0,00027 | +0,753 | -0,333 |

M3 có goodput cao hơn M1 trên **15/30 lịch** và cao hơn M2 trên **14/30 lịch**. Chênh lệch goodput của M3 so với M2 tập trung ở S5 (**+0,265 Mbps**). Riêng `S5_seed17` chênh **+1,303 Mbps**, còn trung bình của năm scenario ngoài S5 là **-0,004 Mbps**.

## Kết quả theo seed

Mỗi hàng lấy trung bình sáu scenario của một seed. Đây cũng là cách gộp tạm để kiểm tra độ nhạy theo seed.

| Seed test | So sánh | Δ goodput (Mbps) | Δ loss (điểm %) | Δ MLU p95 | Δ delay p95 (ms) | Δ đổi tuyến/run |
|---:|---|---:|---:|---:|---:|---:|
| 16 | M3 − M1 | +0,010 | +0,009 | +0,00001 | +1,704 | -6,833 |
| 16 | M3 − M2 | -0,010 | +0,016 | +0,00015 | +0,666 | -0,667 |
| 17 | M3 − M1 | +0,027 | -0,078 | +0,00164 | -0,994 | -4,000 |
| 17 | M3 − M2 | +0,233 | -0,484 | +0,00013 | +1,586 | +1,000 |
| 18 | M3 − M1 | -0,051 | +0,110 | +0,00252 | +1,401 | -1,000 |
| 18 | M3 − M2 | -0,018 | +0,045 | -0,00032 | +0,077 | +0,667 |
| 19 | M3 − M1 | +0,018 | -0,035 | +0,00252 | -0,853 | -4,833 |
| 19 | M3 − M2 | +0,018 | -0,040 | +0,00050 | -1,396 | -0,167 |
| 20 | M3 − M1 | -0,026 | +0,034 | +0,00108 | -0,091 | -1,500 |
| 20 | M3 − M2 | -0,017 | +0,019 | +0,00088 | +2,831 | -2,500 |

## Chi tiết từng cặp lịch

| Scenario | Seed | Δ goodput với M1 (Mbps) | Δ loss với M1 (điểm %) | Δ goodput với M2 (Mbps) | Δ loss với M2 (điểm %) | Artifact tóm tắt |
|---|---:|---:|---:|---:|---:|---|
| S1 | 16 | +0,247 | -0,331 | -0,031 | +0,041 | [`S1_seed16`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141036116/artifacts/16209964760) |
| S1 | 17 | +0,001 | -0,005 | -0,001 | +0,002 | [`S1_seed17`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141122246/artifacts/16209663599) |
| S1 | 18 | -0,149 | +0,310 | +0,005 | -0,011 | [`S1_seed18`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141121700/artifacts/16211625150) |
| S1 | 19 | +0,050 | -0,077 | -0,031 | +0,049 | [`S1_seed19`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141122209/artifacts/16244525808) |
| S1 | 20 | -0,181 | +0,241 | -0,135 | +0,179 | [`S1_seed20`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141122035/artifacts/16211301712) |
| S2a | 16 | -0,209 | +0,436 | -0,118 | +0,247 | [`S2a_seed16`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141128526/artifacts/16244371086) |
| S2a | 17 | +0,021 | -0,043 | -0,031 | +0,066 | [`S2a_seed17`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141128301/artifacts/16211740087) |
| S2a | 18 | -0,022 | +0,047 | -0,011 | +0,023 | [`S2a_seed18`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141128045/artifacts/16211277017) |
| S2a | 19 | +0,035 | -0,073 | +0,067 | -0,140 | [`S2a_seed19`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141128561/artifacts/16243419166) |
| S2a | 20 | +0,016 | -0,034 | +0,021 | -0,044 | [`S2a_seed20`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141135131/artifacts/16243681926) |
| S2b | 16 | -0,029 | +0,060 | +0,013 | -0,028 | [`S2b_seed16`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141143180/artifacts/16210662399) |
| S2b | 17 | +0,009 | -0,020 | +0,086 | -0,181 | [`S2b_seed17`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141136180/artifacts/16210741851) |
| S2b | 18 | -0,062 | +0,131 | -0,013 | +0,027 | [`S2b_seed18`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141142605/artifacts/16210274489) |
| S2b | 19 | +0,007 | -0,014 | +0,109 | -0,229 | [`S2b_seed19`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141135627/artifacts/16244086556) |
| S2b | 20 | -0,010 | +0,021 | +0,011 | -0,023 | [`S2b_seed20`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141135991/artifacts/16243424110) |
| S3 | 16 | 0,000 | -0,001 | -0,010 | +0,027 | [`S3_seed16`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141143001/artifacts/16243727351) |
| S3 | 17 | +0,199 | -0,543 | +0,020 | -0,055 | [`S3_seed17`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141149378/artifacts/16210314428) |
| S3 | 18 | -0,006 | +0,016 | -0,051 | +0,136 | [`S3_seed18`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141149912/artifacts/16243493508) |
| S3 | 19 | +0,041 | -0,111 | -0,003 | +0,008 | [`S3_seed19`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141149828/artifacts/16210637401) |
| S3 | 20 | -0,011 | +0,031 | +0,003 | -0,009 | [`S3_seed20`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141142983/artifacts/16243638511) |
| S4 | 16 | +0,041 | -0,096 | +0,043 | -0,101 | [`S4_seed16`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141156878/artifacts/16211646049) |
| S4 | 17 | +0,010 | -0,024 | +0,019 | -0,046 | [`S4_seed17`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141156332/artifacts/16211086802) |
| S4 | 18 | -0,036 | +0,087 | -0,036 | +0,087 | [`S4_seed18`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141150276/artifacts/16210019976) |
| S4 | 19 | -0,025 | +0,060 | -0,019 | +0,046 | [`S4_seed19`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141156864/artifacts/16211401549) |
| S4 | 20 | -0,027 | +0,065 | +0,002 | -0,004 | [`S4_seed20`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141157261/artifacts/16211995601) |
| S5 | 16 | +0,007 | -0,015 | +0,043 | -0,090 | [`S5_seed16`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141166347/artifacts/16244081817) |
| S5 | 17 | -0,080 | +0,164 | +1,303 | -2,692 | [`S5_seed17`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141164592/artifacts/16210499845) |
| S5 | 18 | -0,032 | +0,068 | -0,003 | +0,007 | [`S5_seed18`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141171208/artifacts/16211745178) |
| S5 | 19 | -0,001 | +0,003 | -0,013 | +0,027 | [`S5_seed19`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141165578/artifacts/16211026953) |
| S5 | 20 | +0,056 | -0,119 | -0,006 | +0,012 | [`S5_seed20`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48141165257/artifacts/16209844895) |

## Độ nhạy và giới hạn về họ lịch

CSV nguồn thiếu `parent_family_id`. Kiểm tra nguồn xác nhận seed và nội dung lịch trọn vẹn tách biệt giữa các split. Quan hệ họ hàng giữa các lịch cần được xác minh từ nguồn sinh. **30 cặp lịch thuộc 5 nhóm seed tạm thời**, mỗi nhóm chứa sáu scenario.

Để kiểm tra độ nhạy, lấy trung bình theo seed rồi liệt kê toàn bộ 3.125 tái mẫu có thứ tự của 5 nhóm seed, mỗi lần lấy 5 nhóm có hoàn lại. Cột phân vị dùng mức 2,5% và 97,5% của trung bình tái mẫu. Cột bỏ một seed cho biết giá trị nhỏ nhất và lớn nhất khi bỏ từng seed. Các khoảng là phân tích thăm dò có điều kiện trên cách nhóm tạm.

| So sánh | Chỉ số | Phân vị tham khảo | Khoảng khi bỏ một seed |
|---|---|---|---|
| M3 − M1 | Goodput (Mbps) | -0,032 đến +0,020 | -0,013 đến +0,007 |
| M3 − M1 | Loss (điểm %) | -0,044 đến +0,066 | -0,018 đến +0,029 |
| M3 − M1 | MLU p95 | +0,00073 đến +0,00234 | +0,00131 đến +0,00194 |
| M3 − M1 | Đổi tuyến/run | -5,467 đến -1,800 | -4,292 đến -2,833 |
| M3 − M2 | Goodput (Mbps) | -0,016 đến +0,140 | -0,007 đến +0,056 |
| M3 − M2 | Loss (điểm %) | -0,290 đến +0,029 | -0,122 đến +0,010 |
| M3 − M2 | MLU p95 | -0,00007 đến +0,00064 | +0,00011 đến +0,00041 |
| M3 − M2 | Đổi tuyến/run | -1,500 đến +0,633 | -0,667 đến +0,208 |

Mỗi cặp lịch chỉ có một lượt mỗi phương pháp. Các số đo vì vậy mô tả tập test đã chạy và độ dao động theo nhóm seed tạm. Việc suy luận trên các họ lịch cần Network xác nhận ánh xạ `schedule_id → parent_family_id` và tính độc lập giữa các họ, sau đó Runner/QA chốt đơn vị lấy mẫu và quy tắc tính khoảng tin cậy.
