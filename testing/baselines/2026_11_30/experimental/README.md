# Profile H5 thử nghiệm

H1 là cấu hình mặc định. H5 dùng L30/H5, bước 1 giây và 240 hàng dự báo mỗi batch. Profile thử nghiệm dùng `runtime_h5.yaml` và `optimization_h5.yaml`, với model riêng tại `ml/saved_models/offline-L30-H5/deployment.yaml`. Các lượt H1/H5 so sánh theo cùng lịch và seed, với run ID và hash cấu hình riêng.

- **TC-M05** kiểm model thật trên snapshot tổng hợp. [Log cục bộ](../evidence/tc_m05_local_20261130.log)
- **TC-I06** đạt trên PostgreSQL 17. Model H5 thật tạo 240 hàng READY, replay chèn 0 hàng và G0 đọc đúng H=5. [Log CI](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48249255468/job/148115281943)
- **H5-B và H5-C** đã hoàn tất hai pilot native và 30 cặp H5–H1. Kết quả 30 cặp chưa cho thấy H5 cải thiện hiệu quả định tuyến nhất quán. [Handoff H5](../../../../docs/reports/project-handoff.md#kết-quả-h5-a-đến-h5-c) · [D-08](../decision_log.md#cập-nhật-d-08-sau-h5-a-đến-h5-c--09122026)

Chạy lại TC-M05 từ repo root với Python 3.11 và dependencies được khóa của ML.

```sh
python -m pytest testing/tests/test_baseline_h5_contract.py -q
```
