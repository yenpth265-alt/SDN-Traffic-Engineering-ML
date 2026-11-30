# Profile H5 thử nghiệm — candidate

Không thay `configs/ml/selected.yaml` hay runtime mặc định H1. Không chạy live cho tới khi G2 được mở, Network/SDN/Data/Runner xác nhận readiness. Artifact H5 chính thức ở `ml/saved_models/offline-L30-H5/deployment.yaml` (PR #10); file tham chiếu metadata và validation trong ../reference/ml/saved_models/offline-L30-H5/.

- H1: L30/H1, 48 rows; H5: L30/H5, 240 rows; cả hai Δ=1s, same schedule + seed, riêng run_id/fingerprint, no fallback.
- H5 prototype sử dụng `runtime_h5.yaml` và `optimization_h5.yaml` đồng nhất deployment, `H: 5`; source H1 không thay đổi.
- Chạy từ repo root trong môi trường CI python 3.11, lock dependencies của ML, `PYTHONPATH` là repo root:

```sh
python -m pytest testing/tests/test_baseline_h5_contract.py -q
````

TC-M05 xác minh frozen model hash/load, inference từ synthetic L30 snapshot, validator Data, Runner binding và mean H bước cuối tại G0. Đây không phải PostgreSQL/live. TC-I06 tiếp theo dùng API và DB riêng với actual producer output H5, read back 240 rows và replay exact; không tái sử dụng fixture H5 giả định. TC-M05 PASS_LOCAL_REPORTED (1/1, 22.40s, [log](../evidence/tc_m05_local_20261130.log)); TC-I06 NOT_RUN. Chỉ sau sign-off các owner mới dùng profile cho pilot H5; không tự chốt benchmark.
