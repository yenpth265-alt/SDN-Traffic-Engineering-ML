# SDN Traffic Engineering with Machine Learning

Dự án thử nghiệm điều phối lưu lượng trong mạng SDN gồm 6 switch, 8 host và 48 nhóm luồng. Network phát traffic và thu telemetry. ML dự báo nhu cầu theo nhóm luồng từ snapshot đã chốt theo thời điểm đo. Optimization dùng dự báo và trạng thái tuyến để tính phương án, còn controller SDN cài rule và xác minh kết quả trên datapath. PostgreSQL lưu dữ liệu và audit qua Data API.

## Kiến trúc

```mermaid
flowchart LR
    N["Network · topology, generator, telemetry"]
    S["SDN · snapshot, OpenFlow, read-back"]
    D["Data API · hợp đồng v1.4"]
    P[("PostgreSQL 17 · dữ liệu và PL/pgSQL")]
    M["ML · dự báo nhu cầu"]
    O["Optimization · định tuyến"]
    R["Runner · vòng đời và deadline"]
    N -->|Demand, traffic, link samples| D
    S -->|Snapshot, routing state, apply result| D
    D -->|Demand history| S
    D <-->|Lưu và truy vấn| P
    D -->|Snapshot đã chốt| M
    M -->|ForecastBatch| D
    D -->|Forecast và trạng thái| O
    O -->|ApplyRequest| S
    S -->|OpenFlow| N
    R --> D
    R --> S
```

Runner quản lý lịch chạy, deadline, readiness và đối soát replay. Migration PL/pgSQL kiểm ràng buộc như vùng bin của schedule, forecast theo mốc bắt đầu kỳ đo và tính bất biến của bản ghi. Các API payload mang định danh lượt chạy, phiên bản topology và trạng thái định tuyến để truy vết. [Hợp đồng tích hợp](docs/architecture/Data_Integration_Contracts.md) · [Runner](integration/orchestration/README.md)

## Cấu trúc thư mục

```text
.github/workflows/        CI PostgreSQL và các gate QA native
configs/                  Profile ML, Network, Optimization và Runner
data/                     Data API, ingestion, export và migration PostgreSQL
docs/                     Kiến trúc, báo cáo và log chẩn đoán đã lưu
experiments/              Không gian chạy và kết quả thực nghiệm
integration/              Runner, preflight, launcher và read-back
logs/                     Nhật ký và state runtime cục bộ
ml/                       Chuẩn bị dữ liệu, train, đánh giá, inference, model đã khóa
network/                  Topology, bộ phát traffic, telemetry và lịch demand
optimization/             Ràng buộc, mô hình MILP và định dạng quyết định
sdn/                      Controller, quản lý rule và xác minh OpenFlow
testing/                  Công cụ QA, fixture, baseline và evidence theo lượt chạy
tests/                    Kiểm thử hợp đồng liên module và CLI
run_pipeline.py           CLI setup DB, QA, mô phỏng và native launcher
```

## Cài đặt

Dùng Python 3.11, Git và PostgreSQL 17. Mô phỏng in-memory chạy từ Python. Chế độ native dùng Linux/Ubuntu, Mininet, Open vSwitch, OS-Ken và quyền tạo mạng ảo. Tách môi trường controller khỏi môi trường ML/Runner để giữ phiên bản của model đã phát hành.

Linux hoặc macOS

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
```

Windows PowerShell, với Python 3.11 trong PATH

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

Các lệnh sau dùng Python trong môi trường vừa tạo. Trên Windows có thể thay `python` bằng `.venv\Scripts\python.exe`.

Tạo một cơ sở dữ liệu riêng cho phát triển bằng tài khoản có quyền quản trị PostgreSQL, rồi cập nhật `SDN_DATABASE_URL` trong `.env` cho chủ sở hữu schema. Giá trị mẫu dùng tài khoản `sdn_dev`. Thay mật khẩu mẫu bằng giá trị của môi trường chạy.

```sql
CREATE ROLE sdn_dev LOGIN PASSWORD 'replace_me';
CREATE DATABASE sdn_dev OWNER sdn_dev;
```

Tạo khóa riêng cho từng role nếu chạy tích hợp. `.env.example` liệt kê khóa Data API, địa chỉ controller và cấu hình QA read-back. Runtime native lấy URL, thư mục state và đường dẫn model từ profile đã bind vào manifest. Với cấu hình phát triển, xem `ml_deployment_config` và `sdn_base_url` trong [runtime.yaml](configs/experiments/runtime.yaml) · [Cấu hình controller](sdn/SDN_INTEGRATION_PROFILE_V14.md).

## Chạy nhanh

```bash
python run_pipeline.py quick_start --out ml/artifacts/quick_start_01
```

Lệnh áp dụng các migration còn thiếu, train và đánh giá trên dữ liệu ML tổng hợp, rồi chạy vòng đời SDN với switch in-memory. Báo cáo demo nằm trong `ml/artifacts/quick_start_01/evaluation/`. Dùng đường dẫn đầu ra mới cho lần chạy tiếp theo. Vòng native sử dụng dữ liệu, profile và quy trình QA riêng. [Hướng dẫn ML](ml/README.md) · [Quy trình native](integration/orchestration/README.md)

### Huấn luyện và đánh giá từ lịch Network

```bash
python -m ml from-schedule --schedule network/traffic_schedules/demand_plan.zip --warmup-seconds 60 --measurement-seconds 360 --config configs/ml/pilot.yaml --out ml/artifacts/network_run_01
```

Lệnh nhập ZIP, xác minh phân chia train/validation/test, huấn luyện, chọn mô hình trên validation và đánh giá trên test. Dùng các lệnh `prepare`, `train` và `evaluate` để chạy riêng từng bước. [Hợp đồng dữ liệu ML](ml/docs/DATA_CONTRACT.md)

### Data API và kiểm thử

```bash
python run_pipeline.py db_setup
python -m uvicorn data.ingestion.online_api:app --host 127.0.0.1 --port 8000 --env-file .env
```

Chạy kiểm thử ở một terminal khác với Python 3.11 đã cài dependencies. Dùng cơ sở dữ liệu PostgreSQL riêng cho kiểm thử ghi dữ liệu.

```bash
python -m pytest -q
python run_pipeline.py db_test
python sdn/fixtures/data_v14_v10/verify_v10_fixtures.py --verify
```

`db_test` yêu cầu tất cả ca PostgreSQL chạy và trả mã lỗi nếu có ca bị skip. GitHub Actions chạy các contract trên PostgreSQL 17. Bốn workflow native dùng trigger và điều kiện host riêng cho từng gate. [CI PostgreSQL](.github/workflows/postgresql_interface_contracts.yml) · [Baseline và hồ sơ QA](testing/baselines/2026_11_30/README.md)

### Runner native và thực nghiệm

M0 giữ tuyến tĩnh. M1 dùng Persistence, M2 dùng Moving Average, M3 dùng Random Forest và M4 dùng oracle từ lịch đã khóa.

Trên Ubuntu, cài datapath và tạo hai môi trường dành riêng cho Data API và OS-Ken. Tiếp tục dùng `.venv` cho Runner.

```bash
sudo apt-get update
sudo apt-get install mininet openvswitch-switch python3-yaml iproute2 iputils-ping
sudo systemctl start openvswitch-switch
python3.11 -m venv .venv-data
.venv-data/bin/python -m pip install -r requirements-online.txt
python3.11 -m venv .venv-sdn
.venv-sdn/bin/python -m pip install -r sdn/requirements-osken.txt
```

Tạo run plan bằng `integration.orchestration.run_manifest` theo profile của bộ lịch. Xem các tham số tạo plan và chạy launcher với các lệnh sau.

```bash
python -m integration.orchestration.run_manifest --help
python -m integration.orchestration.launcher --help
```

Nạp catalog topology và schedules vào PostgreSQL theo quy trình Runner. Launcher cần checkout sạch trùng SHA trong plan, tệp phê duyệt QA và quyền root cho Mininet. Lưu cấu hình cục bộ trong `.env` trước khi chạy. Ví dụ giả định các tệp của lượt chạy nằm trong `experiments/runs/my_run/`:

```bash
python run_pipeline.py native experiments/runs/my_run/manifest.plan.json
sudo .venv/bin/python run_pipeline.py native experiments/runs/my_run/manifest.plan.json --execute --approval-file experiments/runs/my_run/approval.json
```

Dùng script benchmark để sinh thứ tự chạy từ protocol QA. Lệnh dưới đây chỉ lập thứ tự và giả định thư mục đầu ra `experiments/runs/` đã có trong checkout.

```bash
python -m testing.scripts.run_benchmarks testing/baselines/2026_11_30/g5_seed16_20_protocol.json experiments/runs/g5_run_order.json
```

Tham số native, điều kiện chạy và quy trình phục hồi được ghi trong hồ sơ Runner. Lịch tái tạo và các lệnh train/stage D-04 thuộc bộ dữ liệu mới. [Runner](integration/orchestration/README.md) · [D-04](docs/reports/d04-replacement-2026-12-10.md)

## Benchmark

D-04 dùng 30 lịch thuộc 5 họ test trên Xeon 6975P-C. Các số dưới đây là chênh lệch trung bình trong 30 cặp M3, tính H5 trừ H1. Tất cả khoảng bootstrap 95% theo họ của bốn chỉ số chứa 0. [Kết quả và phương pháp D-04](docs/reports/d04-replacement-2026-12-10.md)

| Chỉ số định tuyến | H5 − H1 |
|---|---:|
| Goodput | −0,000777 Mbps |
| Tỷ lệ mất gói | +0,002960 điểm % |
| MLU p95 | +0,000327 |
| Độ trễ p95 | −0,020765 ms |

MAE dự báo của Random Forest trên test D-04 là **0,007411 Mbps** cho H1 và **0,011621 Mbps** cho H5. MAE của Persistence lần lượt là **0,004776** và **0,009850 Mbps**. Hồ sơ G6 dùng tập lịch lịch sử riêng. Runner/QA ký `PASS_SYSTEM` cho SHA `bf6f98c` trong phạm vi H1 mặc định trên Xeon 6975P-C. [D-04](docs/reports/d04-replacement-2026-12-10.md) · [G6](docs/reports/g6-final-analysis.md) · [Phạm vi release đã ký](docs/reports/project-closeout-2026-12-10.md)

[Audit repository và chuẩn bị release](docs/reports/repository_audit_2026_12_10.md)

## Release

Bản phát hành cho commit `d4eec47` tổng hợp các thay đổi và kết quả kiểm chứng chính thức của GitHub Actions. [Release `repository-refactor-d4eec47`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/releases/tag/repository-refactor-d4eec47)

| Kiểm tra | Kết quả trên `d4eec47` |
| --- | --- |
| CI PostgreSQL | [478 ca regression và 24 ca PostgreSQL contract pass](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48609798871) |
| S0 OVS | [Hiệu chuẩn P1/P2 pass](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48610451709) |
| TC-S01X | [`PASS_LIVE_OVS`](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48610460416) |
| H1/M3 | [2/2 pilot pass trên Xeon 6975P-C](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48610478706) |
| G5 | [M0–M4 đều `VALID` trên cùng host đủ chuẩn](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48610468832) |
