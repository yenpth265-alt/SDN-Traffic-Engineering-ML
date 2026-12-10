# Audit và tái cấu trúc repository ngày 10/12/2026

## Mốc rà soát

Audit ban đầu xét `2f25b56`. Bản bàn giao dùng `origin/main` tại `fcff995`, gồm 877 tệp được theo dõi. PR #76 đã đưa năm bundle F05/F08 vào baseline QA. Cây tệp của merge `fcff995` trùng với `dc00e75`, là nền đã dùng khi kiểm thử. Checkout `qa/g5-archive-index` có hai báo cáo untracked đã được để nguyên.

PASS_SYSTEM thuộc release SHA `bf6f98c` và phạm vi H1 được ký trên Xeon 6975P-C. Xác minh của đợt refactor có phạm vi riêng. [Hồ sơ release](project-closeout-2026-12-10.md)

## Phát hiện và thay đổi

| Phạm vi | Phát hiện | Xử lý |
|---|---|---|
| `.github/workflows/` | Năm workflow ghim action bằng tag. S0 dùng mặc định lưu thông tin xác thực checkout. Workflow PostgreSQL lặp danh sách migration và cấu hình bộ kiểm thử. | Ghim action bằng SHA, tắt lưu thông tin xác thực trên mọi checkout, dùng CLI chung cho migration và contract. |
| `configs/` | Tên file profile đang theo snake_case. URL loopback, topology, deploy config và thư mục log nằm trong YAML. Profile ký dùng hash file và manifest. | Tài liệu chỉ rõ điểm cấu hình native. Giữ ID, hash và nội dung profile đã dùng ký QA. |
| `data/`, PostgreSQL | Baseline SQL dùng tên schema ngầm định cho nhiều object. Migration 002–005 có transaction và bảng ghi phiên bản. Hai tiến trình setup có thể cạnh tranh nếu chỉ chạy trực tiếp danh sách file. | Entrypoint cố định schema `public`, khóa setup theo session và chỉ chạy phiên bản chưa có. Kiểm thử PostgreSQL bao phủ retry, deadline, thời điểm forecast, toàn vẹn khóa ngoại và rollback. |
| `evidence/47519693581/` | 58 tệp theo lượt chạy, gồm log và audit có giá trị truy vết. Các manifest dùng đường dẫn gốc của môi trường runtime. | Gom dưới [baseline QA](../../testing/baselines/2026_11_30/evidence/README.md), giữ byte và bổ sung liên kết run. |
| `logs/`, `experiments/` | Runtime sinh log, state SQLite và output kiểm thử. `logs/ovs_port_verification.txt` là tệp chẩn đoán lịch sử. | Chuyển tệp sang [docs/evidence](../evidence/ovs_port_verification.txt), giữ `.gitkeep`, bỏ qua đầu ra sinh lại và môi trường cục bộ. |
| `ml/`, `network/` | Checkpoint lớn nhất 91.569.314 byte. Ba CSV offline mỗi tệp khoảng 19–40 MB. ZIP demand 18.413.133 byte. Raw packet evidence có nhiều CSV lớn. | Giữ các đầu vào đã phát hành và bằng chứng dùng để tra cứu. Bỏ qua checkpoint mới, output ML và export cục bộ. |
| `integration/`, `sdn/`, `optimization/` | CLI nội bộ của Runner dựa vào thư mục làm việc. Hợp đồng tích hợp gồm lịch sử demand theo as-of, forecast theo bin đo, trạng thái SDN và kết quả apply. | CLI gốc neo đường dẫn vào checkout. Kiểm thử dùng payload thực của producer và schema Data API. Giữ thuật toán và các bộ kiểm thử theo module. |
| `testing/`, `docs/` | Fixtures, baseline đóng băng và báo cáo trộn tên snake_case, kebab-case và tên tài liệu viết hoa. Tên release như `offline-L30-H1` là ID có tham chiếu. | Dùng snake_case cho các tệp mới và tên CLI. Giữ nguyên tên dữ liệu lịch sử, tên tài liệu và các bộ lock được tham chiếu. Thêm `tests/` cho kiểm thử chung. |
| Root | Thiếu README gốc, mẫu môi trường và một lệnh cài chung cho QA. | Bổ sung README, `.env.example`, `requirements.txt`, `pytest.ini` và `run_pipeline.py`. |

Kiểm tra cấu hình CI cho thấy quyền `contents: read`; các input thủ công của pilot được chuyển qua biến môi trường hoặc trường `with`. Tài khoản PostgreSQL cố định trong CI thuộc service container dùng một lần. Quét cây hiện tại theo mẫu token GitHub, khóa AWS và private key chưa thấy kết quả dương tính. Lịch sử đầy đủ của remote nằm ngoài phạm vi kiểm tra nhận diện bí mật lần này.

Image service `postgres:17` và gói hệ thống cài bằng APT có thể thay đổi theo thời điểm. Các gate native vẫn phụ thuộc host, phiên bản OVS/Mininet và phạm vi QA đã duyệt.

Các đường dẫn tuyệt đối còn lại phục vụ tiến trình Linux native, ví dụ `/usr/bin/python3` dành cho môi trường có Mininet của hệ thống. Dùng `--network-python`, `--data-python` và `--sdn-manager` để chọn executable khác. Runner vẫn xác minh manifest, profile và hash trước khi chạy.

Ruff ghi nhận sáu annotation `datetime` thiếu import tại `sdn/monitoring/snapshot_creator.py`, một tên chưa định nghĩa trong nhánh chết của telemetry và một import trùng trong launcher. Cả ba đã được sửa. Các cảnh báo F401 còn lại bao gồm re-export trong `sdn/adapters/__init__.py`, các helper test và một số import thừa nội bộ. Các re-export và mã kiểm chứng lịch sử được giữ theo giao diện hiện có.

Schema hiện dựa vào quyền của role cài đặt và role Data API, cùng các kiểm tra phân quyền của API. Migration dùng DDL có transaction. Phân quyền SQL của từng môi trường triển khai cần được cấu hình cho role runtime và role QA read-back tương ứng. Bản refactor tái sử dụng các migration hiện có.

## Cây đường dẫn thay đổi

| Trước | Sau |
|---|---|
| `evidence/47519693581/` | `testing/baselines/2026_11_30/evidence/47519693581/` |
| `f05-58-1/`, `f05-58-2/`, `f08-57-1/`, `f08-60-1/`, `f08-60-2/` | Các thư mục cùng tên dưới `testing/baselines/2026_11_30/evidence/`, kế thừa từ `dc00e75` |
| `logs/ovs_port_verification.txt` | `docs/evidence/ovs_port_verification.txt` |
| Test nằm theo module | Bộ cũ và `tests/`, do `pytest.ini` khám phá chung |

## Git và chuẩn bị release

Các lệnh dưới đây dành cho một checkout sạch tại `fcff995`. Bản làm việc refactor đã thực hiện hai thao tác di chuyển này và cập nhật mục lục evidence.

```bash
git status --short
mkdir -p docs/evidence
git mv -- evidence/47519693581 testing/baselines/2026_11_30/evidence/47519693581
git mv -- logs/ovs_port_verification.txt docs/evidence/ovs_port_verification.txt
git diff --cached --summary -M
```

Git nhận diện rename khi đối chiếu nội dung giữa commit. Kiểm tra lịch sử bằng `git log --follow -- docs/evidence/ovs_port_verification.txt`. Với artifact mới đã bị track nhầm và còn cần trên máy, thêm quy tắc ignore tương ứng rồi dùng `git rm --cached -- <đường-dẫn-cụ-thể>`. Xác nhận đường dẫn bằng `git ls-files -- <đường-dẫn-cụ-thể>` trước khi thay đổi index. Các artifact release cần có bản lưu trữ, SHA-256 và đường dẫn tải đã kiểm trước khi cân nhắc bỏ theo dõi trên Git.

Để phát hành từ SHA refactor, chạy CI PostgreSQL của pull request và các gate native theo protocol QA, rồi ghi kết quả theo checkout, môi trường và phạm vi ký. [Quy trình nghiệm thu](../../testing/baselines/2026_11_30/README.md)

## Kiểm chứng bản làm việc

- PostgreSQL 17.12 áp dụng migration 1–5 trên database mới. Lần setup thứ hai đọc đủ phiên bản và bỏ qua các migration đã áp dụng.
- 478/478 ca regression pass trên Python 3.11.15. Ca kiểm tra payload MILP dùng ngân sách CBC 650 ms trong cửa sổ H1 của fixture.
- 24/24 ca contract PostgreSQL chạy thành công và không skip. TC-I06 đọc lại 1.440 dòng lịch sử và 240 dòng forecast H5 ở trạng thái READY.
- `quick_start` hoàn tất setup DB, huấn luyện, đánh giá, tạo 144 dòng forecast demo và pass mô phỏng SDN in-memory.
- Lệnh `ml from-schedule` trong README hoàn tất với 120 lịch, 2.419.200 dòng và 12 tổ hợp L/H. Validation chọn L30/H1. Báo cáo test offline tại `ml/artifacts/qa_network_run_01/evaluation/REPORT.md` ghi MAE Random Forest 0,057980 Mbps và RMSE 0,101631 Mbps.
- Bốn fixture SDN v1.4 pass với Pydantic thật. Lệnh lập kế hoạch benchmark sinh 150 lượt tuần tự.
- Cả năm workflow qua actionlint và 28 bước shell qua kiểm tra cú pháp Bash. Ruff không còn lỗi tên chưa định nghĩa, khai báo trùng hoặc biến dùng trước khi gán trong phạm vi mã được quét.
- 346 blob evidence và log đã đối chiếu với mốc `2f25b56`. Các đích liên kết nội bộ trong README tồn tại.

## CI và bốn gate native sau PR #77

CI PostgreSQL trên `main@d4eec47be96eff4bb04fa7de4571839a0ab30b1e` đạt **478 ca hồi quy và 24 ca hợp đồng PostgreSQL**, không có ca PostgreSQL bị bỏ qua. TC-I06 đọc lại 240 hàng H5 `READY`. [CI trên main](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48609798871)

Bốn gate native dưới đây đạt trên `de603d8aa80243ffc30cc19b371d4212b30573c5`, có cùng cây mã với merge commit `d4eec47`. [PR #77](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/pull/77)

| Gate | Kết quả |
|---|---|
| S0 OVS calibration | Đạt hiệu chuẩn OVS. [Run S0](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48599339680) |
| TC-S01X native OVS | `PASS_LIVE_OVS`. [Run TC-S01X](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48599349512) |
| H1/M3 native pilot | Cả hai pilot đạt trên Xeon 6975P-C. Ngân sách nhỏ nhất khi vào Optimization là 630,238 ms và 566,629 ms, so với ngưỡng 400 ms. [Run pilot](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48599367730/attempts/6) |
| G5 native benchmark block | Cả năm phương pháp M0–M4 hợp lệ trong một khối trên cùng máy Xeon đủ chuẩn. [Run G5](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48599359948) |

Quyết định `PASS_SYSTEM` áp dụng cho release `bf6f98c`, phạm vi H1 mặc định trên Intel Xeon 6975P-C với ngưỡng 400 ms. [Quyết định ký release](pass-system-readiness-2026-12-10.md#quyết-định-ký-release)
