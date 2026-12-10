# Bằng chứng kiểm thử — 30/11/2026

- [CI run 46281652583](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46281652583), [job 141404973647](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/46281652583/job/141404973647) checkout `4aca4e3dce888f56c961f56b2d3ff697fbb56103`: SUCCESS, 302 module/19 Data QA/3 SDN PG zero skips, migrations 1–4. [Excerpt](ci_46281652583_excerpt.log) trích kết quả xác minh và SQL; log gốc trên GitHub.
- [Baseline 28/11](../../2026_11_28/evidence/README.md) giữ bằng chứng lịch sử; không cộng 289 với 302.
- `runner_delivery/` là bằng chứng preflight độc lập 18 unit PASS từ package lịch sử, không chứng minh merge/nativelaunch hoặc ACK.
- H5 artifact metadata/validation là offline evidence, TC-M05 **PASS_LOCAL_REPORTED**; TC-I06 **NOT_RUN**; không được coi CI H5 fixture regression là native H5.
- G2–G6 live vẫn pending; PASS_SYSTEM=false. Không có bí mật hoặc khóa thực trong bằng chứng.

- [TC-M05 local pytest output](tc_m05_local_20261130.log): 1 collected, 1 passed, 22.40 s, Python 3.11.15 on Windows. User-supplied terminal evidence; separate from commit-pinned GitHub CI. Does not establish PostgreSQL READY or live execution.
- [F08 timeout mô phỏng — PASS_LIVE](tc_f05_f08_live_20261208.md#f08--pass_live-cho-ca-timeout-mô-phỏng): hai pilot H1/M3 đủ chuẩn D-02 trên `8075387`, kèm kết quả audit và read-back PostgreSQL từ run 48100842193.

## Mục lục bằng chứng pilot F05 và F08

Năm thư mục trong mục này lưu log và dữ liệu của các pilot H1/M3 trên checkout `a4cd7434004cacd09dc49773e6c76212c62b5ff4`. Manifest ghi `run_id` và cấu hình. Tóm tắt ghi kết quả SQL và launcher của cùng lượt.

| Thư mục | Ca kiểm thử | Run ID | Bằng chứng chính |
|---|---|---|---|
| [`f05-58-1`](f05-58-1/) | F05, pilot 1 | `ci-h1-m3-48001173166-1-1` | [Manifest](f05-58-1/manifest.json) · [SQL và launcher](f05-58-1/sql_and_launcher_summary.json) · [Actions, attempt 1](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48001173166/attempts/1) |
| [`f05-58-2`](f05-58-2/) | F05, pilot 2 | `ci-h1-m3-48001173166-2-2` | [Manifest](f05-58-2/manifest.json) · [SQL và launcher](f05-58-2/sql_and_launcher_summary.json) · [Actions, attempt 2](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48001173166/attempts/2) |
| [`f08-57-1`](f08-57-1/) | F08, lượt lịch sử | `ci-h1-m3-48001070836-2-1` | [Manifest](f08-57-1/manifest.json) · [SQL và launcher](f08-57-1/sql_and_launcher_summary.json) · [Actions, attempt 2](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48001070836/attempts/2) |
| [`f08-60-1`](f08-60-1/) | F08, pilot 1 lịch sử | `ci-h1-m3-48009363489-5-1` | [Manifest](f08-60-1/manifest.json) · [SQL và launcher](f08-60-1/sql_and_launcher_summary.json) · [Actions, attempt 5](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48009363489/attempts/5) |
| [`f08-60-2`](f08-60-2/) | F08, pilot 2 lịch sử | `ci-h1-m3-48009363489-1-2` | [Manifest](f08-60-2/manifest.json) · [SQL và launcher](f08-60-2/sql_and_launcher_summary.json) · [Actions, attempt 1](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48009363489/attempts/1) |

Hai lượt `f08-60-1` và `f08-60-2` có verdict `NOT_EXERCISED`. Quyết định F08 `PASS_LIVE` cho timeout mô phỏng dựa trên run `48100842193` ở checkout `8075387`. [Kết quả F05/F08 và quyết định F08](tc_f05_f08_live_20261208.md)

## Pilot H1 47519693581

Run [47519693581](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/47519693581) giữ nguyên các bundle [pilot-1](47519693581/pilot-1/) và [pilot-2](47519693581/pilot-2/) tại đây. Các manifest bên trong ghi đường dẫn runtime nguyên gốc của lần chạy.
