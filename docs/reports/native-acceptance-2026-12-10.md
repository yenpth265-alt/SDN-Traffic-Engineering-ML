# Bổ sung bằng chứng native cho PASS_SYSTEM · 10/12/2026

Runner/QA yêu cầu chạy TC-S01X và chạy restart Runner khi Apply journal còn pending. F03 và F08 dùng bằng chứng đã lưu. Đầu mối ký release là Thanh Nguyen Duc (`ndtchumoa`). [Rà soát PASS_SYSTEM](pass-system-readiness-2026-12-10.md)

## TC-S01X

`PASS_LIVE_OVS` tại `1911b0e6801e962d5e835ed32bf993d5594c269b`. Lab dùng OS-Ken, Mininet, OVS và `DecisionHandler` thật. Fixture đưa demand hợp lệ bằng 0 vào `SnapshotCreator`. Không có sender benchmark trong ca này. Controller chỉ xác nhận đường đã đổi sau khi rule khớp và ping qua namespace Mininet thành công.

- Flow `0x103` đổi P1 → P2 → P1 qua các version 2 → 3 → 4. Cả hai probe có mã thoát 0 và rule nguồn trỏ đúng uplink.
- Lệnh đổi lại trong hold-down bị từ chối bằng `HOLDDOWN`, có 0 FlowMod và version vẫn là 3.
- Rule dump và trạng thái của cả 47 flow ngoài batch giữ nguyên. Probe chiều ngược `0x301` và flow độc lập `0x205` đều thành công sau từng lần đổi đường.

Artifact chứa rule dump của sáu switch, request/response, probe và các bản routing state. SHA-256 artifact `20318d81eba31f0d66266a306f973602976d3836e9f766b96a329e2dc901b0c6`. Ca này xác minh SDN/OVS với dữ liệu demand kiểm soát. Bằng chứng PostgreSQL của vòng kín nằm ở TC-I01. [Job TC-S01X](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48372864756/job/148549550430) · [Artifact](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48372864756/artifacts/16317882843) · [TC-I01](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48361870034)

## Restart Runner khi journal pending

Lab thực thi H1/M3 với Data API, PostgreSQL, SDN, Mininet và OVS. Tiến trình Runner đầu bị dừng sau khi gửi một Apply thật, trước khi xử lý phản hồi và xóa journal. Tiến trình khác chạy lệnh `--reconcile-pending` với cùng `run_id` và manifest đã bind. Verdict kiểm hash journal, ApplyResult trong PostgreSQL, danh sách batch trước/sau và toàn bộ pending sau khi drain. [Run restart](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48371478104)

`PASS_LIVE` ở pilot 1 attempt 1 trên Xeon 6975P-C, checkout `280fd0aeaf9a1ce901110417c40d327ac41e770e`. `ci-restart-m3-48371478104-1-1` dừng ở cutoff 32. PID gốc 5818 và PID phục hồi 15292. PostgreSQL xác nhận batch cũ `APPLIED` ở version 3. Số batch trước/sau đều là 1 và trạng thái phục hồi là `DRAINED` với 0 pending. Lab ghi terminal `failed` cho lần gián đoạn có chủ đích sau khi đã xác minh phục hồi. [Job restart](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48371478104/job/148544601913) · [Artifact](https://github.com/yenpth265-alt/SDN-Traffic-Engineering-ML/actions/runs/48371478104/artifacts/16316959738)
