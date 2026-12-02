# Nghiệm thu kỹ thuật Runner — lifecycle, control và recovery

Ngày: 02/12/2026 (Việt Nam).
Base kiểm thử: `297f4436bd9c110ea2074cdf7af604b8a8e6844c` (main sau PR #18). Delta Runner từ `623a97f` trên base PR #16 được áp dụng lại không conflict; không thay đổi nội dung PR #18.
Phạm vi: chỉ Runner (`integration/`); không sửa schema, wire, config, topology, model hoặc baseline lịch sử.

## Finding và delta

| Finding | Expected / Actual tại base | Xử lý |
|---|---|---|
| RUN-F01 | Lifecycle và cutoff theo UTC; base chưa có checkpoint từng phase, late loop có thể audit ngoài horizon H5 | Phase ledger, giới hạn cutoff 0..measurement-H, thống kê tail riêng |
| RUN-F02 | Mỗi cutoff một outcome; base có thể ghi CONTROL_TICK hai lần khi audit flush lỗi | Atomic tick outcome + event; retry event ID/payload cũ độc lập |
| RUN-F03 | Decision freeze trước HTTP; base chỉ ghi journal apply sau ACK Decision, có cửa sổ mất ACK | SQLite decision journal trước POST, kiểm ACK, exact GET rồi replay inserted=0 nếu đã commit |
| RUN-F04 | Mọi mutation mới trong deadline, không thay thế batch chưa resolve | Guard trước Decision/Apply POST, routing recheck, pending block, bounded recovery; definitive reject + GET 404 khác với timeout |
| RUN-F05 | ML ACK hợp lệ trước checkpoint; base kiểm inserted sau process_snapshot và không theo dõi receipt pending | ML receipt adapter xác minh ACK, read-back READY khớp payload, replay event/forecast đã commit |
| RUN-F06 | Terminal status không đổi khi ACK bị mất | Durable terminal intent, exact PATCH replay, Data GET, explicit recovery không launch tick mới; không nâng failed thành ok |

## Acceptance evidence

| Ca / nhóm | Expected | Actual | Status |
|---|---|---|---|
| Lifecycle + audit | 5 pha, mỗi cutoff một outcome, exact replay sau lost ACK | Controlled clock + SQLite, H5 late tail, interrupted tick, lost event ACK | PASS |
| Closed-loop | Snapshot → READY → routing recheck → Decision/Apply → Data ACK | 48 forecast rows, context/correlation IDs, order assertion | PASS |
| Deadline / backpressure | Không phát stage tiếp theo khi deadline/gate đóng | Snapshot late, routing gate đổi, Decision/Apply guard | PASS |
| Decision recover | Timeout không sinh POST mới, replay chỉ commit đã xác nhận | Lost ACK, 404 bất định, 409 definitive reject, conflict, pending changed batch | PASS |
| Apply drain | Giữ journal chưa resolve; retry bounded; fail nếu không drain | Pending apply giữ nguyên, transient recovery thành công | PASS |
| ML receipts | Exact retry event, forecast không xuất hiện thì không POST lại | Lost ACK/replay, forecast READY, definitive 422 absent | PASS |
| Finalization | Same terminal intent, không upgrade failed | Lost status ACK replay ok→ok, explicit reconcile failed không PATCH status mới | PASS |
| Runner suite | Zero fail/skip | 54 PASS | PASS |
| Module regression | Zero fail/skip | 425 PASS (8 deprecation warnings), 62.86s | PASS |
| SDN canonical | 4/4 REAL_PYDANTIC | 4/4 | PASS |
| PostgreSQL / native | Run trên exact checkout, Ubuntu/Python 3.11, owner authorization | Chưa chạy delta; máy kiểm thử Python 3.12.14, không có PostgreSQL CLI/native lab | NOT_RUN |
| G1 formal / G2–G4 | Owner exact-SHA sign-off; authorized native pilot, latency/coverage/full ACK evidence | Formal G1 thuộc base PR #18; không chuyển sign-off sang delta Runner theo mặc định. Live chưa chạy | PENDING |

Bằng chứng: [regression.log](regression.log), [canonical_fixtures.json](canonical_fixtures.json).
Môi trường regression: Python 3.12.14, numpy 2.0.2, pandas 2.2.3, scikit-learn 1.6.1, scipy 1.16.3, PuLP 3.3.2, PyYAML 6.0.3, Pydantic 2.13.4, pytest 8.4.2. Model dependency lock giữ nguyên. Không thay cảnh báo thành lỗi hoặc bỏ test.

## Điều kiện bàn giao tiếp theo

- Review delta Runner (D-01, D-02; IF-01/03/04/05/06/08/09/10/11/12/13/14/15), CI PostgreSQL exact candidate, formal owner sign-off.
- Tạo plan mới ghi đúng Git SHA; gate G2 approval vẫn bắt buộc, không tái sử dụng plan cũ.
- Đo H1 native latency từng stage và tổng tick, bao gồm overhead local journal/ACK; audit skip/timeout/backpressure, Data SQL read-back, live calibration/coverage. Không thay guard để ép PASS.
- H5 giữ DEFERRED_EXPERIMENTAL theo D-08 B. Không đóng TC-I06 hoặc PASS_SYSTEM từ regression.
- Nếu batch đã đăng ký nhưng apply không resolve, không tạo batch thay; giữ journal, kiểm cùng run/batch với Data/SDN owner. Nếu orphan không có terminal intent cần QA quyết định xử lý; không tự resume, không tự đổi terminal status.
