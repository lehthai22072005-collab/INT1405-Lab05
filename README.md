# Lab 5 — Two-Phase Commit & Recovery

## Thông tin bài nộp

- Sinh viên: **Lê Hồng Thái**
- Mã sinh viên: **N23DCCN054**
- Email trường: **n23dccn054@student.ptithcm.edu.vn**
- Đơn vị: Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông – Phân viện TP. Hồ Chí Minh
- Môn học: **INT1405 – Hệ thống Phân tán**

Đề: `Lect05_transactions_and_fault_tolerance.pdf, slide 53–54` trong Htpt.zip.

## Chạy

Từ thư mục chứa file chạy, dùng Python 3.10 trở lên. Trên Windows dùng `py -m venv .venv` và thay `.venv/bin/python` bằng `.venv\Scripts\python.exe`.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python app.py
```

Mở http://127.0.0.1:5105. Ctrl+C để dừng.

## Cách hoạt động và ví dụ

Một Coordinator và ba Participant là bốn TCP process. Mỗi participant giữ số dư khởi tạo 1000; delta là thay đổi số dư trên **mỗi bản sao**, không phải chuyển tiền giữa các tài khoản.

1. **Tất cả COMMIT**: tự khởi động nhóm nếu chưa chạy; START ghi WAL → PREPARE → ba vote COMMIT/READY → Coordinator fsync DECISION COMMIT → gửi quyết định → participant fsync COMMIT rồi cập nhật số dư. Delta 100 cho ba số dư 1100.
2. **P3 từ chối**: P3 trả ABORT; global ABORT; số dư không thay đổi.
3. **Coordinator crash**: tất cả đã PREPARED nhưng Coordinator bị kill trước DECISION. Ba participant vẫn READY, giữ tài nguyên và chờ; không tự ABORT khi timeout. Bấm **Phục hồi Coordinator**: đọc START nhưng không có quyết định, fsync ABORT rồi gửi lại; participant giải phóng READY.
4. Chọn P1/P2/P3 rồi **Reboot node từ WAL**: số dư và quyết định đã bền vững được dựng lại, COMMIT lặp lại không cộng tiền hai lần.

WAL nằm tại `runtime/<mã-phiên>/<node>.jsonl`; append → flush → `os.fsync` trước trả vote hoặc quyết định. `runtime/current.txt` trỏ tới phiên hiện hành, nên đóng/mở web rồi Khởi động sẽ đọc lại cùng WAL. **Thí nghiệm mới** tạo phiên khác và giữ các file cũ. Mỗi lab runtime là một nơi lưu cục bộ dùng bởi các process; không dùng SQLite/MySQL/PostgreSQL.

State machine participant: INIT → READY → COMMIT/ABORT; từ INIT có thể vote ABORT. Quyết định cuối không được đảo. Coordinator lưu START/DECISION, gửi lại các quyết định cuối khi participant chưa phản hồi; READY participant truy vấn Coordinator sau reboot. Một giao dịch giữ READY làm giao dịch cạnh tranh bị từ chối.

Mô phỏng lỗi tiến trình trên filesystem cục bộ; không mô phỏng hỏng ổ đĩa hoặc mất cả máy. WAL reader bỏ phần dòng cuối bị ghi dở, không bỏ qua lỗi ở bản ghi đầy đủ. Không có hệ quản trị, nhưng **không được bỏ WAL** vì đó là yêu cầu đề.

## Cấu trúc

`app.py` phục vụ web và API Flask, `engine.py` chứa thuật toán của bài, `core.py` cung cấp tiện ích nền. Giao diện nằm trong `templates/` và `static/`. Có thể tải trace JSON trực tiếp từ trang web.

## Minh chứng

- [Ảnh chụp thực nghiệm](evidence/demo.png)
- [Trace giao dịch và recovery](evidence/2pc-trace.json)
- [WAL mẫu được sinh khi chạy](evidence/wal/)
- [Nhật ký console](evidence/console.txt)
