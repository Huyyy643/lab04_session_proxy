# Bài tập Lecture 07: Client-Centric Session Proxy Simulator

## Thông tin chung

| | |
|---|---|
| **Trường** | Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| **Khoa** | Công nghệ Thông tin 2 |
| **Học phần** | INT1405 Hệ thống Phân tán |
| **Mã sinh viên** | N23DCCN026 |
| **Họ tên** | Nguyễn Quang Huy |
| **Lớp** | D23CQCNPM01-N |
| **Email trường cấp** | n23dccn026@student.ptithcm.edu.vn |

## Mô tả bài tập

**Thuộc chương:** Lecture 07 - Các mô hình nhất quán (nhóm bài tập chuyên cần).

Cài đặt proxy nằm giữa client và 3 kho dữ liệu nhân bản (S1, S2, S3). Proxy theo dõi vector phiên V_read, V_write; bảo đảm Monotonic Reads và Read-Your-Writes; mô phỏng độ trễ và sai lệch giữa các replica; chờ hoặc lấy write set còn thiếu khi client gặp replica cũ.

**Đề bài gốc trong danh sách bài tập:**

> **Client-Centric Session Proxy Simulator** (Python, Java, or Go)
>
> Client proxy between client apps and 3 replicated stores (S1, S2, S3) tracking session vectors (V_read, V_write).
>
> Key deliverables: Proxy & replica simulator code, stale-replica recovery trace, design report.

**Tiêu chí chấm:**

- Session Vector Tracking & Validation Logic (40%): Correct tracking and comparison of client V_read and V_write vectors.
- Monotonic Reads & Read-Your-Writes Enforcement (30%): Proxy enforces both session guarantees across replica switches.
- Stale Replica Write-Set Fetching & Recovery (20%): Proxy stalls and fetches missing write sets when routed to stale replica.
- Code Documentation & Design Report (10%): Clean code comments and clear explanation of session guarantee behavior.

## Cài đặt

1. Cài Python 3.10 trở lên (đã chạy thử với Python 3.13 trên Windows 11).
2. Tải repo về, mở terminal trong thư mục này.
3. Không cần cài thêm thư viện, chương trình chỉ dùng thư viện chuẩn của Python.

## Chạy chương trình

```powershell
py main.py
```

Chương trình tự chạy các kịch bản, tự kiểm tra kết quả và kết thúc bằng dòng:

```
[SYSTEM] Read-Your-Writes and Monotonic Reads Guarantees Preserved!
```

## Ảnh chụp màn hình

**Kết quả chạy chương trình (phần 1/2)**

![Kết quả chạy chương trình (phần 1/2)](hinh_anh/01_terminal.png)

**Kết quả chạy chương trình (phần 2/2)**

![Kết quả chạy chương trình (phần 2/2)](hinh_anh/02_terminal.png)

Log đầy đủ: [ket_qua_chay.txt](ket_qua_chay.txt).

## Các file trong thư mục

| File | Nội dung |
|---|---|
| `main.py` | Mã nguồn chương trình |
| `ket_qua_chay.txt` | Log đầy đủ của một lần chạy |
| `BaoCao.docx` | Báo cáo thiết kế |
| `hinh_anh` | Ảnh chụp màn hình |

Kiến trúc, thuật toán và giới hạn của bài được trình bày trong [BaoCao.docx](BaoCao.docx).
