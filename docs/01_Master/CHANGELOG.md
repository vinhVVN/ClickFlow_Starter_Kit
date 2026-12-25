# CHANGELOG
## v1.0 — 14/12/2026 (thiết kế ứng viên)
- 6 bộ guide, shared docs, machine schemas, local/cluster config, fixture và starter code.
- Làm rõ batch/replay ID, nguồn độc lập, session coverage, strict ordered funnel, Gold published snapshots, model registry và training/inference riêng.
- Pending TV1: khóa version/ports/resources thật sau smoke. Pending TV2: kiểm chứng dataset/thô 5–7GB và lịch nạp. Pending nhóm: chạy Spark integration và toàn hệ thống.

| Ngày | Version | Thay đổi | Lý do | Ảnh hưởng | Reviewer | PR |
|---|---|---|---|---|---|---|
| 14/12/2026 | v1.0 candidate | Initial design | Kickoff | all | Leader pending | — |
| 18/12/2026 | TV3 ANA03–04 | Tài liệu 9 bảng và reconstruct_sessions.py | Khóa phiên ETL04 | Giữ nguyên schema | Chờ review | — |
| 20/12/2026 | TV3 ANA05–08 | Ba bảng Silver và ba bảng Gold local | Đối soát fixture, E11, retry và dữ liệu tổng hợp | Chưa publish | Chờ review | — |
| 22/12/2026 | TV3 ANA09–11 | Product, journey, hourly và staging sáu bảng Gold | Kiểm tra fixture, E11, retry và dữ liệu tổng hợp | Giữ nguyên schema và con trỏ BI | Chờ review | — |

Mọi thay đổi contract/config phải đi cùng test và doc. Không cập nhật AI bằng thông tin cũ sau khi merge.
