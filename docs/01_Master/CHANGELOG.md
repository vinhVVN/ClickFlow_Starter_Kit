# CHANGELOG
## v1.0 — 14/12/2026 (thiết kế ứng viên)
- 6 bộ guide, shared docs, machine schemas, local/cluster config, fixture và starter code.
- Làm rõ batch/replay ID, nguồn độc lập, session coverage, strict ordered funnel, Gold published snapshots, model registry và training/inference riêng.
- Pending TV1: khóa version/ports/resources thật sau smoke. Pending TV2: kiểm chứng dataset/thô 5–7GB và lịch nạp. Pending nhóm: chạy Spark integration và toàn hệ thống.

| Ngày | Version | Thay đổi | Lý do | Ảnh hưởng | Reviewer | PR |
|---|---|---|---|---|---|---|
| 14/12/2026 | v1.0 candidate | Initial design | Kickoff | all | Leader pending | — |

Mọi thay đổi contract/config phải đi cùng test và doc. Không cập nhật AI bằng thông tin cũ sau khi merge.

## 17/12/2026 — TV4 ML04–ML06 local (chưa nghiệm thu integration)
- Thay starter bằng callable Spark DataFrame cho prefix-3, label có coverage và temporal split theo role v1; không sửa schema/config/version.
- Thêm fixture Spark tests, hướng dẫn API tại `machine_learning/README.md` và báo cáo `machine_learning/docs/ML04_06_local_report.md`.
- CLI ghi bảng vẫn fail rõ đến ML11; chưa có Delta MERGE/invalidation, cluster hoặc training.
- DOCX snapshot đề xuất train đến 21/10 khác role repo đến 20/10: giữ role hiện tại, thay đổi cần leader review; ML02/ML03 approval chưa xác nhận.

### TV4 — bổ sung luồng notebook theo yêu cầu
- Thêm `notebooks/06_feature_label_split_local.ipynb` với code feature/label/split theo từng cell, kết quả trung gian và fixture assertions. Giữ nguyên notebook 01–05; không áp các lựa chọn nghiên cứu khác contract vào bảng production.
- README ưu tiên notebook để người dùng kiểm tra và chỉnh logic trước khi đồng bộ module. Không thay schema/config hoặc tích hợp Delta.
