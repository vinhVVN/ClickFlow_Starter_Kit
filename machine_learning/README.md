# ML ClickFlow — EPP Cosmetics

Luồng đang tích hợp đọc `silver.fact_events`, `silver.fact_sessions`, `silver.source_progress`; tạo 14 feature EPP và ghi `gold.purchase_features`. Thứ tự vector được định nghĩa ở `machine_learning/config.py`. Job production mặc định T=5, policy `epp_v4_cosmetics_t05`; T đếm view/cart/remove và phải khớp policy. Chỉ dùng sự kiện tại hoặc trước cutoff hợp lệ làm vector; label không là feature.

`contracts/tables.json` và `contracts/create_tables.sql` là schema EPP mới trong repo. **DDL `IF NOT EXISTS` không nâng cấp bảng đang tồn tại.** Trước khi dùng cluster, xem [kế hoạch migration, backup và rollback](docs/EPP_FEATURE_MIGRATION.md); không drop/overwrite bảng v1. Các báo cáo v1 và notebook cũ là lịch sử, không phải API EPP hiện hành.

`jobs/run_features.py` chỉ tạo DataFrame/audit; `jobs/build_purchase_features.py` mới ghi Delta. Job ghi yêu cầu `--stable-full-snapshot` sau khi operator xác minh Silver ổn định, đầy đủ và writer đã dừng. Nó ghi đầy đủ theo source/policy, vô hiệu hóa feature cũ không còn trong snapshot; không chạy cho batch con. Snapshot rỗng dừng an toàn. Writer không tự tạo bảng. Wrapper `scripts/submit.py` chưa truyền flag tùy chọn; với T=5 và bảng mặc định, có thể xác nhận bằng biến môi trường `CLICKFLOW_EPP_STABLE_FULL_SNAPSHOT=1` sau khi xác minh điều kiện. TV1/TV2 phải kiểm thử đường submit trên cluster trước khi nối DAG.

`feature_id` theo session, thời điểm cutoff UTC và policy; khi cutoff thay đổi, ID mới. `feature_updated_at` thay đổi khi ghi snapshot. View prediction được đề xuất chỉ hiện score mới hơn lần cập nhật feature và model ACTIVE; cần migrate view hiện có riêng. Chạy lại feature có thể tạm ẩn prediction đến khi chấm điểm lại. EPP hiện chỉ tạo observation trong split đủ điều kiện/finalized; chưa chứng minh inference trên phiên mở.

Train và inference nằm ở `jobs/train_model.py`, `jobs/predict_model.py`. Train chỉ lấy current features, split train và nhãn hợp lệ; inference dùng đúng model ACTIVE. Metric job train hiện mới in log, chưa chứng minh đã ghi `gold.ml_evaluation`.

Trước khi fit hoặc lưu model, train kiểm tra mỗi split train/validation/test có cả label 0 và 1; nếu thiếu thì fail và in split thiếu, không đăng ký model. Khi đủ, log `EPP_TRAIN_SPLIT_COUNTS` ghi số hàng theo lớp. Kiểm tra này không chứng minh số mẫu đủ lớn hay không có leakage. Job vẫn mặc định kích hoạt model sau train, vì vậy chỉ chạy trong catalog sandbox đã xác nhận cho đến khi owner duyệt cutover và kết quả đánh giá. Một batch ID đã lưu artifact không thể chạy lại bằng cách overwrite.

Kiểm thử local và điểm còn chặn cluster được liệt kê trong tài liệu migration. Không báo hoàn thành cluster chỉ vì fixture Spark/DataFrame PASS; cần Delta MERGE, view, retry, backup và rollback được kiểm chứng riêng.
