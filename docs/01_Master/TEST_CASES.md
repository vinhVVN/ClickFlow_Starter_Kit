# TEST_CASES — nghiệm thu ClickFlow v1.0
Fixture tổng 10 valid events: multi 7, cosmetics 3; 4 sessions, 5 session-products, finalized giả định coverage đủ; ordered funnel N1=4 N2=3 N3=1; CR=25%, abandonment 2/3. Late E11: N=11, sessions 4, pairs 5, N1=4 N2=3 N3=2; CR=50%, abandonment 1/3. Retry E11 count không tăng. Fixture giả, không được tính vào dataset thật. ML fixture riêng. `python -m unittest discover -s tests -v` là reference test Python, không thay thế Spark integration test.

| ID | Test / Expected | Owner |
|---|---|---|
| T01 | Spark smoke HDFS Delta create/read/merge/time travel, count/versions đúng | TV1 |
| T02 | HDFS 3 DataNode, YARN 3 NodeManager, executor hosts thật | TV1 |
| T03 | 2 Spark sessions và Beeline/Superset đọc bảng Delta cùng catalog | TV1/TV3 |
| T04 | Raw checksum/count; stage fixture ổn định event IDs; full count accounting | TV2 |
| T05 | Nạp batch/replay lại không tăng unique event IDs | TV2 |
| T06 | Bad timestamp/event type/id → quarantine, null brand/price xử lý đúng | TV2 |
| T07 | 2 nguồn cùng user/product/session ID không gộp | TV2/TV3 |
| T08 | 4/3/1; wrong product; timestamp tie không ép order | TV3 |
| T09 | Late E11 update S2; 4/3/2; finalized correction; compare full/incremental | TV3 |
| T10 | Fail trước publish BI đọc run cũ; retry publish mới; SQL Lab no import | TV2/TV3 |
| T11 | Prefix không đổi khi future event đổi; purchase trước cutoff excluded; tie excluded | TV4 |
| T12 | No overlapping sessions/split; label NULL nếu censored | TV4 |
| T13 | Model registry/active, inference merge unique feature + model version | TV4 |
| T14 | Airflow scheduled batch 5–7GB hoàn thành theo DAG; BI/ML direct | all |
| T15 | Fail/retry an toàn không trùng; Kafka checkpoint resume nếu triển khai | all |
| T16 | Đo 1/2/3 worker, full/incremental, query, ML có raw log/app ID | all |

Ghi actual, expected, pass/fail, commit, timestamp, log link, owner. Không biến expected thành actual khi chưa chạy. Fault test trên sandbox, không reset hệ thống. Gate G0–G4 ở PROJECT_PLAN.
