# PROJECT_PLAN — 15 ngày, 15–29/12/2026
![Timeline](../../assets/timeline.png)

| Ngày | TV1 | TV2 | TV3 | TV4 | Gate |
|---|---|---|---|---|---|
| 15 | inventory, version | tải, verify | nghiên cứu KPI | paper/cutoff | scope/source |
| 16 | mạng/config | profile, contract | grain/contract | feature/label | G0 khóa contract |
| 17 | HDFS/YARN | stage/manifest | session local | feature local | test |
| 18 | Spark/Delta | Bronze/clean | ordered entities | features | smoke |
| 19 | HMS/Thrift | Silver/DQ | sessions/products | label/split | G1 infra ready |
| 20 | SQL/BI test | retry incremental | funnel/cart | LR | nhỏ E2E |
| 21 | History | Airflow | product/journey | RF | job contract |
| 22 | disk/monitor | DAG | temporal/Gold | eval/dev | G2 MVP |
| 23 | support | Kafka producer/consumer | incremental/BI | feature/model | direct SQL |
| 24 | full monitoring | replay/full ingest | Gold/BI full | train final/inference | G3 full |
| 25 | EXP01 | EXP02 | EXP03 | EXP04/ML BI | lịch benchmark |
| 26 | recovery/Delta | retry/DQ | KPI test | leak/score test | G4 nghiệm thu |
| 27 | report/config | report/DAG | report/dashboard | report/model | freeze |
| 28 | diễn tập | diễn tập | diễn tập | diễn tập | đóng gói |
| 29 | nộp | nộp | nộp | nộp | deadline |

P0: 5 lớp, cluster, direct SQL/BI, 2 nguồn, batch Airflow, 3 use cases, ML LR/RF integrated, test. P1: incremental, replay, benchmark, failure test; incremental/benchmark tối thiểu giữ vì tên tối ưu, Kafka không chặn P0 nếu lỗi. P2: affinity, skew/salting, GBT/MLflow. Từ 22 nếu MVP chưa chạy, ngừng mở scope; tập trung sửa đúng owner. Báo cáo song song từ ngày 15; lưu evidence mỗi task. 25 benchmark lần lượt, không concurrent. Ngày 27 feature freeze, 28 rehearsal + zip + dự phòng, 29 nộp; không phát triển ngày cuối.

Mỗi task có owner và dependency ở TASK_REGISTER.md. Họp ngắn mỗi tối, cập nhật blocker ngay trong ngày. Mốc nghiệm thu theo TEST_CASES.md. Leader quản lý contract/config và merge, không làm thay. Cả nhóm demo. Nếu thành viên bận, cân nhắc giảm P2 chứ không cắt ngang ownership.
