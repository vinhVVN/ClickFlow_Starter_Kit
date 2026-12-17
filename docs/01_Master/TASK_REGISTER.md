# TASK_REGISTER — owner xuyên suốt

Ngày là deadline tháng 12/2026. Phát triển local khi dependency cluster chưa sẵn; chỉ nghiệm thu cluster sau gate tương ứng. Dependencies ghi điều kiện logic, không phải cấm bắt đầu trước. G3 data ready nghĩa là đã ingest dữ liệu cho train/test, không chờ toàn G3.

| ID | Owner | Hạn | Task | Dependency | Đầu ra cần nghiệm thu |
|---|---|---|---|---|---|
| INF01 | TV1 | 15 | Khảo sát CPU/RAM/disk/mạng | — | Inventory 4 máy |
| INF02 | TV1 | 15 | Chốt version ứng viên | INF01 | versions.env |
| INF03 | TV1 | 16 | Config cài đặt dùng chung | INF02 | XML/paths/env |
| INF04 | TV1 | 16 | LAN/VPN, host, SSH | INF01 | Kết nối hai chiều |
| INF05 | TV1 | 17 | HDFS 1 NN, 3 DN | INF03,04 | dfsadmin report |
| INF06 | TV1 | 17 | YARN 1 RM, 3 NM | INF05 | node list |
| INF07 | TV1 | 18 | Spark on YARN | INF06 | executor host log |
| INF08 | TV1 | 18 | Delta integration | INF07 | smoke_delta |
| INF09 | TV1 | 19 | Hive Metastore | INF08 | catalog share |
| INF10 | TV1 | 19 | Thrift Server | INF09 | Beeline SQL |
| INF11 | TV1 | 20 | Superset connection test | INF10; TV3 thử kết nối sớm | SQL Lab smoke |
| INF12 | TV1 | 21 | History Server | INF07 | event logs |
| INF13 | TV1 | 22 | Disk/resource monitoring | INF05,12 | capacity evidence |
| INF14 | TV1 | 25 | Benchmark worker scalability | G3 | EXP01 metrics |
| INF15 | TV1 | 26 | Delta features/recovery test | INF08,14 | T01/T15 evidence |
| INF16 | TV1 | 27 | Config/README/report | INF15 | Hạ tầng bàn giao |
| ETL01 | TV2 | 15 | Tải và kiểm nguồn REES46 | — | inventory |
| ETL02 | TV2 | 15 | Đo raw 5–7GB | ETL01 | bytes/checksum |
| ETL03 | TV2 | 16 | Profile & dictionary | ETL02 | DQ report |
| ETL04 | TV2 | 16 | Unified schema | ETL03 | contract review |
| ETL05 | TV2 | 17 | Download/staging/manifest | ETL04 | chunks stable ID |
| ETL06 | TV2 | 18 | Bronze ingestion | ETL05, INF08 (cluster) | bronze.events |
| ETL07 | TV2 | 18 | Silver cleaning | ETL06 | cleaned rows |
| ETL08 | TV2 | 19 | Quarantine/DQ | ETL07 | quarantine+metrics |
| ETL09 | TV2 | 19 | Silver fact_events/source_progress | ETL08 | named tables |
| ETL10 | TV2 | 20 | Incremental + idempotency | ETL09 | T05 |
| ETL11 | TV2 | 21 | Airflow | INF07 | scheduler + runner |
| ETL12 | TV2 | 22 | DAG end-to-end | ETL10, ANA07, ML04 | G2 run |
| ETL13 | TV2 | 23 | Kafka producer/consumer | ETL05 | topic+ack |
| ETL14 | TV2 | 24 | Structured Streaming replay | ETL13, INF08 | checkpoint + Bronze |
| ETL15 | TV2 | 25 | Benchmark full/incremental | G3 | EXP02 |
| ETL16 | TV2 | 26 | Retry/error/publish tests | ETL12, ANA12 | T06/T10/T15 |
| ETL17 | TV2 | 27 | Report/code docs | ETL16 | pipeline handoff |
| ANA01 | TV3 | 15 | Nghiên cứu funnel | — | use cases |
| ANA02 | TV3 | 16 | KPI definitions | ANA01 | grain/metrics |
| ANA03 | TV3 | 16 | Session/Gold design | ANA02 | contract review |
| ANA04 | TV3 | 18 | Session reconstruction | ANA03; ETL04 sample | session key/order |
| ANA05 | TV3 | 19 | fact_sessions | ANA04 | session entity |
| ANA06 | TV3 | 19 | dim_products + session_products | ANA04 | product entities |
| ANA07 | TV3 | 20 | Ordered funnel | ANA05,06 | funnel Gold |
| ANA08 | TV3 | 20 | Cart abandonment | ANA06 | cart Gold |
| ANA09 | TV3 | 21 | Product bottleneck | ANA07 | product Gold |
| ANA10 | TV3 | 21 | Journey | ANA05 | journey Gold |
| ANA11 | TV3 | 22 | Temporal | ETL09 | hourly Gold |
| ANA12 | TV3 | 23 | Incremental entity/Gold publish | ANA07–11,ETL10 | recompute+run |
| ANA13 | TV3 | 23 | Superset direct connection | INF10 | SQL Lab/datasets |
| ANA14 | TV3 | 24 | Dashboard | ANA12,13 | BI direct |
| ANA15 | TV3 | 25 | Query/format benchmark | G3 | EXP03 |
| ANA16 | TV3 | 26 | KPI/publish tests | ANA12,14 | T07–10 |
| ANA17 | TV3 | 27 | Report/code docs | ANA16 | analytics handoff |
| ML01 | TV4 | 15 | Purchase intention papers | — | method notes |
| ML02 | TV4 | 16 | Cutoff/label/features | ML01 | eligibility |
| ML03 | TV4 | 16 | Feature schema | ML02 | contract review |
| ML04 | TV4 | 18 | Feature engineering local | ML03 | prefix pipeline |
| ML05 | TV4 | 19 | Labels/leak tests | ML04 | label test |
| ML06 | TV4 | 19 | Temporal split | ML05 | split test |
| ML07 | TV4 | 20 | Constant & LR baseline | ML06 | dev model |
| ML08 | TV4 | 21 | RF | ML07 | dev model |
| ML09 | TV4 | 22 | Class imbalance/val tuning | ML08 | candidate params |
| ML10 | TV4 | 23 | Evaluation dev/full when ready | ML09 | metrics |
| ML11 | TV4 | 23 | Feature integration | ETL09,ANA05 | purchase_features |
| ML12 | TV4 | 23 | Registry/save model | ML10,11 | model artifacts |
| ML13 | TV4 | 24 | Final train/eval + inference | ML12,G3 data ready | active model |
| ML14 | TV4 | 24 | Predictions Delta | ML13 | gold predictions |
| ML15 | TV4 | 25 | Superset ML | ML14,ANA13 | ML dashboard |
| ML16 | TV4 | 26 | Final tests | ML14 | T11–13 metrics |
| ML17 | TV4 | 27 | Report/code docs | ML16 | ML handoff |
