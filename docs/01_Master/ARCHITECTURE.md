# ARCHITECTURE — v1.0
![Kiến trúc](../../assets/architecture.png)

Nguồn archive → staging chunks (CSV đọc tuần tự, JSONL.GZ gắn ID, manifest) → scheduled batch / Kafka replay không trùng → Bronze → Silver events/DQ → sessions/products → Gold business + features/ML → SQL views → Superset. TV2 là owner Airflow, TV3/4 cung cấp job. TV1 cung cấp hạ tầng chung. Spark on YARN chạy driver trên Master, executor worker; HDFS phân tán 3 DataNode. HMS PostgreSQL lưu metadata catalog. Delta Log theo bảng. SQL Thrift Server dùng cùng config Delta/HMS; Superset chỉ đọc Gold views và pipeline health, không lưu fact riêng. 5 lớp Ingestion/Storage/Metadata/API/Consumption; Medallion là tầng chất lượng, không trùng 5 lớp.

![Cluster](../../assets/cluster.png)

Giải thích lựa chọn: HDFS thay cloud để tận dụng 4 máy thật; YARN điều phối; Spark cùng engine SQL/ETL/ML; Delta tăng transaction/version/schema/merge trên Parquet; HMS chia catalog giữa session; Kafka log sự kiện/offset, Airflow DAG/ retry; Superset SQL BI, MLlib tận dụng engine. PostgreSQL metadata không chứa dữ liệu sự kiện. Không thêm MinIO/Trino/K8s khi không có yêu cầu. Private lab, RF=2 không HA NameNode, một Kafka broker không HA. Điểm nghẽn đo thực tế, không giả định skew tồn tại.

![Lineage](../../assets/lineage.png)

Gold publish theo run; BI chỉ đọc latest published snapshot; ML có model registry và current feature riêng. Xem INTEGRATION_GUIDE và machine contracts. Luồng lịch sử/streaming không ghi Bronze đồng thời ở MVP. Airflow điều phối batch hữu hạn; streaming availableNow cho replay, không block DAG vô hạn.
