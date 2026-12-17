# REFERENCES — tài liệu để kiểm chứng
## Yêu cầu môn học
HƯỚNG DẪN LÀM BÀI TẬP CUỐI KỲ MÔN XỬ LÝ DỮ LIỆU LỚN - HKI 2026-2027.docx (giảng viên cung cấp). Yêu cầu 70/30, pipeline khép kín và ngưỡng dung lượng là thông tin nhóm trưởng trao đổi, không phải chi tiết rubric trong DOCX. Hai bài mẫu Hadoop và hai báo cáo Lakehouse được dùng để tham khảo tổ chức, không sao chép code hoặc kết quả.
## Nguồn và công nghệ
- REES46 datasets: https://rees46.com/en/datasets ; archive https://data.rees46.com/
- Kaggle Multi-category: https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store ; Cosmetics: https://www.kaggle.com/datasets/mkechinov/ecommerce-events-history-in-cosmetics-shop
- Kích thước/tháng 10 tham khảo (tự xác minh lại): https://github.com/microsoftproject26/Privacy-Preserving-Shopping-Intelligence/blob/main/docs/data-source.md
- Hadoop HDFS architecture: https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
- Spark 3.5.7 on YARN: https://spark.apache.org/docs/3.5.7/running-on-yarn.html
- Spark Hive Tables: https://spark.apache.org/docs/3.5.7/sql-data-sources-hive-tables.html
- Spark Kafka integration: https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html
- Spark monitoring and tuning: https://spark.apache.org/docs/3.5.7/monitoring.html ; https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html
- Delta release compatibility: https://docs.delta.io/releases/ ; https://docs.delta.io/latest/delta-update.html ; https://docs.delta.io/latest/delta-streaming.html
- Airflow 2.10.5 install: https://airflow.apache.org/docs/apache-airflow/2.10.5/installation/installing-from-pypi.html
- Superset Spark SQL: https://superset.apache.org/docs/databases/supported/apache-spark-sql/
- Spark ML: https://spark.apache.org/docs/3.5.7/ml-guide.html ; https://spark.apache.org/docs/3.5.7/ml-classification-regression.html
## Bài báo và benchmark
- Esmeli et al., Towards early purchase intention prediction in online session based retailing systems, Electronic Markets (2021), https://doi.org/10.1007/s12525-020-00448-x
- Shopper intent prediction from clickstream e-commerce data with minimal browsing information, Scientific Reports (2020), https://doi.org/10.1038/s41598-020-73622-y
- Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores, PVLDB 2020, https://doi.org/10.14778/3415478.3415560
- Analyzing and Comparing Lakehouse Storage Systems, CIDR 2023, benchmark https://github.com/lhbench/lhbench

Links tra cứu 14/12/2026; đọc đúng version, lưu citations cho báo cáo. Compatibility documentation không đồng nghĩa toàn bộ stack đã được chạy chung.
