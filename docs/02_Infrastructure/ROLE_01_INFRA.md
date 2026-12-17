# TV1 — Hướng dẫn hạ tầng và Lakehouse
**Bộ 02 / Infrastructure & Lakehouse Engineer · Owner TV1 · 15–27/12/2026**

## 1. Nhiệm vụ và kết quả cuối
Bạn xây dựng nền tảng để TV2, TV3, TV4 có thể dùng chung Spark, HDFS, Delta và SQL. Không phải xây dựng nghiệp vụ funnel hoặc mô hình thay họ. Mỗi thành viên tự cài cấu hình trên máy mình theo hướng dẫn của bạn; bạn chịu trách nhiệm tương thích và nghiệm thu cụm. Đọc PROJECT_MASTER, TECH_STACK, DATA_CONTRACT, INTEGRATION_GUIDE trước.

| Mốc | Công việc / bàn giao |
|---|---|
| 15–16/12 | INF01–04: kiểm kê máy, khóa network/host, version ứng viên, đường dẫn; health-check network. |
| 17–18/12 | INF05–08: HDFS 3 DataNode, YARN 3 NodeManager, Spark on YARN, Delta read/write smoke test. |
| 19–20/12 | INF09–11: shared Hive Metastore, Thrift Server, Beeline và SQL Lab đọc bảng mẫu. |
| 21–24/12 | INF12–13: History Server, quan sát tài nguyên, hỗ trợ chạy full dataset; không làm thay job. |
| 25–26/12 | INF14–15: benchmark 1/2/3 Worker, versioning, schema, retry/worker loss nếu an toàn. |
| 27/12 | INF16: hoàn thiện config thật, README, minh chứng, báo cáo và demo. |

![Kiến trúc máy vật lý](../../assets/cluster.png)

Đầu vào: máy, LAN/VPN, quyền truy cập do thành viên cấp, configs ứng viên. Đầu ra: cấu hình chạy được, endpoint/port, SparkSession builder, SQL catalog, script start/stop/health, kết quả benchmark. Không upload IP cá nhân ra ngoài nhóm, password/SSH key không commit.

<!-- PAGE -->
## 2. INF01–04 — chuẩn bị và kết nối (15–16/12)
**Hiểu trước:** IP là địa chỉ, hostname là tên ổn định, SSH để quản trị; container/VM không tự nối giữa các máy. Chọn LAN có dây nếu được; nếu VPN, thử cả đường đi hai chiều. Mỗi máy có 30 GB dành cho đồ án, kiểm tra free thực tế. Không cài song song Docker image và VM nặng khi không cần. Dùng Linux native hoặc một môi trường Linux thống nhất được thử kết nối.

Trên mỗi máy, ghi lại kết quả (che thông tin nhạy cảm trước khi share ngoài nhóm):
```bash
hostname; ip -br addr
lscpu; free -h; df -h
java -version; python3 --version
```
1. Chọn Master có RAM/CPU tốt và chỗ cho staging, query server, metadata. Đặt hostname `clickflow-master`, `clickflow-worker1/2/3`. Thêm IP riêng tương ứng vào `/etc/hosts` trên tất cả máy. Cấu hình DNS nếu dùng VPN. Kiểm tra `getent hosts clickflow-master`, `ping -c 2`, `ssh clickflow@...` (tên user thống nhất, khóa riêng không chia sẻ; trao public key).
2. Cài bộ JDK, Python, Hadoop, Spark từ nguồn chính thức, xác minh checksum release. Dùng candidate trong `configs/versions.env`; thử Java cho từng service. Không dùng JDK 25 chỉ vì bài lab cũ chạy được. Tạo thư mục config, data, local spill; lưu trên phân vùng còn trống. Không hardcode IP trong job.
3. Mẫu `infrastructure/hadoop/*.xml.example` cần thay USER, DATA_DIR, RAM, CPU. Cổng trong `configs/cluster.yaml` chỉ là đề xuất. Mở firewall nội bộ đúng dịch vụ, không mở public internet. HDFS/YARN/Spark cần cả cổng daemon/driver/block manager, không chỉ UI. Nếu VM/NAT, xác minh worker có thể truy cập driver.
4. Chuẩn bị file `configs/versions.env` thực tế, `docs/actual_endpoints.md` (nội bộ), sơ đồ network và bảng tài nguyên. Cung cấp `HADOOP_CONF_DIR`, `SPARK_HOME` cho nhóm. TV2–4 có thể dùng Spark local cùng version trước.

**Nghiệm thu INF01–04:** tất cả hostname phân giải, SSH phù hợp, phiên bản log khớp, dung lượng dự phòng đạt, mạng hai chiều không chặn driver. Nếu không, xử lý network trước cài stack. Nếu hết ngày 16 vẫn lỗi, ghi blocker, cho các vai trò tiếp tục local.

<!-- PAGE -->
## 3. INF05–08 — HDFS, YARN, Spark, Delta (17–18/12)
**HDFS:** NameNode quản lý metadata, DataNode lưu block, RF=2 là 2 bản sao; Master không cần DataNode. Sao config `core-site`, `hdfs-site`, `workers` vào $HADOOP_CONF_DIR. Tạo thư mục theo tài khoản dịch vụ, kiểm tra quyền ghi. Chỉ khi tạo cụm mới hoàn toàn, chưa có namespace/dữ liệu, TV1 xác nhận backup và format NameNode đúng một lần; không format để sửa lỗi. Khởi động HDFS (`start-dfs.sh` nếu SSH/config phù hợp), kiểm tra:
```bash
hdfs dfsadmin -report
hdfs dfs -mkdir -p /clickflow/smoke
hdfs dfs -put tests/fixtures/multi.csv /clickflow/smoke/
hdfs fsck /clickflow/smoke -files -blocks -locations
hdfs dfs -cat /clickflow/smoke/multi.csv | head
```
**YARN:** cấu hình ResourceManager host, NodeManager CPU/RAM dựa trên `free -h`; chừa RAM hệ điều hành/daemon. `yarn.nodemanager.local-dirs` nằm trên thư mục local còn trống; `mapreduce_shuffle` nếu cần MapReduce. Khởi động `start-yarn.sh`; `yarn node -list -all` thấy 3 RUNNING. Không chạy YARN với user root. Cấu hình scheduler min/max allocation không vượt worker nhỏ nhất.

**Spark:** bản build Hadoop 3, Scala 2.12. Đồng bộ Python executable ở executors. `spark-submit --master yarn --deploy-mode client` chạy trên Master, driver đủ RAM và hostname mà worker truy cập được. Dùng `--packages io.delta:delta-spark_2.12:3.3.2` khi thử; Maven chỉ tải một lần vào cache đã kiểm soát. Kafka connector chỉ thêm ở job streaming. Delta cần 2 config extension/catalog ở mẫu Spark. Không trộn `pip install pyspark` bản khác với Spark binary.

```bash
bash scripts/submit.sh cluster scripts/smoke_delta.py \
  --batch-id smoke_001
```
Smoke đọc ghi Delta, MERGE nhỏ, kiểm tra time travel; chạy với đường dẫn `/clickflow/_smoke/` và ID mới. Không sửa dữ liệu nghiệp vụ. Kiểm tra executor host ở Spark UI; số executor không đồng nghĩa số Worker. Dùng `yarn logs -applicationId <app_id>` nếu fail. Lưu app ID, stdout, số worker thật.

**Nghiệm thu INF05–08:** 3 DataNode/NodeManager online, RF theo cấu hình, Spark chạy task trên nhiều máy, Delta smoke cho expected count/version. Không coi `local[*]` là cụm phân tán. `scripts/health_check.sh` kiểm tra trước tích hợp.

<!-- PAGE -->
## 4. INF09–11 — catalog và truy vấn (19–20/12)
**Hiểu trước:** HDFS biết file; Delta biết trạng thái/phiên bản bảng; Hive Metastore lưu tên bảng/location/schema; Spark SQL thực thi. Superset kết nối HiveServer2 protocol của Spark Thrift Server, không kết nối trực tiếp file HDFS.

1. Tạo PostgreSQL database/user riêng cho HMS, Airflow và Superset, mật khẩu env riêng. Tải JDBC PostgreSQL đúng JDK. Cấu hình `hive-site.xml` phía Metastore: URL PostgreSQL, driver, user, secret (không commit); khởi tạo schema bằng `schematool -dbType postgres -initSchema` chỉ khi DB mới, `-info` khi có schema. HMS 3.1.3 cần kiểm tra runtime JVM; dùng JVM riêng nếu Java 11 lỗi. Khởi động service `hive --service metastore` trên Master, port 9083. Spark client dùng `hive-site.xml` khác chứa `hive.metastore.uris`.
2. Spark Hive client config `spark.sql.hive.metastore.version=3.1.3` và `spark.sql.hive.metastore.jars=maven` (lab, cache trước; nếu mạng hạn chế TV1 chuẩn bị jars path phù hợp). Spark mặc định builtin Hive 2.3.9, không tùy tiện đổi version. Gọi `.enableHiveSupport()` khi tạo session. Chạy `scripts/init_tables.py` từ Master để tạo các bảng Delta bằng SQL template; không drop/recreate bảng đã có dữ liệu.
3. Thử từ một SparkSession khác: `SHOW DATABASES`, `SHOW TABLES IN bronze`, `DESCRIBE EXTENDED silver.fact_events`. Xác minh location là HDFS, provider delta; nếu chỉ đọc được ở session đầu, kiểm tra catalog và URI HMS.
4. Start Thrift Server trên Master bằng `$SPARK_HOME/sbin/start-thriftserver.sh --master yarn --deploy-mode client --properties-file ... --packages ...` với cùng Delta packages, Spark configs, Hive client, YARN network. `--hiveconf hive.server2.thrift.port=10000` (hoặc cấu hình tương ứng). Điều chỉnh executor budget để không chiếm hết cluster khi ETL chạy. Test Beeline:
```bash
beeline -u 'jdbc:hive2://clickflow-master:10000/default' \
  -n clickflow -e 'SHOW TABLES IN gold'
```
5. Hỗ trợ TV3 kết nối Superset `spark://hive@clickflow-master:10000/gold` qua PyHive; tài khoản/auth theo cấu hình thực. Test SELECT 10 dòng ở SQL Lab, không import CSV. Tránh mở cổng không auth ngoài mạng lab.

**Nghiệm thu:** từ hai session khác nhau và SQL Lab, đọc cùng bảng Delta; schema và count nhất quán. Cung cấp endpoint, cấu hình và quyền cho TV2–4. Nếu HMS chưa sẵn, local vẫn dùng catalog riêng để phát triển, không đổi contract chính.

<!-- PAGE -->
## 5. INF12–16 — monitoring, benchmark, nghiệm thu
Tạo `/clickflow/spark-events`, cấp quyền đúng user, bật `spark.eventLog.enabled=true`, `spark.eventLog.dir` và `spark.history.fs.logDirectory` cùng HDFS path. Start History Server; truy cập 18080. Theo dõi YARN UI, Spark UI, `df -h`, `hdfs dfs -du -h /clickflow`, CPU/RAM. Phân phối service PostgreSQL, Airflow, Kafka và Superset lại nếu Master thiếu RAM; cập nhật endpoint cho cả nhóm. Chỉ mở dịch vụ cần thiết trong lúc benchmark.

| Thực nghiệm | Tiêu chuẩn |
|---|---|
| EXP01 | Cùng job ETL/session workload, cùng input snapshot; giữ HDFS 3 DataNode, giới hạn compute 1/2/3 Worker thật. Dùng YARN node labels/queue hoặc cấu hình kiểm soát host, không chỉ đổi executor count. |
| So sánh | Chạy 3 lần nếu khả thi, không concurrent jobs, báo median, T1/Tp, throughput, spill, network và tài nguyên. |
| Delta | Smoke append/update/time travel/schema sai; dữ liệu test riêng. Không chạy VACUUM ngắn trên bảng thật. |
| Recovery | Khi đủ điều kiện, dừng một worker có chủ đích lúc chạy test, theo dõi retry/replica; không đụng NameNode production. Ghi hạn chế single Master. |

Nếu máy cấu hình khác nhau, speedup vẫn hữu ích nhưng efficiency theo số máy chỉ gần đúng. Ghi CPU, RAM, số core cấp. Benchmark fail cũng là kết quả cần báo cáo, không tự bịa speedup.

**Sản phẩm bàn giao:** cấu hình XML thật, `spark-defaults.conf`/`spark-env.sh`, phiên bản, endpoint, `start-cluster.sh`/`stop-cluster.sh` đã kiểm thử, health log, ảnh UI, `results/infra_benchmark.csv` (chỉ metrics, không phải dữ liệu trao đổi), hướng dẫn và chương hạ tầng. TV1 không giao tiếp bằng file đầu ra nghiệp vụ.

## 6. Prompt riêng cho AI
Tôi là TV1; hãy đọc PROJECT_MASTER.md, TECH_STACK.md, INTEGRATION_GUIDE.md, AI_INSTRUCTIONS.md và tài liệu này. Bắt đầu INF01, hỏi cấu hình từng máy, hướng dẫn từng lệnh theo đúng host, giải thích lý do, expected output và cách kiểm chứng. Không thay đổi version, port, schema hoặc format HDFS khi chưa được duyệt. Hoàn thành smoke test trước cài dịch vụ tiếp theo. Mỗi task có minh chứng, commit, blocker và bước tiếp theo. Tôi phải tự giải thích được HDFS, YARN, Spark, Delta, HMS và Thrift Server trước giảng viên.
