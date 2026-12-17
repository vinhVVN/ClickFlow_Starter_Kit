# ClickFlow Lakehouse — Cẩm nang dự án
**Bộ 01 / Dùng chung cho cả nhóm và AI · V1.0 · 15–29/12/2026**

## 1. Đọc trước khi bắt đầu
ClickFlow là đồ án môn Xử lý dữ liệu lớn: xây dựng và tối ưu Data Lakehouse phân tán phục vụ xử lý hành vi khách hàng và phân tích điểm nghẽn chuyển đổi thương mại điện tử. Nhóm gồm 4 sinh viên năm 2–3; mỗi máy tối đa 30 GB cho đồ án; dữ liệu thô thực 5–7 GB. Không cần xây dựng website bán hàng.

Theo hướng dẫn cuối kỳ HKI 2026–2027, nhóm phải giải thích chức năng 5 lớp Lakehouse, luồng xử lý và triển khai kiến trúc giải quyết bài toán; nộp báo cáo DOCX (có phân công, tài liệu tham khảo), dataset demo, project nếu có. Tất cả thành viên tham gia demo. Theo thông tin giảng viên trao đổi với nhóm: 70% đánh giá hiểu, xây dựng và vận hành Lakehouse; 30% ứng dụng AI/ML. Cần dữ liệu lớn, đa dạng, tiếp nhận theo lịch, tương tác trực tiếp, pipeline khép kín và giải thích vì sao dùng từng tool open source. Mức 5 GB cần xác nhận tính theo dữ liệu thô sau giải nén (không tự xem kích thước nén là kích thước thô).

| Mục tiêu | Tiêu chí nghiệm thu chính |
|---|---|
| Nền tảng phân tán | HDFS + YARN có 3 Worker trên 3 máy khác nhau; Spark ghi/đọc Delta; SQL từ ứng dụng ngoài. |
| Pipeline khép kín | Nguồn → Bronze → Silver → Gold; Airflow lập lịch, retry, nạp mới không trùng; không trao đổi CSV trung gian thủ công. |
| Phân tích | Phễu theo thứ tự trên cùng phiên–sản phẩm, bỏ giỏ, điểm nghẽn sản phẩm; Superset truy vấn bảng trực tiếp. |
| Tối ưu & vận hành | Đo 1/2/3 Worker, full vs incremental, lưu trữ/truy vấn; có test đúng, log và dung lượng. |
| ML | Spark ML dự đoán sau 3 tương tác; feature, model, đánh giá, inference và kết quả trở lại Lakehouse. |

**Nguyên tắc:** ưu tiên P0 (nền tảng, ETL, phân tích đúng, trực tiếp BI, ML cơ bản); P1 (incremental, Kafka replay, kiểm thử lỗi và benchmark); P2 (co-visitation, GBT, tuning sâu). Kafka không được làm chặn pipeline batch. Giảng viên không quy định từng sản phẩm bổ sung; thứ tự này là kế hoạch của nhóm. Không biến dự án thành buổi cài đặt công cụ hoặc notebook ML tách biệt.

Bắt đầu: đọc tài liệu này → đọc tài liệu ROLE của mình → đọc DATA_CONTRACT.md, TECH_STACK.md và INTEGRATION_GUIDE.md → chạy fixture → thực hiện task đầu tiên. Không cần đợi nhóm trưởng viết thay phân hệ.

<!-- PAGE -->
## 2. Kiến trúc và trách nhiệm

![Sơ đồ kiến trúc ClickFlow](../../assets/architecture.png)

| 5 lớp theo môn học | Ánh xạ vào ClickFlow |
|---|---|
| Ingestion | Download/staging, Airflow batch, Kafka replay & Spark Structured Streaming. |
| Storage | HDFS (block & replication), Delta/Parquet (file cột + transaction log), landing gốc. |
| Metadata | Hive Metastore quản lý tên, schema, location; Delta Log quản lý phiên bản/transaction từng bảng. |
| API | Spark SQL/DataFrame cho job; Spark Thrift Server cho truy vấn từ ngoài. |
| Consumption | Superset BI, SQL Lab, Spark MLlib feature/inference. |

Medallion Bronze/Silver/Gold là mức độ xử lý dữ liệu, không phải 5 lớp kiến trúc. Spark on YARN chạy trên cụm; Airflow điều phối job hữu hạn; Kafka đệm sự kiện lịch sử được phát lại, không phải nguồn live của cửa hàng. Dashboard đọc Gold bằng SQL, không cần export/import CSV. ML đọc Silver/Gold và ghi Gold. Delta đảm bảo ACID theo từng bảng, không phải transaction đa bảng tự động.

<!-- PAGE -->
## 3. Công nghệ và tài nguyên
Các phiên bản trong configs/versions.env là ứng viên cố định để thử nghiệm lab, không phải tuyên bố stack đã chạy. TV1 khóa phiên bản cài thực tế sau smoke test; mọi thay đổi phải cập nhật CHANGELOG và thông báo. Không nâng cấp theo gợi ý AI một mình.

| Công nghệ | Vì sao chọn / giới hạn |
|---|---|
| Ubuntu 22.04, Java 11, Python 3.10 | Môi trường Linux thống nhất; kiểm tra Java riêng cho Hive/Kafka nếu cần. Không cài thêm VM trong 30 GB nếu hết chỗ. |
| Hadoop 3.3.6 + HDFS/YARN | Lưu trữ phân tán trên máy thật, replication và điều phối CPU/RAM. |
| Spark 3.5.7 / Scala 2.12 + Delta 3.3.2 | ETL, SQL, ML cùng một engine; Delta 3.3.x tương thích Spark 3.5.x. |
| Hive Metastore 3.1.3 + PostgreSQL 15 | Catalog chia sẻ, DB metadata không chứa fact. Spark cần client Hive 3.1.3, jars thích hợp; Hive chạy JVM riêng nếu cần. |
| Kafka 3.9.1 KRaft | Replay có topic/partition/offset; 1 broker lab không HA, retention giới hạn. |
| Airflow 2.10.5 | Lập lịch và retry job; venv riêng, không chạy Streaming vô hạn trong DAG. |
| Superset 5.0.0 + PyHive | SQL trực tiếp qua Spark Thrift Server; DB metadata riêng, không import CSV. |
| Spark MLlib | LR và RF chạy trên bảng dữ liệu, không GPU; không cần framework nặng. |

Các bản đã chọn là môi trường học tập trên LAN/VPN tin cậy, không công khai port ra Internet. TV1 cần kiểm tra bản vá, dependency và license. Không dùng mật khẩu mặc định; secret để trong env ngoài Git. Chạy từng dịch vụ nặng luân phiên nếu RAM thiếu.

| Dịch vụ | Host / cổng ứng viên |
|---|---|
| HDFS / UI | clickflow-master:9000 / 9870 |
| YARN / Spark History | clickflow-master:8088 / 18080 |
| Hive Metastore / SQL | clickflow-master:9083 / 10000 |
| Kafka / Airflow / BI / PostgreSQL | clickflow-master:9092 / 8080 / 8089 / 5432 |

Tổng ổ Worker là 90 GB; RF=2 thì 45 GB vật lý dành cho HDFS tương đương ~22,5 GB logic. Dự phòng ít nhất 15 GB/Worker cho OS nếu tính trong ngân sách, phần mềm, shuffle và khoảng trống. Dùng `df -h`, `hdfs dfs -du -h`, Spark disk spill. Cấm sao dataset đầy đủ vào cả 4 máy. Đo thực tế khi staging, snapshot, Kafka và model tăng dung lượng; nếu thiếu, giảm staging trùng, dọn theo retention có kiểm soát, điều chỉnh workload (không xóa file Delta thủ công).

<!-- PAGE -->
## 4. Dữ liệu và cách tiếp nhận liên tục
| Nguồn | Phạm vi đề xuất |
|---|---|
| REES46 Multi-category | 2019-Oct.csv (~5,668,612,855 byte và 42,448,764 sự kiện theo một bản kiểm tra công bố; nhóm tự đo). |
| REES46 Cosmetics | Một số file tháng hoặc một khoảng thời gian đầy đủ sao cho tổng 5–7 GB; mục tiêu thêm 0,5–1 GB, đo thực tế. |

Dùng file chính thức [REES46](https://rees46.com/en/datasets), [archive](https://data.rees46.com/), [Multi-category Kaggle](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store), [Cosmetics Kaggle](https://www.kaggle.com/datasets/mkechinov/ecommerce-events-history-in-cosmetics-shop). Xác minh header, bytes sau giải nén, dòng dữ liệu, checksum, loại event và giá trị thiếu. Không tải hết 7 tháng. Không suy luận nguồn hiện phát giao dịch thật; đây là dữ liệu lịch sử. Ghi nguồn trong báo cáo và kiểm tra điều kiện phân phối dataset.

| Giai đoạn | Multi-category tháng 10 (đề xuất) |
|---|---|
| Historical | 01–20/10 UTC, nạp theo từng batch có ID cố định. |
| Scheduled incremental | 21–27/10 UTC, Airflow nhận ngày/chunk kế tiếp. |
| Streaming replay | 28–31/10 UTC, Kafka phát các chunk chưa nạp. |

Cosmetics có lịch riêng, thống nhất trước staging. Không gộp người dùng/sản phẩm cùng số ID giữa hai cửa hàng. Tất cả khóa kết hợp `source_id`. Không trộn cả ba đường nhận cùng một event; khi retry ID phải giữ nguyên. Ưu tiên archive gốc lưu một lần trên HDFS hoặc staging có quản lý; landing/chunk gzip chỉ giữ theo nhu cầu. Không giải nén cả bộ vào RAM. Các file raw của nguồn là CSV, JSON replay chỉ là biểu diễn khác, không phải nguồn nghiệp vụ mới.

**Data contract:** đọc bản chuẩn `DATA_CONTRACT.md`, `contracts/tables.json`, `contracts/create_tables.sql`. Bronze giữ trường gốc dạng string + metadata; Silver có timestamp UTC, khóa định danh, kiểu dữ liệu; trường sai thiết yếu vào quarantine; null thương hiệu/danh mục giữ unknown. Session gốc là phương án P0, missing session vẫn dùng cho KPI event, không tự tạo session để đưa vào phễu.

`event_id = SHA256(canonical JSON [source_id, SHA256(bytes CSV sau giải nén), logical_row_number])`. CSV parser tính số record từ 1, không gồm header (không phải physical line). Cùng event nếu retry/replay dùng chính ID từ staging. Hai event có nội dung giống nhau nhưng khác ID không tự xóa. Nguồn khác hoặc file khác chưa có bằng chứng là cùng một event thì không tự deduplicate.

<!-- PAGE -->
## 5. Quy ước nghiệp vụ và giao tiếp
![Luồng trách nhiệm](../../assets/lineage.png)

Grain chính của funnel là cặp (session_key, product_key). Với mỗi cặp: view → cart sau view → purchase sau cart. Dùng so sánh thời gian strict `>`; timestamp bằng nhau không đủ chứng minh thứ tự. N3 ≤ N2 ≤ N1. Chia tỷ lệ trên cùng grain; khi mẫu số 0 trả null, không trả 0 một cách tùy tiện. Ngày cohort là ngày bắt đầu phiên UTC. Nếu dùng distinct session phải công bố đó là KPI khác.

Bỏ giỏ: cặp đã có cart bất kỳ nhưng chưa có purchase sau cart, chỉ tính phiên finalized. Đây là proxy theo dữ liệu quan sát, không phải cart thực tại; remove_from_cart phân tích riêng nếu có. Không khẳng định lý do bỏ giỏ hoặc số đơn hàng/doanh thu thực. Giá là giá quan sát theo sự kiện, không có currency/quantity đáng tin cậy; không cộng chéo nguồn.

**Hợp đồng job:** `--config configs/cluster.yaml --batch-id <ID>`; job dùng tên bảng từ contract, trả exit code 0 nếu thành công hoặc no-op hợp lệ, khác 0 nếu lỗi. TV2 gọi job TV3/TV4 bằng Airflow, chỉ trao đổi ID/trạng thái qua XCom. `batch_id` ổn định; `run_id` xuất bản xác định từ batch (retry dùng lại). `common/spark_session.py` dùng chung. Mọi Spark job production chạy master YARN; local chỉ dùng fixture/small sample.

**Công bố kết quả:** Gold nghiệp vụ là snapshot theo run_id, cập nhật xong tất cả mới cập nhật một con trỏ `gold.publish_state`. View BI lọc run đã publish, tránh đọc snapshot dang dở. Không tuyên bố transaction đa bảng; không dọn run đang publish. Feature/prediction có khóa ổn định riêng, không sao chép toàn bộ vào mỗi snapshot. ML có run train độc lập, inference chỉ khi model hợp lệ đã được đăng ký. Chi tiết ở INTEGRATION_GUIDE.md.

<!-- PAGE -->
## 6. Phân công và tiến độ
| Thành viên | Sở hữu trọn phân hệ | Bàn giao |
|---|---|---|
| TV1 | Hạ tầng, Spark, Delta, catalog, Thrift, monitoring, benchmark cluster | Config, endpoint, smoke test, hướng dẫn khởi động. |
| TV2 | Dataset, staging, Bronze, Silver events, DQ, Airflow, Kafka, incremental ingestion | Event contract, manifest, DAG, health, retry. |
| TV3 | Sessions, product dimension, Gold nghiệp vụ, KPI, Superset, truy vấn | Các bảng/view, dashboard và benchmark. |
| TV4 | Feature, label, LR/RF, model, inference, BI ML | Bảng ML, model version, metric và test leakage. |

![Lịch triển khai](../../assets/timeline.png)

| Mốc | Điều kiện qua mốc |
|---|---|
| 16/12 | Khóa thiết kế, dữ liệu, giao diện; TV2–4 có fixture/local dev. |
| 19/12 | HDFS/YARN/Spark/Delta, Silver sample và catalog; TV1 kiểm tra endpoint. |
| 22/12 | DAG đầu cuối chạy nhỏ, Gold query trực tiếp; ML baseline, model nếu sẵn sàng. |
| 24/12 | Full 5–7 GB, 3 use case chính, BI, ML inference; Kafka nếu không chặn P0. |
| 25–26/12 | Benchmark và kiểm thử end-to-end; không chạy benchmark tranh tài nguyên. |
| 27–29/12 | 27 freeze; 28 diễn tập, đóng gói; 29 nộp đúng hạn. |

Nhóm trưởng họp ngắn mỗi ngày: commit/test nào xong, ngày mai đầu ra nào, blocker nào. Owner vẫn sửa task của mình đến đạt Definition of Done; hỗ trợ khi blocker không phải chuyển giao task dang dở. Nhóm trưởng có thể là TV1 nếu mạnh hạ tầng nhưng không kiêm toàn bộ TV2. Không gán tên khi chưa khảo sát năng lực.

<!-- PAGE -->
## 7. Benchmark và tiêu chí demo
| Thực nghiệm | Phương pháp / kết quả cần lưu |
|---|---|
| EXP01 (TV1) | Cùng workload và dữ liệu, 1/2/3 Worker thực tế (xác minh hostname); HDFS giữ nguyên; time, throughput, speedup T1/Tp; không giả định tuyến tính. |
| EXP02 (TV2) | Lịch sử + batch mới, full refresh vs incremental; cùng kết quả nghiệp vụ và event IDs; thời gian, bytes, shuffle, spill. |
| EXP03 (TV3) | Cùng schema, dữ liệu logic, query và cache; CSV vs Parquet/Delta, chi phí scan & format. Delta không mặc định nhanh hơn Parquet. |
| EXP04 (TV4) | Constant baseline, LR/RF trên cùng temporal split; PR-AUC, ROC-AUC, precision/recall/F1, time. |

Đo 3 lần khi khả thi, median; ghi cấu hình CPU/RAM/mạng, app ID, executor hosts, cache, phiên bản data và output count. Giữ lịch cluster riêng cho benchmark. Nếu không đủ thời gian, ưu tiên full dataset và 1–3 Worker hơn 27 lần đo dàn trải. Không gán số giả. Kiểm tra schema enforcement, time travel (bảng nhỏ), retry batch, session qua nhiều batch, source collision, BI refresh. Worker failure là P1 tùy điều kiện, RF=2 không đồng nghĩa HA toàn cụm.

**Kịch bản demo:** mở dashboard trước batch → HDFS/YARN UI → nạp batch thật theo lịch / replay → Airflow DAG, Spark UI → truy vấn Bronze/Silver/Gold bằng SQL Lab → refresh BI không import file → nạp lại batch, số liệu không tăng → benchmark → ML đọc feature, ghi predictions → hạn chế. Có log/video dự phòng nếu mạng lỗi, ghi rõ demo ghi trước.

Báo cáo: tổng quan, 5 lớp & data flow, lý do tool, thiết kế cluster/data contract, triển khai và pipeline, phân tích/benchmark, ML, kết luận/hạn chế. Mỗi người viết phần mình từ đầu và lưu minh chứng. Bảng phân công và nguồn tham khảo là bắt buộc. Dataset demo và source đóng gói theo yêu cầu cô; không đẩy file 6 GB hoặc secrets lên Git.

<!-- PAGE -->
## 8. Cách sử dụng tài liệu và AI
Mỗi thành viên đọc Word của bộ 01 và bộ vai trò tương ứng. Nạp cho ChatGPT/Gemini các file Markdown: PROJECT_MASTER.md, DATA_CONTRACT.md, TECH_STACK.md, INTEGRATION_GUIDE.md, AI_INSTRUCTIONS.md, ROLE tương ứng, PROJECT_PLAN.md; cung cấp thêm config thực tế, task ID và log khi làm. Không cần nạp tất cả DOCX. Dùng prompt vai trò nằm cuối hướng dẫn riêng. AI chỉ hướng dẫn trong contract; nếu phát hiện sai hoặc version xung đột, đề nghị sửa có căn cứ, không tự đổi.

**Nguồn chuẩn kỹ thuật:** `contracts/tables.json` và SQL tạo bảng là hợp đồng máy đọc; `configs/*.yaml`, `versions.env` là cấu hình; tài liệu hướng dẫn giải thích chúng. Khi cần thay đổi, nhóm trưởng duyệt PR cùng config/contract/test/doc; ghi CHANGELOG. Sau đó tất cả AI phải nhận bản mới nhất. Nếu có bất đồng, dừng tích hợp bảng liên quan và thống nhất trước khi code.

| Tình trạng | Hành động |
|---|---|
| Local chạy, cluster chưa sẵn | Dùng fixture Spark local; không thay code nghiệp vụ sang Pandas. |
| Dataset nguồn không tải được | Thử link chính thức/mirror Kaggle; kiểm tra checksum và kích thước; báo nhóm trưởng ngay ngày 15. |
| Spark/Hive/Kafka lỗi version | So log, jar, Python path và port; không đổi cả stack tùy ý. |
| Kafka trễ | Hoàn tất Airflow batch/incremental trước; báo cáo Kafka chưa hoàn tất nếu cần. |
| ML không có model | Không làm chặn Gold; log ML_NOT_READY, train riêng; tích hợp trước nghiệm thu. |
| Dung lượng gần hết | Dừng nạp batch mới; kiểm kê source/stage/Delta history/shuffle; xử lý có quy trình. |

**Tài liệu chính:** hướng dẫn cuối kỳ HKI 2026–2027 của môn học và yêu cầu bổ sung do nhóm trưởng cung cấp. Nguồn kỹ thuật được liệt kê đầy đủ trong REFERENCES.md. Hai bài mẫu dùng tham khảo tổ chức pipeline, không phải rubric bắt buộc. Các thông số stack và dữ liệu phải được kiểm nghiệm thực tế; bộ tài liệu là thiết kế triển khai, không phải báo cáo kết quả đã chạy.
