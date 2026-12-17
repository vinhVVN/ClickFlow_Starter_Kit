# ClickFlow — Developer Starter Kit
**Bộ 06 / Sử dụng repository, cấu hình, schema và kiểm thử · V1.0**

## 1. Mở gói và sử dụng
Giải nén toàn bộ ZIP vào thư mục dự án. Chính thư mục ClickFlow_Starter_Kit_V1 là repository skeleton; không tách các folder code thành bốn repo riêng. `README.md` là điểm bắt đầu; `AGENTS.md` là hướng dẫn cho AI coding agent. Sáu bộ trong `docs/` có cặp Markdown/Word cùng nội dung; Markdown và machine contracts là nguồn kỹ thuật, Word để đọc. Khi cập nhật thiết kế, sửa MD/config/contract/test trước; Word là snapshot cần xuất lại nếu muốn đồng bộ.

| Thư mục | Vai trò |
|---|---|
| docs/01_Master | Master + tài liệu context, tech, contract, plan, AI, references. |
| docs/02–05 | Hướng dẫn chi tiết từng phân hệ. |
| docs/06 | Hướng dẫn dev kit này. |
| configs / contracts / common | Cấu hình, schema, SQL DDL, SparkSession helper. |
| infrastructure / scripts | Mẫu XML, Spark config, health-check, submit, init, smoke. |
| ingestion / pipelines / streaming | TV2 và TV3 phát triển job theo giao diện. |
| machine_learning / dashboard | TV4 và TV3 phát triển feature/inference và BI. |
| orchestration/dags | Mẫu DAG để TV2 nối job. |
| tests / results | Fixture giả lập, expected, kiểm thử, số đo thực. |

**Không phải hệ thống đã chạy hoàn chỉnh:** các script kiểm thử, profile, stage, config loader/identity có sẵn; template Spark smoke, init, DAG và cấu hình cần môi trường Spark/Delta/HDFS/HMS. Các job có TODO sẽ fail rõ ràng cho đến khi owner triển khai. Không báo cáo starter là project đã chạy. Không tải dataset 5–7 GB kèm ZIP; nhóm tự tải chính thức, ghi manifest.

## 2. Khởi động local (không cần cụm)
```bash
python -m unittest discover -s tests -v
python scripts/inspect_source.py --input tests/fixtures/multi.csv
```
Fixture 10 events + late E11, bad record riêng và ML fixture chỉ phục vụ kiểm thử. Không tính dung lượng fixture vào 5 GB. Test chuẩn Python không cần Spark. Các test oracle giúp so đầu ra Spark của từng owner. Đọc tests/README.md.

<!-- PAGE -->
## 3. Local Spark và cluster config
TV1 khóa Spark/Delta/Java/Python sau khi thử. Local ưu tiên Spark binary giống cluster hoặc venv pin `pyspark==3.5.7`, `delta-spark==3.3.2`, `PyYAML==6.0.2`; không trộn với binary khác. Nếu dùng binary, môi trường Python chỉ cần dependencies. Tất cả worker phải có Python đúng path. Airflow/Superset/Kafka Python clients cài venv riêng.

```bash
# Khi Spark binary/Java đã sẵn sàng
bash scripts/submit.sh local scripts/smoke_delta.py \
  --batch-id local_001
bash scripts/submit.sh local scripts/init_tables.py \
  --batch-id init_001
```
Local dùng file URI, local catalog/Derby riêng trong thư mục `runtime/`; chỉ một JVM dùng local catalog tại một thời điểm. Không chạy nhiều SparkSession độc lập vào Derby đồng thời. Cluster sử dụng HDFS, Hive Metastore và `--master yarn`. `scripts/submit.sh` dùng configs/versions.env, configs/local.yaml/cluster.yaml, `common/` đóng zip cho executors. TV1 xác nhận paths, packages, resources, env trước chạy.

```bash
bash scripts/health_check.sh
bash scripts/submit.sh cluster scripts/smoke_delta.py \
  --batch-id smoke_001
bash scripts/submit.sh cluster scripts/init_tables.py \
  --batch-id init_001
```
Chạy từ repository root trên Master, theo đúng quyền; HDFS `/clickflow` tạo và phân quyền trước. Init tạo schema và tables/views bằng `CREATE ... IF NOT EXISTS`, không reset bảng. Smoke có đường dẫn riêng theo ID, nếu đã tồn tại cần chọn ID mới, không overwrite. Cần Spark/Delta jars, Maven network hoặc cache. HDFS UI, YARN UI, Thrift SQL được nghiệm thu theo ROLE_01. Mẫu XML không tự cài đặt daemon; thay placeholder, xem docs.

<!-- PAGE -->
## 4. Giao diện job, hợp đồng và DAG
![Sơ đồ DAG](../../assets/dag.png)

Job owner cung cấp CLI `--config` và `--batch-id`, đọc config bằng `common/config_loader.py`, khởi tạo Spark qua `common/spark_session.py`, đọc/ghi named tables. Batch ID chữ/số/_/-, không đưa user input chưa kiểm tra vào SQL. `contracts/tables.json` liệt kê exact field/type, key, owner, location; DDL sinh từ đó. Khi schema thay đổi, sửa cả contract/DDL/views/tests và update version. Không tự infer schema cho Silver. Tạo PR có test.

Ví dụ khi đã triển khai job:
```bash
bash scripts/submit.sh cluster pipelines/silver_events/clean_events.py \
  --batch-id batch_0001
```
DAG template được để paused, chỉ enable sau khi TV2 thay discover/manifest logic, kiểm thử từng job. `CF_PROJECT_ROOT` trên máy Airflow runner phải trỏ đến clone đã đồng bộ; log/exit code rõ. Không truyền dữ liệu lớn qua XCom, không chạy Spark streaming vô hạn trong DAG. Dùng model optional trước MVP; final cần model active.

Với mỗi feature branch: `git switch -c feature/<role>` từ develop; commit nhỏ, PR; review theo test; merge develop khi đạt; main là bản stable/demo. Không force push vào branch chung. Không commit secrets, local runtime, datasets, model binary, jar caches; `.gitignore` đã có mẫu. GitHub Issues: dùng `docs/01_Master/TASK_REGISTER.md` + mẫu issue; owner giữ task từ thiết kế đến nghiệm thu. Các mẫu daily update và change log giúp AI bắt kịp trạng thái mới.

<!-- PAGE -->
## 5. Kiểm thử và quy tắc tích hợp
| Gate | Điều kiện |
|---|---|
| G0 (16/12) | Fixture tests pass, version/contract/host được leader duyệt. |
| G1 (19/12) | Smoke Delta & SQL thực; TV2–4 chạy local theo cùng contract. |
| G2 (22/12) | Pipeline nhỏ khép kín, SQL/BI direct, publish/retry an toàn. |
| G3 (24/12) | Dataset 5–7 GB, use case chính, ML integrated, replay nếu kịp. |
| G4 (26/12) | Benchmark và kiểm thử thực tế, chụp evidence, freeze 27/12. |

Fixture chính có 10 valid event, 4 session (phân biệt source), 5 session-product, 4/3/1 funnel; late E11: 11 event, 4 session, 5 pairs, 4/3/2; replay E11 lần 2 không thay đổi. `tests/expected/` chứa kỳ vọng bằng tay. Dữ liệu test giả, không phải thống kê REES46. Khi test session finalized giả định source coverage đã đủ; E11 là event đến muộn phải sửa kết quả trước. Dữ liệu lỗi riêng, test quarantine. ML fixture có cả case purchase sớm, tie, thiếu label. Không chạy test destructive trên tables thật. Sandbox `/clickflow/_smoke` và local runtime tách biệt.

Mỗi task Done khi có: source code, test, schema đúng, retry nếu cần, output nằm ở bảng đã thỏa thuận, PR/commit, logs/screenshots, hướng dẫn và người làm tự giải thích. Nhóm trưởng kiểm tra gate, không nhận hộ task. Tất cả thành viên đọc MASTER, ROLE và AI_INSTRUCTIONS; cập nhật AI bằng version thực tế và log, không dùng nội dung AI cũ làm chuẩn.

## 6. Lệnh và an toàn
`hdfs dfsadmin -report`, `yarn node -list`, `hdfs dfs -du -h /clickflow`, SQL `SHOW TABLES`, `DESCRIBE HISTORY` là lệnh kiểm chứng. Không format NameNode, xóa Delta log, drop table, reset checkpoint hoặc bật VACUUM 0 HOURS để sửa lỗi. Backup/approval trước thao tác phá hủy. Đặt cả cụm trong private LAN/VPN, không expose unauthenticated UI. `results/` chỉ chứa số đo và minh chứng, không chứa dữ liệu bí mật. Báo thật mọi phần chưa làm, không ghi số liệu minh họa là benchmark.
