# CHANGELOG
## 27/12/2026 — TV4 triển khai bộ nghiệm thu ML15–ML16
- Giữ Cosmetics/f14/T=5 và config/schema/model hiện có. Mở rộng SQL dashboard bằng last_scored_at/coverage; thêm installer Superset 5 chuẩn bị 7 virtual datasets/11 chart, filter scopes, weighted ratios, histogram đủ 10 bucket và export cấu hình allowlist. Specification đã tạo; chưa kết nối/triển khai Superset thật.
- Bổ sung validation NULL/NaN/Infinity, unique current session, prediction metadata/threshold/completeness/freshness. Thêm audit read-only pin Delta versions, xác minh artifact, prefix/split/label Silver, metric cùng training feature version và retry so multiset (bỏ riêng scored_at). Thiếu lineage/retry evidence trả exit 2, lỗi thực exit 1; không silently PASS.
- Thêm runner fixture YARN sandbox kiểm tra future mutation/f14, early purchase/tie, boundary/censored và Delta MERGE/view retry/freshness/late cutoff. Fixture không ghi production hoặc drop/reset namespace.
- Local Spark 3.5.7 / Java 11 / Python 3.11.17, Delta fixture 3.3.2: **47 test PASS** (16 unit; 5 dashboard; 5 validation; 2 oracle; 1 Delta; 18 regression prefix/popularity/labels/split/readiness/handoff). AST và git diff --check PASS. Lần đầu fixture dashboard lỗi Decimal/float và naive timezone; sửa test sang UTC-aware, giữ log lỗi và log chạy lại.
- Evidence/commands/hashes: `results/ml15_ml16/local_verification.json`; chi tiết `results/ml15_ml16/README.md`, runbook `dashboard/ML15_ML16_RUNBOOK.md`. Model/metrics/count cũ không được dùng làm actual của lần này.
- Người dùng chạy cluster trong VM Master. Host workspace không kết nối được cf-master:8090/10000/9083 (DNS về localhost); chưa xác định IP/tunnel VM. Thêm preflight read-only `scripts/check_ml15_vm.py`. **ML15 deployment/UI và ML16 cluster acceptance vẫn BLOCKED**, cần log VM, lineage train và retry thật trước khi đóng task/ML17.

## 26/12/2026 — TV4 giới hạn plan string cho driver ML11
- Log fixture YARN do người dùng cung cấp có Java heap OOM trong spark-listener-group-eventLog/EventLogFileWriter; driver thực tế 512m. Thêm spark.sql.maxPlanStringLength=8192 trước action đầu tiên trong ml11_snapshot, áp dụng cả fixture và production đến Gold MERGE trong cùng session. Không đổi RAM, partitions, event-log enabled, T=5 hoặc f14.
- Đây là giới hạn mô tả plan theo tài liệu Spark 3.5.7, không cắt dữ liệu hay checkpoint lineage. Chưa chứng minh xử lý hết driver OOM trên cluster; cần chạy lại fixture YARN.
- Kiểm tra local: 12 unit test PASS; hai fixture T=5 PASS trong 59.703s trên Spark 3.5.7/Java 11/Python 3.11.17, có assert giới hạn 8192 và giữ f14/nhãn/audit. Log `/tmp/ml11_plan_unit.log`, `/tmp/ml11_plan_fixture.log`; git diff --check PASS. Local fixture chưa mô phỏng driver 512m và event log HDFS trên YARN.
## 26/12/2026 — TV4 giảm cache heap và giới hạn Window Prefix ML11
- Giữ nguyên file tài nguyên hiện có và 24 shuffle partitions. Cache trung gian ML11/Gold dùng DISK_ONLY, split dùng MEMORY_AND_DISK; materialize trước khi thu hồi đầu vào, giữ cleanup khi lỗi. Không sửa ETL, sessionization, contract, feature policy hay tạo bảng Delta mới.
- Prefix chỉ groupBy các cột cần thiết, giữ tối đa max(T) nhóm timestamp đầu trước cumulative Window; count từng nhóm giữ nguyên để phát hiện tie. Outcome toàn phiên tái sử dụng cho nhãn và thống kê max/p50/p95/p99; log START/DONE/FAILED, thời gian và số dòng từng bước.
- Local Spark 3.5.7 / Java 11 / Python 3.11.17: 12 unit test PASS; fixture gốc PASS (49.349s), fixture thêm 2.000 event tương lai và 2.000 event đồng thời PASS (52.329s). Cả hai đúng 7 phiên audit/3 feature/f14/nhãn và thu hồi cache. Lần đầu sandbox chặn socket, chạy lại với quyền localhost; còn warning native Hadoop, socket và plan dài.
- Regression Prefix: `python -B -m unittest discover -s tests/integration -p test_epp_prefix.py -v` PASS 3/3 (51.216s), đối soát notebook T=2..8, future mutation/repartition, empty và invalid mapping; log `/tmp/ml11_prefix_local.log`. `git diff --check` và parse AST năm file Python sửa đều PASS.
- Lệnh: `python -B -m unittest discover -s tests/unit -p 'test_epp*.py' -v`; Spark fixture qua `discover -s tests/integration -p test_ml11_snapshot.py`, chạy fixture mở rộng riêng bằng `-k long_session`. Dùng Python/Java hiện có theo `machine_learning/docs/ML11_MEMORY_OPTIMIZATION.md`. Log thực tại `/tmp/ml11_unit.log`, `/tmp/ml11_snapshot_local.log`, `/tmp/ml11_skew_local.log`.
- Chưa chạy YARN, Delta MERGE hoặc full dataset; chưa đo peak heap/spill/tốc độ. Gate kế tiếp: kiểm tra dung lượng/inode YARN local-dirs và HDFS, fixture YARN, smoke không ghi Gold rồi mới full. DISK_ONLY có thể hết đĩa; unpersist cache không đồng nghĩa xóa ngay shuffle. Driver trong config hiện có là 1536m khác 512 MB trong chat, giữ nguyên thay đổi của người dùng và cần đối chiếu trước submit.

## 26/12/2026 — TV4 tối ưu ML11 trên YARN
- ML11 dùng chung mapping Silver, split và kết quả tổng hợp theo phiên. Dwell dùng timestamp lớn hơn gần nhất trong prefix. View, cart và remove được tổng hợp cùng lượt. Giữ T=5, f14, chính sách nhãn, feature_id và MERGE toàn snapshot.
- Giới hạn thời gian lưu cache theo từng bước, kiểm tra số phiên audit, độ dài prefix và số dòng trước ghi. Theo dõi ML11_STAGE, EPP_ML11_FEATURE_BUILD trước ghi và EPP_ML11_MERGED sau khi MERGE trả về. Cache không khôi phục được giữa các application.
- Kiểm tra trên bản vá áp vào 2ce3f11 bằng git apply, compileall và `python -m unittest discover -s tests/unit -p 'test_epp*.py' -v` đạt 12/12. Fixture Spark 3.5.7 local bị chặn mở socket Py4J. Chưa chạy YARN, Delta hoặc đo mức giảm shuffle thực tế.
- Trên VM, chạy `PYTHONPATH="$PWD" python3 -m unittest discover -s tests/integration -p test_ml11_snapshot.py -v` trước, sau đó `PYTHONPATH="$PWD" bash scripts/submit.sh cluster tests/integration/test_ml11_snapshot.py --batch-id ml11_fixture_t05`. Kỳ vọng ML11_FIXTURE_PASS với 7 phiên, 3 dòng feature, không ghi Gold. Chạy full riêng khi đã xác nhận snapshot ổn định, không có writer đồng thời và đủ dung lượng.

## 24/12/2026 — TV4 smoke test mẫu nhỏ T=5
- Thêm `machine_learning/jobs/smoke_one_session.py`: chọn tối đa 10 phiên ngày 01/10 từ snapshot sessions v2, đọc đầy đủ tối đa 1000 event từ events v10, đối chiếu progress v2 trước khi tạo feature. Chỉ tính T=5, in một dòng và 5 tương tác đầu, không ghi Gold.
- `prefix.build_prefixes` nhận tùy chọn observation_windows; mặc định T=2..8 giữ nguyên. Mẫu ngày đầu chỉ kiểm tra popularity bằng 0, chưa kiểm tra lịch sử khác 0 hoặc chứng minh correctness toàn bộ tập dữ liệu.
- Thêm fixture `test_smoke_one_session.py` với oracle 5 view rồi purchase và kiểm tra giới hạn mẫu. Lần chạy local bị chặn tại Spark gateway bởi `SocketException: Operation not permitted`, chưa thực thi test body; chưa chạy cluster.

## 23/12/2026 — TV4 chặn train khi thiếu split đánh giá
- ML13 kiểm tra train, validation và test đều có label 0 và 1 trước khi fit, lưu artifact hoặc đăng ký model; log số hàng theo lớp khi đủ. Không thay split, feature hay policy.
- Fixture Spark local `test_epp_train_readiness.py`: 2/2 PASS, gồm thiếu validation không fit/lưu/đăng ký. Chưa kiểm thử trên YARN, dữ liệu thật hoặc Delta; điều kiện đủ hai lớp không thay thế kiểm tra leakage và độ đại diện mẫu.

## 22/12/2026 — TV4 đề xuất EPP cho bảng feature dùng chung
- Leader duyệt hướng schema EPP 14 feature theo xác nhận người dùng; đồng bộ JSON/DDL/config, feature writer, train filter, prediction view và tài liệu. Chỉ là thay đổi trong workspace, chưa triển khai bảng/view cluster.
- Feature ID theo session/cutoff/policy; full snapshot ghi `feature_updated_at`, vô hiệu hóa feature không còn trong snapshot; view dự kiến ẩn prediction cũ. Job yêu cầu operator xác nhận Silver ổn định và đầy đủ, một writer. `CREATE IF NOT EXISTS` không migrate bảng/view hiện có.
- Backup, diễn tập Delta MERGE/view và rollback còn bắt buộc; xem `machine_learning/docs/EPP_FEATURE_MIGRATION.md`. `scripts/submit.py` chưa truyền flag job. Test ML v1 cũ `test_ml_local.py` import API không còn trong module EPP; không coi test đó đã đạt.

## 21/12/2026 — TV4 EPP session adapter local
- Thêm `machine_learning/epp_session_adapter.py`: tái tạo session_key theo công thức TV3 từ fact_events để nối event với fact_sessions; không chia lại session, giữ source namespace và loại event thiếu session khỏi mapping.
- `tests/integration/test_epp_session_adapter.py`: 2 test methods PASS (10.132s), kiểm tra hash chính xác, cách ly nguồn, cờ session_missing và khóa session không tồn tại. Chưa chạy dữ liệu thật/cluster.

## 21/12/2026 — TV4 EPP pipeline local
- Thêm `machine_learning/epp_pipeline.py`, ghép split, daily popularity, prefix, f14 và labels; nhận session/mapping đã bàn giao, trả features + audit + popularity, chưa ghi Delta.
- `tests/integration/test_epp_pipeline.py`: 1 test xuyên suốt PASS (44.815s), fixture 2 session × T=2..8; feature 1/0, f14 và audit đúng. Log local nằm trong `runtime/epp_cosmetics/checks/`.
- Chưa chạy YARN, Silver thật hoặc Delta. Session/mapping chưa bàn giao; schema Gold trong contract là T=3/10 feature, khác flow EPP v4 Cosmetics/f14 nên writer cần thống nhất schema trước.

## 21/12/2026 — TV4 EPP labels local
- Thêm `machine_learning/epp_labels.py`: gán label 1/0/NULL sau cutoff, kiểm tra lại split/coverage/finalization và độ đầy đủ mapping bằng event_count/thời gian Silver; giữ nguyên f14/metadata, không chia lại session hoặc ghi Delta.
- `tests/integration/test_epp_labels.py`: 5 test methods PASS (74.565s), 56 dòng đủ T=2..8 giữ nguyên vector/metadata; đối soát nhãn 35 dòng với hàm notebook, chạy lại giống hệt. Có coverage biên microsecond, dữ liệu thiếu, source isolation, khóa/mapping sai và purchase trước/tại cutoff.
- Lần đầu lỗi adapter Spark→Pandas timestamp trong test; sửa chuyển fixture qua chuỗi UTC, không đổi module/dependency. Log cuối tại `runtime/epp_cosmetics/checks/epp_labels_local_20261221.log`; báo cáo/lệnh chạy tại `machine_learning/docs/ML11_epp_labels_local_report.md`.
- Thực chạy local[2], Spark 3.5.7 / Java 11 / Python 3.11.17 / Pandas 3.0.6; còn cảnh báo native Hadoop fallback/ResourceWarning socket. Chưa kiểm thử Python 3.10, dữ liệu thật, cluster hoặc Delta; chưa nghiệm thu ML11.

## 21/12/2026 — TV4 EPP f14 local
- Thêm `machine_learning/epp_features.py`: ghép daily popularity theo nguồn/product/ngày bắt đầu phiên; tổng hợp 14 feature DOUBLE đúng thứ tự, LEFT JOIN giữ cart-only, giữ NULL/dwell và weekday theo notebook. Không tạo label, train hoặc ghi Delta.
- Thay các cột metadata trùng tên feature (đặc biệt view_count toàn phiên từ Silver) bằng giá trị tính lại từ prefix; không dùng thống kê cuối phiên làm vector. Kiểm tra khóa trùng, số tương tác/cutoff, event ngoài prefix và timestamp kế tiếp sai.
- `tests/integration/test_epp_features.py`: 3 test methods PASS (38.614s). Đối soát hàm notebook trực tiếp: 15 dòng × 14 cột, đủ T=2..8, NULL khớp, sai số <1e-9. Có cart-only, ID thiếu/blank, duration=0, microsecond, tie, qua nửa đêm, weekday/weekend, BIGINT, lookup thiếu, input rỗng và các lỗi đầu vào.
- Lệnh: `JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=/home/nvbao/miniconda3/envs/cvision/bin/python /home/nvbao/miniconda3/envs/cvision/bin/python -B -m unittest discover -s tests/integration -p test_epp_features.py -v`.
- Chạy fixture local[2] ngoài sandbox được phê duyệt cho socket localhost, Spark 3.5.7 / Java 11 / Python 3.11 cvision; có cảnh báo native Hadoop fallback/ResourceWarning socket. Chưa kiểm thử Python 3.10, dữ liệu thật, cluster hoặc Delta; chưa nghiệm thu ML11.

## 21/12/2026 — TV4 EPP training prefixes local
- Thêm `machine_learning/epp_prefix.py`: nhận event/session/mapping có sẵn, chỉ xuất Cosmetics có split hợp lệ tại T=2..8; trả prefix_events, observations và audit. Không chia lại session, gán label hoặc ghi Delta.
- Đếm tương tác theo từng timestamp để nhận biết T cắt giữa nhóm đồng thời; không dùng event_id để suy diễn thứ tự hành vi. Loại purchase trước/tại cutoff; giữ cart-only và event khác ID dù trùng nội dung. Dwell dùng timestamp kế tiếp khác hiện tại, đã nằm trong prefix.
- `tests/integration/test_epp_prefix.py`: 3 test methods PASS (36.461s), đối soát trực tiếp hàm notebook về mẫu hợp lệ/cutoff/tập event, view/cart/remove counts và dwell; kiểm tra future mutation/repartition, empty, split NULL, source isolation, schema/mapping trùng/sai.
- Lệnh: `JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=/home/nvbao/miniconda3/envs/cvision/bin/python /home/nvbao/miniconda3/envs/cvision/bin/python -B -m unittest discover -s tests/integration -p test_epp_prefix.py -v`.
- Đã sửa lỗi truyền tuple vào Spark isin và chuẩn hóa datetime collect theo timezone máy về UTC trong oracle test. Kết quả cuối PASS trên local[2], Spark 3.5.7 / Java 11 / Python 3.11 cvision. Cảnh báo native Hadoop fallback/ResourceWarning socket còn từ runtime. Chưa kiểm thử Python 3.10, dữ liệu thật, cluster hoặc đầy đủ f14; chưa nghiệm thu ML11.

## 21/12/2026 — TV4 EPP daily popularity local
- Thêm `machine_learning/epp_popularity.py`: nhận events, sessions và mapping event→session được bàn giao; tính tỷ lệ view strict trước ngày bắt đầu phiên, tách source, giữ BIGINT product ID của Silver (hỗ trợ STRING cho mẫu notebook).
- Giữ lịch sử [01/10/2019, 01/03/2020), bổ sung ngày cần tra cứu trước Window cumulative; view thiếu product vẫn đóng góp mẫu số như notebook. Không collect full data, tạo session hoặc ghi Delta.
- Thêm `tests/integration/test_epp_popularity.py`: 4 test methods PASS (27.645s), gồm đối soát hàm Pandas trích trực tiếp từ notebook với sai số <1e-9, same-day/future mutation, ngày thiếu dữ liệu, qua nửa đêm, source isolation, empty/BIGINT, schema và mapping sai/trùng.
- Lệnh: `JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=/home/nvbao/miniconda3/envs/cvision/bin/python /home/nvbao/miniconda3/envs/cvision/bin/python -B -m unittest discover -s tests/integration -p test_epp_popularity.py -v`.
- Chạy local[2] ngoài sandbox được phê duyệt cho socket localhost, Spark 3.5.7 / Java 11 / Python 3.11 cvision. Có cảnh báo native Hadoop fallback/ResourceWarning socket. Chưa kiểm thử Python 3.10, dữ liệu thật hoặc cluster; chưa nghiệm thu ML11.

## 21/12/2026 — TV4 EPP split local
- Thêm `machine_learning/epp_config.py` theo nội dung người dùng duyệt: Cosmetics, f14, T=2..8, split tháng 10–12/2019 / tháng 1/2020 / tháng 2/2020.
- Thêm `machine_learning/epp_split.py`: nhận session có sẵn, gán split và lý do loại, kiểm tra UTC/schema/unique keys, coverage và đóng nhãn +30 phút. Không chia lại session, không tạo label 0/1 hoặc ghi Delta.
- Fixture `tests/integration/test_epp_split.py`: 3 test methods PASS (16.208s) trên Spark 3.5.7, Java 11, Python 3.11 môi trường cvision, local[2]. Chưa kiểm thử Python 3.10 theo pin dự án hoặc cluster.
- Lệnh: `JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=/home/nvbao/miniconda3/envs/cvision/bin/python /home/nvbao/miniconda3/envs/cvision/bin/python -B -m unittest discover -s tests/integration -p test_epp_split.py -v`.
- Lần chạy trong sandbox bị chặn socket Java gateway; chạy lại ngoài sandbox được phê duyệt và PASS. Có cảnh báo native Hadoop fallback và ResourceWarning socket từ runtime PySpark. Không sửa notebook, contract hoặc bảng cluster.

## v1.0 — 14/12/2026 (thiết kế ứng viên)
- 6 bộ guide, shared docs, machine schemas, local/cluster config, fixture và starter code.
- Làm rõ batch/replay ID, nguồn độc lập, session coverage, strict ordered funnel, Gold published snapshots, model registry và training/inference riêng.
- Pending TV1: khóa version/ports/resources thật sau smoke. Pending TV2: kiểm chứng dataset/thô 5–7GB và lịch nạp. Pending nhóm: chạy Spark integration và toàn hệ thống.

| Ngày | Version | Thay đổi | Lý do | Ảnh hưởng | Reviewer | PR |
|---|---|---|---|---|---|---|
| 14/12/2026 | v1.0 candidate | Initial design | Kickoff | all | Leader pending | — |
| 18/12/2026 | TV3 ANA03–04 | Tài liệu 9 bảng và reconstruct_sessions.py | Khóa phiên ETL04 | Giữ nguyên schema | Chờ review | — |
| 20/12/2026 | TV3 ANA05–08 | Ba bảng Silver và ba bảng Gold local | Đối soát fixture, E11, retry và dữ liệu tổng hợp | Chưa publish | Chờ review | — |
| 22/12/2026 | TV3 ANA09–11 | Product, journey, hourly và staging sáu bảng Gold | Kiểm tra fixture, E11, retry và dữ liệu tổng hợp | Giữ nguyên schema và con trỏ BI | Chờ review | — |

Mọi thay đổi contract/config phải đi cùng test và doc. Không cập nhật AI bằng thông tin cũ sau khi merge.

## 17/12/2026 — TV4 ML04–ML06 local (chưa nghiệm thu integration)
- Thay starter bằng callable Spark DataFrame cho prefix-3, label có coverage và temporal split theo role v1; không sửa schema/config/version.
- Thêm fixture Spark tests, hướng dẫn API tại `machine_learning/README.md` và báo cáo `machine_learning/docs/ML04_06_local_report.md`.
- CLI ghi bảng vẫn fail rõ đến ML11; chưa có Delta MERGE/invalidation, cluster hoặc training.
- DOCX snapshot đề xuất train đến 21/10 khác role repo đến 20/10: giữ role hiện tại, thay đổi cần leader review; ML02/ML03 approval chưa xác nhận.

### TV4 — bổ sung luồng notebook theo yêu cầu
- Thêm `notebooks/06_feature_label_split_local.ipynb` với code feature/label/split theo từng cell, kết quả trung gian và fixture assertions. Giữ nguyên notebook 01–05; không áp các lựa chọn nghiên cứu khác contract vào bảng production.
- README ưu tiên notebook để người dùng kiểm tra và chỉnh logic trước khi đồng bộ module. Không thay schema/config hoặc tích hợp Delta.

### 21/12/2026 — Kiểm thử bàn giao TV3 → EPP v4
- Thêm `tests/integration/test_epp_tv3_handoff.py`: dùng schema Silver TV3, tái tạo `session_key` bằng adapter từ `user_id/user_session`, loại event `session_missing`, rồi chạy pipeline f14/label T=2..8.
- Local Spark 3.5.7 `local[2]`: **1/1 PASS**; 17 event được mapping, 14 observation eligible, nhãn buyer=1/nonbuyer=0. Chưa chạy YARN, chưa ghi Delta.

### 21/12/2026 — Tạo entrypoint và Delta writer ML11
- Thêm `machine_learning/jobs/run_epp_features.py` để đọc trực tiếp `silver.fact_events`, `silver.fact_sessions`, `silver.source_progress` và dựng EPP v4.
- Thêm `machine_learning/epp_gold_writer.py` và `machine_learning/jobs/build_purchase_features.py`: tạo `feature_id`, kiểm tra schema/duplicate và `MERGE` theo khóa. Writer không tự sửa DDL; thiếu schema EPP v4 sẽ fail rõ.
- Cập nhật writer theo quyết định dùng notebook EPP v4 làm nguồn chuẩn: tự tạo bảng Delta khi target chưa tồn tại; không áp contract v1 vào flow này và không drop/overwrite bảng đang có.
- Production ML11 khóa một observation T, mặc định `T=5`; thêm `--observation-t` và policy version tự sinh `epp_v4_cosmetics_t05`. Tuning vẫn giữ T=2..8 ở ngoài Gold production.
- Thêm `machine_learning/epp_tuning.py` và `machine_learning/jobs/tune_epp_t.py`: RandomForest thử T=2..8, chọn theo validation PR-AUC/ROC-AUC, không đọc test; output policy version cho bước khóa production.
- ML12 EPP: thêm `machine_learning/epp_registry.py` để hash đúng 14 feature + T, lưu artifact không overwrite, MERGE registry theo model version và load đúng một model ACTIVE. Unit test registry 2/2 PASS.
- ML16 EPP: thêm `machine_learning/epp_validation.py` và test leakage/feature integrity/prediction keys; local Spark 2/2 PASS. Báo cáo tại `machine_learning/docs/ML16_validation_report.md`.

## 20/12/2026 — Notebook chia session nghiên cứu bằng Pandas
- Theo yêu cầu trực tiếp của người dùng: thêm `machine_learning/notebooks/epp_cosmetics/01_sessionization.ipynb`, chia phiên gốc khi gap > 30 phút; dùng source namespace, giữ record nguồn, tách dòng thiếu khóa/timestamp và không deduplicate theo nội dung.
- Notebook độc lập, xử lý từng partition, lưu Parquet và manifest vào run riêng; không đổi contract hay bảng production. README phân biệt notebook hoàn thiện với các bản nháp trước đó.
- Kiểm tra fixture và thực thi các code cell tuần tự bằng Python: PASS. Mẫu thật 1.000 phiên gốc / 5.666 event tạo 1.078 phiên; đọc lại output khớp. Chưa chạy full dataset hoặc Jupyter kernel (sandbox chặn socket).

### 20/12/2026 — Nối chia tập, 14 feature và checkpoint vào notebook Pandas
- Mở rộng ngay `01_sessionization.ipynb` theo yêu cầu dùng chung file: T=1..20 lượt view; bộ 12 feature dựa trên bài báo + Total Cart/Total Remove; giữ prefix trước mua, loại cutoff tie không xác định được T.
- Chia Train/Validation/Test theo thời gian đã thống nhất; history 01–07/10 tính popularity. Lưu Parquet sau từng stage, kiểm tra config/input và khôi phục từ checkpoint hoàn tất.
- Fixture tính tay/leakage/missing/tie/split PASS. Mẫu Cosmetics tạo 1.989 feature rows; rerun CACHE HIT, checkpoint mtime không đổi. Chưa chạy feature full hoặc huấn luyện. Không đổi contract production.

### 20/12/2026 — Chuẩn hóa schema notebook nghiên cứu snake_case_v2
- Theo yêu cầu đổi toàn bộ tên cột: English snake_case, tên thời gian có UTC/đơn vị, phân biệt original_session_id và session_id; 14 feature và metadata đổi đồng bộ trong cùng notebook.
- Adapter giữ nguyên schema nguồn; checkpoint/con trỏ version riêng, giữ artifact v1. Sửa thứ tự cell tạo sample và biến xem chi tiết để chạy từ đầu không NameError.
- Chạy toàn bộ code cell bằng Python và fixture: PASS. Mẫu 1.989 feature rows; đối chiếu toàn bộ bảng events/sessions/features v1-v2 sau rename bằng assert_frame_equal: PASS. Rerun không ghi lại checkpoint. Chưa chạy full dataset; không đổi contract production.

### 20/12/2026 — Cấu hình nơi lưu checkpoint notebook
- Gom CACHE_ROOT, FEATURE_ROOT và tên thư mục session/split/popularity/features vào cell cấu hình; hỗ trợ đường dẫn tương đối hoặc tuyệt đối và feature store riêng gắn với session run.
- Tách con trỏ checkpoint sample/full, tương thích con trỏ cũ khi đúng mode; in đường dẫn thực tế trong notebook. Không di chuyển hay ghi đè cache cũ.
- Kiểm tra khôi phục đường dẫn mặc định và luồng end-to-end mẫu trên thư mục tùy chỉnh: PASS, 1.989 feature rows. Giữ RUN_ALL_PARTITIONS của người dùng; chưa chạy full feature.

### 20/12/2026 — Train đủ tháng 10–12 và Popularity theo lịch sử ngày
- Cập nhật notebook theo yêu cầu: Train từ 01/10; Validation tháng 1, Test tháng 2. Thay warm-up cố định bằng count view theo ngày và lookup strict trước ngày bắt đầu phiên, source riêng; ngày đầu popularity=0.
- Giữ checkpoint chia phiên; split/popularity/feature mới vào features_v3_daily với implementation v3_1, không sửa artifact cũ.
- Fixture no-leakage/14 feature/split PASS; chạy sample 2.129 feature rows, rerun CACHE HIT. Lookup cộng dồn đối chiếu trực tiếp dữ liệu thật PASS. Chưa chạy feature full/model; giữ cấu hình full của người dùng.
