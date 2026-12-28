# ETL15–ETL16 – EXP02 trên cluster (27/12/2026)

Chạy lại **thực nghiệm**, không chạy lại Historical. Dùng cùng 358.703 event từ ngày 01–03/11/2019, phiên bản Delta được ghi trong kết quả local đã PASS. Hai phương án chạy liên tiếp trong cùng Spark application trên YARN, cùng cấu hình executor, dữ liệu đầu vào và cùng trạng thái logic ban đầu. Chỉ đọc Bronze đã commit, bao gồm kiểm tra manifest; không đo tải CSV hoặc ingestion Raw → Bronze; không đo ML/BI. V2 chỉ tái dựng session/product bị ảnh hưởng, Gold vẫn tạo đủ sáu snapshot.

## 1. An toàn

- Không merge/pull Git, không sửa cluster.yaml, không thay đổi DAG, release gate, Kafka, checkpoint, publish pointer hoặc metastore production.
- HDFS đích: hdfs://cf-master:9000/lakehouse/_etl15_16_sandbox/exp02_yarn_...; catalog in-memory riêng đúng Spark application. Các tên silver/gold trong test là tên **trong catalog sandbox**, không phải Hive production.
- Chỉ đọc hai đường dẫn production: bronze.events và bronze.ingestion_manifest, với versionAsOf từ result.json local. Chỉ lấy batch các ngày 01–03/11. Không chuyển 273.086 replay records. Không xóa dữ liệu.
- Chạy 2 executor, 1 core, 1024 MB + 384 MB overhead mỗi executor, driver 1536 MB. Có cùng 4 shuffle partitions cho full/incremental. HDFS vẫn là hạ tầng dùng chung nên cần một cửa sổ yên tĩnh: xác nhận TV3/TV4 không có job ghi/đọc nặng; đảm bảo Airflow không có run đang chạy/chờ. Launcher tự chặn RUNNING/ACCEPTED khác Thrift Server nhưng không thể ngăn job khác được submit sau đó. Không tự dừng ứng dụng nào.
- Nếu không đủ tài nguyên, chờ; không giảm replication, không stop dịch vụ. Nếu chủ động chạy 1 executor qua --executors 1, không tuyên bố multi-node benchmark.

## 2. Chạy từ cf-master

Giải nén vào thư mục repo bằng unzip, không ghi đè source đang dùng.

```bash
source ~/.bashrc
source ~/clickflow_env.sh
source /opt/bigdata/venv/bin/activate
cd ~/ClickFlow_Starter_Kit
export CLICKFLOW_DRIVER_HOST=100.102.28.29
unzip -n ETL15_16_Cluster_Kit.zip
yarn node -list
yarn application -list -appStates RUNNING,ACCEPTED
```

Sau khi xác nhận cửa sổ chạy riêng, thực thi:

```bash
python etl15_16_cluster_kit/run_etl15_16_cluster.py --window-confirmed
```

Có thể chạy nohup (chọn một cách, không chạy cả hai):

```bash
mkdir -p results/etl15_16
nohup python etl15_16_cluster_kit/run_etl15_16_cluster.py --window-confirmed > results/etl15_16/cluster_launcher.log 2>&1 &
tail -f results/etl15_16/cluster_launcher.log
```

Ctrl+C ở tail không dừng job nohup. Không restart khi đang chạy; xem YARN trước. Nếu chặn vì thiếu result.json, dùng --reference đường dẫn thực tế của kết quả local đã PASS, không chạy lại local. Nếu version Delta quá cũ không còn đọc được, dừng và báo lỗi.

## 3. Kết quả + ảnh cho Chương 5.3

```bash
RUN="$(cat results/etl15_16/cluster_run_id.txt)"
python etl15_16_cluster_kit/show_etl15_16_result.py "runtime/$RUN/result.json" --section benchmark
python etl15_16_cluster_kit/show_etl15_16_result.py "runtime/$RUN/result.json" --section tests
grep -E 'ETL15_16_ISOLATION|EXP02_EXECUTORS|ETL15_16_CLUSTER_SANDBOX_PASS' "results/etl15_16/$RUN.log"
```

Ảnh 1: khi chạy, YARN application list hoặc ResourceManager cho thấy Spark application RUNNING và tên experiment. Sau khi kết thúc có thể dùng yarn application -status APP_ID để ghi Final-State SUCCEEDED (chỉ xác nhận app; không thay thế PASS nghiệp vụ).
Ảnh 2: output --section benchmark: thời gian, I/O, shuffle, 10 bảng diff=0, executor hosts. Nếu có thể, ảnh Spark UI Executors bổ sung minh chứng nhiều host, không bắt buộc.
Ảnh 3: output --section tests: T06, T15, T10 (pointer không đổi khi lỗi rồi phục hồi).
Lưu benchmark.csv, result.json, log, ảnh gọn; không cần chụp mọi log setup hay audit JSON chỉ có PASS.

## 4. Điều kiện chốt

- ETL15: so sánh runtime + metrics, parity 10/10; cùng input 358.703 events; kết quả thực nghiệm một lượt/mode, thứ tự full rồi incremental, không phải benchmark cold-cache hoặc đo scaling; các bảng được phục hồi về cùng trạng thái logic, lịch sử file Delta/caches không hoàn toàn tương đương. Không đảm bảo incremental YARN nhanh hơn local hoặc hơn full trong mọi tình huống.
- ETL16: T06 6 input/2 valid/4 quarantine retry vẫn 4; T15 before=after=unique=358703, inserted=0; T10 audit reject Gold sai, pointer giữ nguyên, phục hồi publish, retry ALREADY_PUBLISHED. Đây là kiểm thử các thành phần thực tế trên YARN sandbox, không phải gây lỗi production Airflow DAG, không cập nhật manifest production.
- Cần ETL15_16_CLUSTER_SANDBOX_PASS và result.json status PASS; nếu YARN SUCCEEDED nhưng thiếu marker thì chưa chốt. Kiểm tra metrics_complete và multi_node_executors. Nếu có đúng một executor host thì nói là YARN một host, không nói đã benchmark đa máy.
- Đã soát script local thực tế, source tham chiếu integration/etl12-b và patch ANA12 V2; py_compile và 7 unittest launcher PASS tại môi trường chuẩn bị. **Chưa có quyền truy cập cluster thực để chạy end-to-end; kết quả thực nghiệm YARN phải lấy từ lần chạy trên cf-master.**
