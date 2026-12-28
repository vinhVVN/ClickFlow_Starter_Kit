# Báo cáo ML12 — Lưu model và quản lý phiên bản EPP v4

**Ngày báo cáo:** 21/12/2026  
**Phạm vi:** TV4 — EPP Cosmetics  
**Phụ thuộc:** ML11 cung cấp feature Gold và policy T đã khóa

## 1. Kết luận quản lý

ML12 đã hoàn thành phần code registry dành riêng cho EPP v4. Hệ thống có thể lưu RandomForest artifact, gắn model với source/policy/T, ghi metadata, quản lý trạng thái CANDIDATE/ACTIVE/RETIRED và chỉ load đúng model ACTIVE.

Bằng chứng hiện có:

~~~text
ML12 registry unit test: 2/2 PASS
Python compile: PASS
git diff --check: PASS
~~~

Artifact HDFS và Delta registry trên cluster thật chưa chạy, nên ML12 chưa được tuyên bố nghiệm thu production.

## 2. Vấn đề ML12 giải quyết

Nếu chỉ lưu model bằng tên file, có thể dùng nhầm model T=5 cho feature T=6, dùng sai policy hoặc không biết model nào đang active. Registry giải quyết bằng source_id, policy_version, model_version và feature_schema_hash.

## 3. Thành phần triển khai

File chính: machine_learning/epp_registry.py

### Hash schema

Hàm epp_feature_schema_hash(observation_t) băm danh sách 14 feature theo đúng thứ tự cùng với T. Model T=5 và T=6 luôn có hash khác nhau. Nếu tên, thứ tự hoặc số lượng feature thay đổi, model cũ bị từ chối khi load.

### Model version

Hàm make_epp_model_version(policy_version, batch_id) tạo version deterministic:

~~~text
random_forest_epp_v4_cosmetics_t05_batch_20261221
~~~

Retry cùng policy và batch tạo cùng version, tránh tạo artifact logic trùng.

### Lưu artifact

Hàm save_epp_model lưu PipelineModel vào thư mục model root theo version và không overwrite artifact đã có. URI artifact được lưu vào registry.

### Registry record

Hàm build_epp_registry_record tạo metadata gồm model_version, source_id, model_type, policy_version, feature_schema_hash, training_snapshot, model_uri, threshold, trained_at và status.

### Đăng ký và kích hoạt

Hàm register_epp_model MERGE record theo model_version. Khi activate=True, model ACTIVE cũ cùng source và policy được chuyển thành RETIRED. Lịch sử không bị xóa.

### Load model active

Hàm load_active_epp_model chỉ thành công khi có đúng một model ACTIVE, đúng source cosmetics, đúng policy và đúng hash schema/T. Nếu có 0 hoặc nhiều hơn 1 model ACTIVE, hệ thống fail rõ ràng.

## 4. Policy production

Production mặc định:

~~~text
source_id      = cosmetics
policy_version = epp_v4_cosmetics_t05
observation_t  = 5
model_type     = random_forest
~~~

Nếu tuning chọn T mới, phải tạo policy mới, ví dụ epp_v4_cosmetics_t06. Model T=5 cũ được giữ lại, không overwrite.

## 5. Kiểm thử

File test: tests/unit/test_epp_registry.py

| Test | Mục tiêu | Kết quả |
|---|---|---|
| Hash theo T | Hash T=5 khác T=6 | PASS |
| Metadata EPP | Source và model type đúng | PASS |
| Version retry | Cùng policy/batch tạo cùng version | PASS |

Kết quả:

~~~text
Ran 2 tests
OK
~~~

## 6. Luồng bàn giao

~~~text
ML11 tạo purchase_features
        ↓
ML13 train RandomForest và chọn threshold
        ↓
ML12 lưu artifact + registry record
        ↓
ML12 activate model
        ↓
ML14 load đúng model ACTIVE
        ↓
Batch inference
~~~

ML14 không được tự chọn model bằng tên file; phải truy vấn registry.

## 7. Tiêu chí nghiệm thu production

1. Artifact PipelineModel lưu được trên HDFS.
2. Retry không overwrite artifact.
3. Registry có đầy đủ metadata.
4. Hash đúng 14 feature và T.
5. Mỗi source/policy có đúng một model ACTIVE.
6. Model cũ chuyển RETIRED khi model mới activate.
7. Load lại model từ registry thành công.
8. Load sai T hoặc sai schema bị từ chối.
9. Retry không tạo dòng registry trùng.
10. Truy vết được model về training snapshot và batch.

## 8. Trạng thái

Đã hoàn thành:

- Registry API EPP v4.
- Versioning deterministic.
- Hash feature schema.
- Metadata record.
- Activation và load active model.
- Unit test và static validation.

Chưa thực hiện:

- Train model cuối trên dữ liệu nghiệp vụ.
- Lưu artifact HDFS thật.
- MERGE registry trên cluster thật.
- Load artifact từ HDFS.
- Kiểm thử activation trên Delta thật.
- Kiểm thử ML14 inference từ registry.

Kết luận:

~~~text
PASS   Code và unit validation
PENDING   Cluster/HDFS/Delta production validation
~~~

ML12 sẵn sàng nhận model cuối từ ML13 để đăng ký và activate trên cluster.

