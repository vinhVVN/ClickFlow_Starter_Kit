# TV3 — Hướng dẫn phân tích nghiệp vụ và BI
**Bộ 04 / Analytics & BI Engineer · Owner TV3 · 15–27/12/2026**

## 1. Nhiệm vụ và kết quả cuối
Bạn chịu trách nhiệm từ `silver.fact_events` đến các entity Session/Product, Gold nghiệp vụ và Superset. Bạn phải trả lời được khách hàng rời bỏ ở bước nào, nhóm sản phẩm nào chuyển đổi thấp và hành vi nào đáng quan tâm. Không chỉ đếm tổng event rồi vẽ biểu đồ. Không xây dựng ETL nguồn hoặc mô hình thay TV2/TV4.

| Mốc | Công việc / bàn giao |
|---|---|
| 15–16/12 | ANA01–03: hiểu dữ liệu, KPI, grain, thiết kế session/product/Gold. |
| 17–19/12 | ANA04–06: session key, fact_sessions, fact_session_products, dim_products; test fixture. |
| 20–22/12 | ANA07–11: ordered funnel, abandonment, product bottleneck, journey/temporal. |
| 23–24/12 | ANA12–14: incremental session + Gold snapshot, Superset trực tiếp, chạy full data. |
| 25–26/12 | ANA15–16: query benchmark, xác minh KPI và publish/refresh. |
| 27/12 | ANA17: bàn giao Dashboard, code, SQL, báo cáo/demo. |

![Tư duy phân tích phễu](../../assets/funnel.png)

Đầu vào chuẩn: `silver.fact_events`, `silver.source_progress` do TV2 quản lý. Đầu ra: `silver.fact_sessions`, `silver.fact_session_products`, `silver.dim_products`, sáu bảng Gold business và view phục vụ BI. Không đọc raw CSV để dựng KPI chính. Data Contract là chuẩn. Dùng local fixture 10 dòng rồi 100 MB; sau 19/12 chuyển sang cluster bằng config.

<!-- PAGE -->
## 2. ANA01–06 — mô hình phiên và sản phẩm (15–19/12)
**Hiểu grain:** mỗi event là một hành động; một phiên có nhiều event, nhiều sản phẩm; một cặp phiên–sản phẩm có nhiều hành động. Một khách hàng có nhiều phiên. Dùng `source_id` để phân biệt 2 cửa hàng. Session key = SHA256(JSON array [source_id, user_id, user_session]) theo helper/SQL contract. Dùng mã phiên gốc (P0), loại session null khỏi KPI theo phiên và báo coverage; không tự nối khách qua khoảng 30 phút. Dữ liệu event vẫn được giữ cho thống kê event. Null brand/category không phải lỗi loại bỏ.

1. Dùng Spark DataFrame `groupBy` theo session_key, source_id, user_key; `min/max(event_time)`, counts theo type, `countDistinct(product_key)`, duration. `session_date = date(session_start UTC)`. `is_finalized`: source đã tiếp nhận đầy đủ event-time tới mốc >= session_end+30 phút, và không bị cắt biên dữ liệu; điều kiện do nhóm định nghĩa, không phải session timeout thực của cửa hàng. Dùng `silver.source_progress.complete_through`, không dùng clock hiện tại/max observed event. Late event có thể sửa cả phiên finalized, ghi lại và recompute. Không loại drop vì watermark máy móc.
2. `dim_products`: một product_key. Chọn category/brand non-null gần nhất theo event_time, tie-break event_id cho metadata (không khẳng định thứ tự hành vi); giữ source_id và product_id. Giá nằm ở fact_events, không lấy một giá tĩnh thay mọi event. Nếu danh mục đổi, document đây là metadata quan sát tại lần chạy; full Gold aggregate cập nhật lại.
3. `fact_session_products`: group session_key + product_key; lấy `first_view_time`, `first_cart_time`, `first_cart_after_view_time`, `first_purchase_after_cart_time`, `first_purchase_after_any_cart_time`, counts và các flag. Dùng group aggregate hoặc window + join với cặp key. Không collect_list toàn bộ dataset ở Driver. Giữ đầy đủ các cặp kể cả chỉ purchase (direct/no preceding). `session_date`, finalized lấy từ session entity.
4. Đăng ký Delta bằng schema có sẵn. Job `pipelines/sessions/build_sessions.py` đọc Silver bằng bảng và batch-id; cung cấp cùng config. Test case 10 events: 4 phiên và 5 cặp. Không gộp U1/S1 từ hai nguồn.

**Nghiệm thu:** unique key, không mất các event đủ điều kiện, min/max và counts khớp fixture. Cần mô tả phạm vi phiên và nguồn đầy đủ trước tính KPI. TV4 đọc trực tiếp fact_events + fact_sessions; không phụ thuộc code riêng của bạn ngoài contract.

<!-- PAGE -->
## 3. ANA07–09 — Ordered Funnel, Abandonment, Bottleneck (20–21/12)
Funnel chính dùng cùng session_key và product_key. Quy tắc strict event_time: `first_view` = min(view), `first_cart_after_view` = min(cart where time > view), `first_purchase_after_cart` = min(purchase where time > valid_cart). Nếu timestamp bằng nhau, ghi chú bất định, không dùng event_id để tạo thứ tự giả. Mỗi cặp chỉ đóng góp một lần, dù view nhiều lần. Mẫu SQL triển khai theo staged CTE/aggregations, sau đó left join với full cặp để giữ purchase-only.

| Metric | Định nghĩa |
|---|---|
| N1 / N2 / N3 | Cặp có view / cart sau view / purchase sau valid cart, trên cohort finalized. |
| View→Cart | N2/N1; overall = N3/N1; Cart→Purchase = N3/N2; denominator 0 → NULL. |
| Drop-off | 1 - tỷ lệ của bước; report count rơi rụng và tỷ lệ. |
| Cart abandonment | Cặp finalized có cart bất kỳ nhưng không có purchase sau cart đó (proxy). Denominator tất cả cặp có cart; cart không có view vẫn được tính. |
| Direct purchase | Purchase không đi qua đủ ordered funnel; report riêng. |

`gold.funnel_daily` grain source × session_date × run_id; `gold.funnel_by_category` thêm category_code; group theo category của dim_products tại run. `gold.product_performance` grain source/date/product/run. Xếp hạng sản phẩm có viewed_pairs >=100 (tham số config, đổi khi khảo sát) và conversion thấp hơn mức category cùng cohort; ưu tiên lượng view cao và chênh lệch tỷ lệ. Không gọi là nguyên nhân thất bại. Dùng count & sum để roll-up; không lấy AVG tỷ lệ ngày một cách máy móc. N3 ≤ N2 ≤ N1 mọi nhóm.

Ví dụ fixture: Multi có 3 cặp view, 2 cart sau view, 1 purchase sau cart; Cosmetics có 1 view, 1 cart, 0 purchase. Tổng 4/3/1, conversion 25%, bỏ giỏ 2/3 nếu finalized; late E11 thêm purchase đúng P1 của S2 → 4/3/2 và bỏ giỏ 1/3. S3 xem P1 mua P2 không được tính phễu hoàn chỉnh. Thực tế không khẳng định một phiên bỏ giỏ vĩnh viễn, thiếu dữ liệu thanh toán/tồn kho.

**Nghiệm thu:** test fixture và late update; gold output có count, ratio đúng; source không trộn. Nếu category null thì unknown. Nếu chọn phễu cấp distinct session, tạo KPI riêng với tên và grain khác.

<!-- PAGE -->
## 4. ANA10–12 — hành trình, thời gian, incremental (21–23/12)
Journey: sắp xếp event trong phiên, `lag(event_type)` để thống kê chuyển tiếp liền kề; loại/đánh dấu timestamp tie nếu thứ tự không biết. Bảng `gold.customer_journey` grain source × from_event × to_event × run_id. Không collect toàn bộ event list hoặc join Cartesian. Temporal: `gold.hourly_behavior` grain source × event_date × hour UTC × event_type × run_id; đếm events, distinct sessions khi có ID (ghi rõ missing session), tách purchase event khỏi order. Không cộng tiền đa nguồn; giá quan sát không phải doanh thu thật. Product affinity là P2.

**Incremental:** chọn session_key từ event batch mới và các phiên đổi trạng thái do source_progress tiến lên. Lấy lại toàn bộ Silver event của những phiên này, tính lại sessions và session_products; merge theo key. Nếu có thay đổi tạo/loại entity, xử lý stale rows trong affected keys một cách rõ ràng. Đổi metadata dimension có thể ảnh hưởng category cũ, nên P0 full recompute Gold từ entity Silver (không scan lại raw). Nếu cần, tối ưu affected dates/category sau khi xác minh đúng. Không tính additive distinct session bằng cách cộng các batch.

**Gold publication:** mỗi Gold business snapshot chứa run_id, batch_id stable qua retry. Khi chạy `pipelines/gold/build_gold_analytics.py --batch-id ...`, ghi toàn bộ snapshot cho run_id bằng `replaceWhere`/MERGE phù hợp, không append trùng. Cùng snapshot cả 6 bảng. TV2 validate rồi update `gold.publish_state` key business. Superset dùng views `gold.v_funnel_daily`, `v_funnel_by_category`, `v_cart_abandonment`, `v_product_performance`, `v_customer_journey`, `v_hourly_behavior` (script init tạo). Trước publish BI vẫn đọc run cũ; không cache kết quả khi demo. Không delete snapshot đang publish.

| Test | Kết quả mong đợi |
|---|---|
| Source collision | Multi S1 và Cosmetics S1 khác session_key. |
| Same timestamp | Không ép event ordering khi time bằng nhau. |
| Wrong product | View P1, purchase P2 không là cùng funnel. |
| Late E11 | Update phiên cũ; count event +1, số session không tăng, KPI khớp full rebuild. |
| Censoring | Phiên chưa đủ coverage không tính abandonment/ordered cohort chính. |

**Nghiệm thu:** cùng batch chạy 2 lần không đổi metrics; pipeline fail trước publish không đổi dashboard; after publish view đọc đúng run_id. So sánh full và incremental bằng exceptAll hoặc key + metric difference, không chỉ so row count.

<!-- PAGE -->
## 5. ANA13–17 — Superset, benchmark và báo cáo (23–27/12)
Cài Superset trong venv/container riêng theo bản ứng viên; PostgreSQL metadata riêng; dùng PyHive driver tương thích. TV1 cung cấp Thrift Server, auth và endpoint. URI dự kiến `spark://hive@clickflow-master:10000/gold`. Test SQL Lab `SHOW TABLES IN gold`, `SELECT * FROM gold.v_funnel_daily LIMIT 10`. Tạo dataset từ view SQL, chart và dashboard với filter source/date/category. Không upload CSV. Xử lý timeout bằng query nhỏ/cache và tuning, không đổi engine tự ý. Refresh sau publish, chỉ báo dữ liệu mới nhất nếu đã kiểm tra run_id và cache.

![Mockup Dashboard – số liệu minh họa](../../assets/dashboard.png)

| Tab | Nội dung |
|---|---|
| Overview | Events, sessions, DQ coverage, thời điểm update. |
| Conversion | N1/N2/N3, drop-off, abandonment, direct purchase. |
| Products | Top low-conversion có min view, category benchmark. |
| Journey | Transitions, hourly events, UTC. |
| System / ML | TV2 health / TV4 prediction và metric, thống nhất dashboard. |

EXP03: cùng input logic và schema, ba query (event count, funnel query trên entity cùng logic, time filter), so CSV và Parquet/Delta ở sandbox; đồng nhất columns, filter, cache, workers. Báo disk bytes, elapsed time và input bytes, không tuyên bố Delta luôn nhanh hơn Parquet. `EXPLAIN FORMATTED`, Spark UI. Ưu tiên benchmark chính, không giữ nhiều full copies.

**Bàn giao:** code sessions, gold; SQL query/check; export cấu hình dashboard Superset (metadata, không data CSV); ảnh SQL Lab đọc view, kết quả fixture & benchmark. Viết báo cáo về metric grain, funnel, hạn chế và phân tích thực tế; không chỉ liệt kê biểu đồ.

## 6. Prompt riêng cho AI
Tôi là TV3. Đọc master, data contract, integration, tech stack, AI instructions và ROLE_03_ANALYTICS. Dẫn dắt từ ANA01, giải thích grain, session gốc, source key, strict ordering, complete_through và KPI. Dùng PySpark/SQL đọc bảng Silver, kiểm thử fixture (4/3/1, late 4/3/2); triển khai incremental entity và Gold snapshot theo run_id. Superset đọc view qua Thrift, không import file. Mỗi bước có code, file, test, expected output và commit. Không tự đổi schema hoặc gộp người dùng giữa nguồn.
