# Dashboard (TV3/TV4)
Use Superset SQL Lab connection through Spark Thrift Server; create charts on gold.v_* views. Do not import CSV. Export dashboard configuration only after tests; do not include secrets. TV3 owns business dashboards; TV4 owns ML charts. See Role guides and contract.

ML15–ML16: xem [runbook triển khai và nghiệm thu](ML15_ML16_RUNBOOK.md).
`python3 dashboard/build_ml15.py` chuẩn bị specification; `--apply` tạo dashboard trên connection Superset hiện có.
Specification local không phải dashboard đã triển khai. Trạng thái/evidence tại `results/ml15_ml16/`.
