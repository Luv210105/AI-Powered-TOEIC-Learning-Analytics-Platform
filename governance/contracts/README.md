# Data contracts

Mỗi file = **1 data contract** cho 1 dataset, theo định dạng Data Contract của DataHub
(`datahub datacontract upsert -f <file>`). Tiền tố tên file cho biết pipeline chịu trách nhiệm:

| Tiền tố | Pipeline | Engine chạy check | Bước validate |
|---|---|---|---|
| `dp1_` | DP1 `dp1_ingest_bronze` | Spark SQL trên Delta (MinIO) | `processing/spark/validate_bronze.py` |
| `dp2_` | DP2 `dp2_silver_gold` | PostgreSQL | `processing/validate_gold.py` |
| `dp3_` | DP3 `dp3_feature_offline` | PostgreSQL | `processing/validate_features.py` |

Mỗi contract gồm:
- `schema`: các cột bắt buộc (json-schema) — kiểm cột có tồn tại.
- `data_quality`: danh sách check. `custom_sql` trả về **1 con số**, so với `operator`;
  `unique` kiểm cột không trùng. Tên bảng trong SQL là tên ngắn (`raw_users`, `dim_user`).

Quy ước operator: số dòng lỗi phải bằng 0 viết là `less_than: 1`; "không rỗng" viết là
`greater_than_or_equal_to: 1` (SDK DataHub bỏ mất tham số khi giá trị là 0).

Contract là **nguồn duy nhất**: bước validate đọc chính các file này để chạy check, rồi gửi kết quả
(PASS/FAIL + giá trị thực tế) lên DataHub. Xem `docs/governance.md`.
