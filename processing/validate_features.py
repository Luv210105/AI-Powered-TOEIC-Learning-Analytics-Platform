"""
validate_features.py — DP3 validate stage (bước AUDIT của Write-Audit-Publish): chạy data contract
governance/contracts/dp3_feat_user_90d.yml trên PostgreSQL.

Check: schema (key point-in-time + feature), không rỗng, user_id/event_timestamp/created_ts không
NULL, (user_id, event_timestamp) duy nhất, f_accuracy_90d trong [0, 1], các bộ đếm > 0, user_id có
trong dim_user. In PASS/FAIL, gửi kết quả lên DataHub, thoát exit code != 0 nếu có FAIL
-> Airflow đánh dấu task failed -> publish_features không chạy.

Tham số:
  --schema staging : kiểm bản staging do feature_offline vừa ghi (DAG DP3 dùng cách này)
  --schema public  : kiểm bảng thật (mặc định, chạy tay)

Chạy ở host: uv run python processing/validate_features.py [--schema staging]
"""

import argparse
import sys

from validate_gold import run_postgres_contracts


def main() -> None:
    """Chạy data contract DP3 trên feat_user_90d (schema theo --schema)."""
    p = argparse.ArgumentParser(description="DP3: data contract feat_user_90d")
    p.add_argument("--schema", default="public", choices=["public", "staging"])
    args = p.parse_args()
    if run_postgres_contracts("dp3", schema=args.schema) > 0:
        print(f">>> VALIDATE FEATURES FAIL: {args.schema}.feat_user_90d vi phạm contract -> không publish.")
        sys.exit(1)
    print(f">>> VALIDATE FEATURES OK: {args.schema}.feat_user_90d đạt data contract DP3.")


if __name__ == "__main__":
    main()
