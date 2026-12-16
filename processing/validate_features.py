"""
validate_features.py — DP3 validate stage: chạy data contract của feature offline
(governance/contracts/dp3_feat_user_90d.yml) trên PostgreSQL.

Check: schema (key point-in-time + feature), không rỗng, user_id/event_timestamp/created_ts không
NULL, (user_id, event_timestamp) duy nhất, f_accuracy_90d trong [0, 1], các bộ đếm > 0, user_id có
trong dim_user. In PASS/FAIL, gửi kết quả lên DataHub, thoát exit code != 0 nếu có FAIL.

Chạy ở host: uv run python processing/validate_features.py
"""

import sys

from validate_gold import run_postgres_contracts


def main() -> None:
    """Chạy data contract DP3 trên feat_user_90d."""
    if run_postgres_contracts("dp3") > 0:
        sys.exit(1)
    print(">>> VALIDATE FEATURES OK: data contract DP3 PASS.")


if __name__ == "__main__":
    main()
