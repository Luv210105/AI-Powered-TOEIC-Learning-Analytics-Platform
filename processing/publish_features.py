"""
publish_features.py — DP3 bước PUBLISH của Write-Audit-Publish.

Chỉ chạy khi validate_features (audit trên staging) PASS. Trong MỘT transaction PostgreSQL:
  1. DROP bảng thật public.feat_user_90d
  2. ALTER TABLE staging.feat_user_90d SET SCHEMA public  (đổi schema, không copy dữ liệu)
DDL của PostgreSQL có transaction: lỗi giữa chừng -> rollback, bảng thật cũ vẫn còn nguyên;
người đọc không bao giờ thấy bảng rỗng hay dữ liệu chưa kiểm.

Chạy ở host: uv run python processing/publish_features.py
"""

import sys

from sqlalchemy import text

from validate_gold import pg_engine

TABLE = "feat_user_90d"


def main() -> None:
    """Đưa staging.feat_user_90d thành public.feat_user_90d (atomic)."""
    with pg_engine().begin() as conn:
        exists = conn.execute(text("SELECT to_regclass(:t)"), {"t": f"staging.{TABLE}"}).scalar()
        if exists is None:
            print(f">>> PUBLISH FAIL: không có staging.{TABLE} (feature_offline chưa chạy?).")
            sys.exit(1)
        n = conn.execute(text(f"SELECT COUNT(*) FROM staging.{TABLE}")).scalar()
        conn.execute(text(f"DROP TABLE IF EXISTS public.{TABLE}"))
        conn.execute(text(f"ALTER TABLE staging.{TABLE} SET SCHEMA public"))
    print(f">>> PUBLISH OK: staging.{TABLE} -> public.{TABLE} ({n:,} dòng).")


if __name__ == "__main__":
    main()
