"""
validate_gold.py — DP2 validate stage: chạy data contract của Gold (governance/contracts/dp2_*.yml).

Contract của từng bảng Gold trên PostgreSQL (dim_user, dim_question, fact_question_attempt,
fact_mock_test_result, obt_student_learning_performance) gồm:
  - schema     : có đủ cột bắt buộc
  - custom_sql : row count, referential integrity fact -> dim, SCD2 (1 bản ghi current / user),
                 NULL ở khóa, range điểm [0, 990]
  - unique     : surrogate key không trùng
In PASS/FAIL, gửi kết quả lên DataHub (kết quả của data contract), thoát exit code != 0 nếu có FAIL
-> Airflow bắt lỗi.

Chạy ở host: uv run python processing/validate_gold.py
(trong Airflow: POSTGRES_HOST=postgres, DATAHUB_GMS=http://host.docker.internal:8085)
"""

import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

sys.path.insert(0, str(Path(__file__).resolve().parent / "spark"))
from contract_runner import load_contracts, run_contracts  # noqa: E402

load_dotenv()


def pg_engine():
    """Engine PostgreSQL Gold (localhost:5433 ở host, postgres:5432 trong Airflow)."""
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5433")
    return create_engine(
        f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
        f"@{host}:{port}/{os.environ['POSTGRES_DB']}"
    )


def run_postgres_contracts(prefix: str, schema: str = "public") -> int:
    """Chạy các contract `<prefix>_*.yml` trên PostgreSQL, trả về số check FAIL.

    schema="staging" (Write-Audit-Publish): đặt search_path = staging, public nên tên bảng trong SQL
    của contract (vd feat_user_90d) trỏ vào bản staging, còn bảng chỉ có ở public (vd dim_user) vẫn
    đọc từ public. Kết quả vẫn gửi vào contract của bảng thật, vì đây là bản sắp được publish.
    """
    with pg_engine().connect() as conn:
        if schema != "public":
            conn.execute(text(f"SET search_path TO {schema}, public"))
            print(f">>> AUDIT trên schema '{schema}' (search_path = {schema}, public)")

        def scalar(sql: str):
            """Chạy 1 câu SQL trả về 1 giá trị."""
            return conn.execute(text(sql)).scalar()

        def columns(table: str):
            """Danh sách cột của bảng trong schema đang kiểm."""
            rows = conn.execute(text(
                "select column_name from information_schema.columns "
                "where table_schema = :s and table_name = :t"), {"s": schema, "t": table})
            return [r[0] for r in rows]

        return run_contracts(load_contracts(prefix), scalar, columns,
                             os.getenv("DATAHUB_GMS", "http://localhost:8085"))


def main() -> None:
    """Chạy data contract DP2 trên Gold."""
    if run_postgres_contracts("dp2") > 0:
        sys.exit(1)
    print(">>> VALIDATE GOLD OK: data contract DP2 PASS.")


if __name__ == "__main__":
    main()
