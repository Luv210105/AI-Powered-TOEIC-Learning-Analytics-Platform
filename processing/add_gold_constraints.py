"""
add_gold_constraints.py — thêm PK (dim surrogate key) + FK (fact -> dim) cho bảng Gold.

Mục đích: (1) referential integrity ở tầng DB, (2) DBeaver vẽ ERD có đường quan hệ dim–fact.
Idempotent: mỗi lệnh 1 transaction, bỏ qua nếu constraint đã tồn tại; FK chỉ thêm khi 0 orphan.

--drop-fk: gỡ 6 FK fact -> dim. DAG DP2 chạy bước này TRƯỚC gold_dim, vì Spark JDBC ghi đè
(mode overwrite) = DROP TABLE rồi tạo lại, mà PostgreSQL không cho DROP bảng dim đang bị FK tham chiếu.
Sau gold_fact, DAG chạy lại script (không cờ) để gắn PK + FK trên dữ liệu mới.

Chạy: uv run python processing/add_gold_constraints.py [--drop-fk]
"""

import os
import sys

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

# PK trên surrogate key của dim
PKS = [
    ("dim_user", "user_sk"),
    ("dim_question", "question_sk"),
    ("dim_test", "test_sk"),
    ("dim_date", "date_sk"),
]

# FK fact -> dim: (fact, cột, dim đích, cột đích)
FKS = [
    ("fact_question_attempt", "user_sk", "dim_user", "user_sk"),
    ("fact_question_attempt", "question_sk", "dim_question", "question_sk"),
    ("fact_question_attempt", "date_sk", "dim_date", "date_sk"),
    ("fact_mock_test_result", "user_sk", "dim_user", "user_sk"),
    ("fact_mock_test_result", "test_sk", "dim_test", "test_sk"),
    ("fact_mock_test_result", "date_sk", "dim_date", "date_sk"),
]


def run(eng, sql: str, label: str) -> None:
    """Chạy 1 câu lệnh trong transaction riêng, bỏ qua nếu lỗi (vd đã tồn tại)."""
    try:
        with eng.begin() as c:
            c.execute(text(sql))
        print(f"  [OK]   {label}")
    except Exception as e:
        print(f"  [skip] {label}  ({str(e).splitlines()[0][:60]})")


def drop_fks(eng) -> None:
    """Gỡ FK fact -> dim (để DP2 ghi đè được bảng dim)."""
    print("=== DROP FOREIGN KEY (fact -> dim) ===")
    for fact, col, _, _ in FKS:
        run(eng, f"ALTER TABLE IF EXISTS {fact} DROP CONSTRAINT IF EXISTS fk_{fact}_{col}",
            f"DROP FK {fact}.{col}")


def main() -> None:
    """Thêm PK cho dim + FK cho fact (nếu referential integrity đạt); --drop-fk thì gỡ FK."""
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5433")
    eng = create_engine(
        f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
        f"@{host}:{port}/{os.environ['POSTGRES_DB']}"
    )

    if "--drop-fk" in sys.argv:
        drop_fks(eng)
        print(">>> DONE.")
        return

    print("=== PRIMARY KEY (dim surrogate key) ===")
    for tbl, col in PKS:
        run(eng, f"ALTER TABLE {tbl} ADD CONSTRAINT pk_{tbl} PRIMARY KEY ({col})",
            f"PK {tbl}({col})")

    print("=== FOREIGN KEY (fact -> dim) ===")
    for fact, col, dim, refcol in FKS:
        with eng.connect() as c:
            orphans = c.execute(text(
                f"SELECT count(*) FROM {fact} f LEFT JOIN {dim} d "
                f"ON f.{col} = d.{refcol} WHERE d.{refcol} IS NULL")).scalar()
        if orphans == 0:
            run(eng, f"ALTER TABLE {fact} ADD CONSTRAINT fk_{fact}_{col} "
                     f"FOREIGN KEY ({col}) REFERENCES {dim}({refcol})",
                f"FK {fact}.{col} -> {dim}.{refcol}")
        else:
            print(f"  [SKIP] FK {fact}.{col} -> {dim}.{refcol}  ({orphans} orphan)")

    print(">>> DONE.")


if __name__ == "__main__":
    main()
