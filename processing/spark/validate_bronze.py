"""
validate_bronze.py — DP1 validate stage: chạy data contract của Bronze (governance/contracts/dp1_*.yml).

Mỗi contract trỏ tới 1 bảng Bronze trên MinIO (vd s3 `bronze/raw_users`). Job đăng ký từng bảng Delta
thành view cùng tên (`raw_users`) rồi chạy các check trong contract bằng Spark SQL:
  - schema      : có đủ cột bắt buộc (gồm metadata ingest ingest_ts/source/batch_id)
  - custom_sql  : row count, NULL ở khóa, ...  (SQL trả 1 con số, so với operator)
  - unique      : khóa kỹ thuật không trùng
Kết quả (PASS/FAIL + giá trị thực tế) được gửi lên DataHub làm kết quả của data contract; schema
thực tế của từng bảng Bronze cũng được gửi lên (DataHub không tự crawl Delta trên MinIO ở đây).
Thoát với exit code != 0 nếu có FAIL -> Airflow đánh dấu task lỗi.

LƯU Ý: Bronze là RAW nên KHÔNG kiểm trùng business key (attempt_id, question_id) — 2% duplicate là
cố ý, Silver mới dedup. Chỉ kiểm khóa kỹ thuật (answer_id, user_id, question_id) là duy nhất.

Container Spark (Python 3.8) không có PyYAML, nên contract được Airflow (hoặc host) đọc + biên dịch
rồi truyền vào qua --checks (base64). Chạy tay ở host:
  bash processing/spark/submit.sh validate_bronze.py \\
       --checks "$(uv run python processing/spark/contract_runner.py bundle dp1)"
"""

import argparse
import sys

from pyspark.sql import SparkSession

from contract_runner import decode_bundle, publish_schema, run_contracts


def parse_args() -> argparse.Namespace:
    """Tham số: bundle contract (base64), địa chỉ DataHub GMS, run id của Airflow."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--checks", required=True, help="contract đã biên dịch (contract_runner bundle dp1)")
    ap.add_argument("--gms", default="http://host.docker.internal:8085",
                    help="DataHub GMS; chuỗi rỗng = không gửi kết quả")
    ap.add_argument("--run-id", default=None, help="dag run id của Airflow")
    return ap.parse_args()


def main() -> None:
    """Đăng ký bảng Bronze thành view, chạy contract DP1, gửi kết quả lên DataHub."""
    args = parse_args()
    contracts = decode_bundle(args.checks)

    spark = SparkSession.builder.appName("validate_bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for c in contracts:
        path = "s3a://" + c["entity"].split(",")[1] + "/"      # bronze/raw_users -> s3a://bronze/raw_users/
        df = spark.read.format("delta").load(path)
        df.createOrReplaceTempView(c["table"])
        if args.gms:   # công bố schema thực tế của bảng Bronze lên DataHub (MinIO không được crawl)
            publish_schema(c["entity"], [(f.name, f.dataType.simpleString()) for f in df.schema.fields],
                           args.gms)

    def scalar(sql: str):
        """Chạy 1 câu SQL trả về 1 giá trị."""
        return spark.sql(sql).collect()[0][0]

    def columns(table: str):
        """Danh sách cột của view."""
        return spark.table(table).columns

    n_fail = run_contracts(contracts, scalar, columns, args.gms or None, args.run_id)
    spark.stop()
    if n_fail > 0:
        sys.exit(1)     # báo FAIL cho Airflow
    print(">>> VALIDATE BRONZE OK: data contract DP1 PASS.")


if __name__ == "__main__":
    main()
