"""
feature_offline.py — Phase 8 (DP3): tính feature table point-in-time feat_user_90d -> PostgreSQL.

Mỗi lần thi thử là 1 MỐC (reference point). Tại mỗi mốc, tính đặc trưng rolling 90 ngày TRƯỚC đó
(point-in-time: chỉ dùng answer có ans_date < ref_date, tránh data leakage).

Mỗi dòng feature có:
  - event_timestamp : mốc PIT (feature có hiệu lực tại thời điểm này)
  - created_ts      : lúc tính (dedup giữ mới nhất; khóa (user_id, event_timestamp) là duy nhất)

Write-Audit-Publish (DAG DP3): job chỉ GHI vào bảng staging (`--target staging.feat_user_90d`);
validate_features kiểm data contract trên staging; publish_features mới đưa staging thành bảng thật
public.feat_user_90d. Contract FAIL -> không publish, bảng thật giữ nguyên dữ liệu tốt lần trước.

Tham số:
  --target <bảng>  : bảng đích có schema (mặc định public.feat_user_90d, cho chạy tay bằng submit.sh)
  --inject-fault   : THÍ NGHIỆM — cố ý làm hỏng dữ liệu (f_accuracy_90d = 1.5 cho user_id % 50 = 0,
                     và nhân đôi 100 dòng) để chứng minh contract chặn được dữ liệu xấu.

Submit: bash processing/spark/submit.sh feature_offline.py [--target staging.feat_user_90d] [--inject-fault]
"""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SILVER = "s3a://silver"
WINDOW_DAYS = 90


def parse_args() -> argparse.Namespace:
    """Đọc tham số dòng lệnh: bảng đích và cờ bơm lỗi."""
    p = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    p.add_argument("--target", default="public.feat_user_90d", help="bảng đích, vd staging.feat_user_90d")
    p.add_argument("--inject-fault", action="store_true", help="cố ý làm hỏng dữ liệu (thí nghiệm)")
    return p.parse_args()


def ensure_schema(spark: SparkSession, table: str) -> None:
    """Tạo schema của bảng đích nếu chưa có (JDBC writer không tự tạo schema)."""
    if "." not in table:
        return
    schema = table.split(".", 1)[0]
    jvm = spark.sparkContext._jvm
    # Tạo Driver trực tiếp: jar nạp qua --packages nằm ở classloader riêng, DriverManager không thấy
    props = jvm.java.util.Properties()
    props.setProperty("user", spark.conf.get("spark.pg.user"))
    props.setProperty("password", spark.conf.get("spark.pg.password"))
    conn = jvm.org.postgresql.Driver().connect(spark.conf.get("spark.pg.url"), props)
    try:
        conn.createStatement().execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    finally:
        conn.close()


def inject_fault(feat: DataFrame) -> DataFrame:
    """Làm hỏng dữ liệu có chủ đích: accuracy ngoài [0, 1] và trùng khóa (user_id, event_timestamp)."""
    bad = F.col("user_id") % 50 == 0
    broken = feat.withColumn("f_accuracy_90d",
                             F.when(bad, F.lit(1.5)).otherwise(F.col("f_accuracy_90d")))
    duplicates = feat.orderBy("user_id", "event_timestamp").limit(100)
    return broken.unionByName(duplicates)


def main() -> None:
    """Tính feat_user_90d point-in-time và ghi PostgreSQL (bảng đích theo --target)."""
    args = parse_args()
    spark = SparkSession.builder.appName("feature_offline").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    answers = spark.read.format("delta").load(f"{SILVER}/stg_attempt_answers/")
    attempts = spark.read.format("delta").load(f"{SILVER}/stg_test_attempts/")
    # chỉ tính feature cho user có trong master data (stg_users): lượt thi của user không tồn tại
    # sẽ vi phạm contract user_id_fk_dim_user, nên lọc ngay từ nguồn
    known_users = spark.read.format("delta").load(f"{SILVER}/stg_users/").select("user_id")
    attempts = attempts.join(known_users, "user_id", "left_semi")

    # answer kèm user_id + ngày (ans_date)
    aw = (answers.select("attempt_id", "attempt_date", "part", "is_correct")
          .join(attempts.select("attempt_id", "user_id"), "attempt_id")
          .select("user_id",
                  F.col("attempt_id").alias("src_attempt_id"),
                  F.to_date("attempt_date").alias("ans_date"),
                  "part", "is_correct")
          .alias("a"))

    # reference point: mỗi lần thi = 1 mốc PIT
    refs = (attempts.select("user_id", "attempt_id",
                            F.col("start_ts").alias("event_timestamp"),
                            F.to_date("start_ts").alias("ref_date"))
            .alias("r"))

    # range join point-in-time: answer trong [ref_date - 90, ref_date) — TRƯỚC mốc, không gồm mốc
    joined = aw.join(
        refs,
        (F.col("a.user_id") == F.col("r.user_id"))
        & (F.col("a.ans_date") < F.col("r.ref_date"))
        & (F.col("a.ans_date") >= F.date_sub(F.col("r.ref_date"), WINDOW_DAYS)),
        "inner",
    )

    is_correct_int = F.col("a.is_correct").cast("int")
    feat = (joined.groupBy(
                F.col("r.user_id").alias("user_id"),
                F.col("r.attempt_id").alias("ref_attempt_id"),
                F.col("r.event_timestamp").alias("event_timestamp"))
            .agg(
                F.count("*").alias("f_questions_answered_90d"),
                F.countDistinct("a.src_attempt_id").alias("f_mock_test_count_90d"),
                F.round(F.avg(is_correct_int), 3).alias("f_accuracy_90d"),
                F.round(F.avg(F.when(F.col("a.part") <= 4, is_correct_int)), 3).alias("f_listening_acc_90d"),
                F.round(F.avg(F.when(F.col("a.part") >= 5, is_correct_int)), 3).alias("f_reading_acc_90d"),
            )
            .withColumn("f_listening_vs_reading_gap",
                        F.round(F.col("f_listening_acc_90d") - F.col("f_reading_acc_90d"), 3))
            .withColumn("created_ts", F.current_timestamp()))

    if args.inject_fault:
        feat = inject_fault(feat)
        print(">>> INJECT FAULT: f_accuracy_90d = 1.5 cho user_id % 50 = 0, nhân đôi 100 dòng.")

    feat = feat.cache()
    ensure_schema(spark, args.target)
    (feat.write.format("jdbc")
        .option("url", spark.conf.get("spark.pg.url"))
        .option("dbtable", args.target)
        .option("user", spark.conf.get("spark.pg.user"))
        .option("password", spark.conf.get("spark.pg.password"))
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save())

    print(f">>> FEATURE OFFLINE OK: {args.target} -> PostgreSQL ({feat.count():,} dòng, "
          f"rolling {WINDOW_DAYS}d point-in-time).")
    spark.stop()


if __name__ == "__main__":
    main()
