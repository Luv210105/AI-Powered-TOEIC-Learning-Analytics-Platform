"""
common.py — helper dùng chung cho DAG DP1/DP2/DP3: Airflow gọi Spark thế nào.

Cách tích hợp (xem sơ đồ trong docs/orchestration.md):
  1. Task Airflow là BashOperator. Lệnh bash = `docker exec toeic-spark-master spark-submit ... <job>.py`.
  2. Airflow gọi được `docker exec` vì container airflow có docker CLI (Dockerfile.airflow) và được
     mount /var/run/docker.sock + thêm vào group docker (group_add trong docker-compose.yml).
     -> Airflow nhờ Docker daemon của máy chạy lệnh BÊN TRONG container spark-master.
  3. spark-submit (client mode) chạy driver ngay trong spark-master, xin executor từ Spark master
     (spark://spark-master:7077); executor chạy trên spark-worker, đọc/ghi MinIO (s3a) và Postgres (JDBC).
  4. spark-submit chờ job xong mới thoát; exit code của nó = exit code của docker exec = kết quả task
     Airflow (0 -> success, khác 0 -> failed -> retry theo default_args).

Config lấy từ Airflow, đọc LÚC TASK CHẠY bằng Jinja template (không phải lúc parse DAG):
  - Variable   `spark_master`   : spark://spark-master:7077
  - Variable   `minio_endpoint` : http://minio:9000
  - Variable   `datahub_gms`    : http://host.docker.internal:8085 (nơi gửi kết quả data contract)
  - Connection `postgres_gold`  : host/port/db/user/pass Postgres (password được Airflow che trong log)
  - MinIO key: biến môi trường MINIO_ROOT_USER/PASSWORD của container airflow, để bash tự thay
    (`"$MINIO_ROOT_USER"`) nên giá trị không nằm trong lệnh hiển thị trên Airflow UI.

Hàm:
  - spark_submit(job, args): lệnh bash submit 1 job Spark (processing/spark/<job>).
  - validate_python(script): chạy validate script Python NGAY trong Airflow (nối postgres:5432).
  - contract_args(prefix): tham số cho validate_bronze.py: contract DP1 đã biên dịch + GMS + run id.
  - spark_job_urn(dag_id, task_id): URN job Spark mà listener lineage tạo cho 1 task Airflow.
"""

import sys

sys.path.insert(0, "/opt/airflow/repo/processing/spark")
from contract_runner import encode_bundle, load_contracts  # noqa: E402

SPARK_CONTAINER = "toeic-spark-master"            # container chạy driver (spark-submit client mode)
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
JOB_DIR = "/opt/spark-apps"                       # = ./processing/spark mount vào spark-master
PACKAGES = ",".join([
    "io.delta:delta-spark_2.12:3.2.0",            # đọc/ghi Delta Lake
    "org.apache.hadoop:hadoop-aws:3.3.4",         # filesystem s3a:// (MinIO)
    "org.postgresql:postgresql:42.7.4",           # JDBC ghi Gold/feature vào Postgres
    # DataHub Spark listener (OpenLineage bên trong). 0.2.18 là bản cuối biên dịch cho Java 8;
    # các bản >= 1.5 cần Java 21, container Spark đang chạy Java 11.
    "io.acryl:acryl-spark-lineage_2.12:0.2.18",
])

# --conf theo nhóm. Giá trị {{ ... }} do Airflow render lúc task chạy; "$VAR" do bash thay.
SPARK_CONF = {
    # Ivy cache: nơi tải --packages (thư mục ghi được trong container)
    "spark.jars.ivy": "/tmp/.ivy2",
    # MinIO qua s3a: endpoint nội bộ, path-style URL, không SSL, key từ env
    "spark.hadoop.fs.s3a.endpoint": "{{ var.value.minio_endpoint }}",
    "spark.hadoop.fs.s3a.access.key": '"$MINIO_ROOT_USER"',
    "spark.hadoop.fs.s3a.secret.key": '"$MINIO_ROOT_PASSWORD"',
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    "spark.hadoop.fs.s3a.aws.credentials.provider":
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    # Delta Lake: bật SQL extension + catalog
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    # Postgres: job đọc 3 conf tự đặt này để mở JDBC (xem pg_opts trong gold_dim.py)
    "spark.pg.url": "jdbc:postgresql://{{ conn.postgres_gold.host }}:{{ conn.postgres_gold.port }}"
                    "/{{ conn.postgres_gold.schema }}",
    "spark.pg.user": "{{ conn.postgres_gold.login }}",
    "spark.pg.password": "{{ conn.postgres_gold.password }}",
    # Lineage tự sinh (OpenLineage -> DataHub): listener đọc execution plan của Spark lúc chạy, gửi
    # dataset đọc/ghi + lineage mức cột + lịch sử run lên DataHub. Xem docs/openlineage.md.
    "spark.extraListeners": "datahub.spark.DatahubSparkListener",
    "spark.datahub.rest.server": "{{ var.value.get('datahub_gms', '') }}",
    # 1 job Spark / task Airflow: tên phải riêng từng task, trùng tên thì lineage ghi đè nhau
    "spark.datahub.flow_name": "{{ dag.dag_id }}.{{ task.task_id }}",
    # URN dataset khớp với URN đang có: s3a://bronze/raw_users -> s3, bronze/raw_users
    "spark.datahub.metadata.include_scheme": "false",
    # bỏ thư mục partition (landing/users/signup_date=...) khỏi tên dataset
    "spark.datahub.metadata.remove_partition_pattern": "'/[a-z_]+=[^/]*'",
    # gửi kèm schema (theo Spark) của bảng đọc/ghi -> UI vẽ được lineage mức cột cho cả bảng trên
    # MinIO (DataHub không tự crawl Delta ở đây). Bảng Postgres: schema từ Spark ghi đè schema của
    # recipe postgres cho tới lần chạy publish_governance.sh tiếp theo.
    "spark.datahub.metadata.dataset.materialize": "true",
    "spark.datahub.metadata.dataset.include_schema_metadata": "true",
}


def spark_submit(job: str, args: str = "") -> str:
    """Lệnh bash cho BashOperator: docker exec vào spark-master, spark-submit job `processing/spark/<job>`."""
    parts = ["docker", "exec", SPARK_CONTAINER, SPARK_SUBMIT,
             "--master", "{{ var.value.spark_master }}",
             "--packages", PACKAGES]
    for key, value in SPARK_CONF.items():
        parts += ["--conf", f"{key}={value}"]
    parts.append(f"{JOB_DIR}/{job}")
    if args:
        parts.append(args)
    return " ".join(parts)


def validate_python(script: str) -> str:
    """Lệnh bash chạy validate script Python ngay trong container Airflow (nối postgres:5432)."""
    return f"python /opt/airflow/repo/processing/{script}"


def contract_args(prefix: str) -> str:
    """Tham số cho job validate Spark: contract `<prefix>_*.yml` (base64), DataHub GMS, run id."""
    bundle = encode_bundle(load_contracts(prefix))
    return (f"--checks {bundle} --gms '{{{{ var.value.get('datahub_gms', '') }}}}' "
            f"--run-id '{{{{ run_id }}}}'")


def spark_job_urn(dag_id: str, task_id: str) -> str:
    """URN DataJob mà DataHub Spark listener tạo cho task (flow_name = '<dag_id>.<task_id>')."""
    name = f"{dag_id}.{task_id}"
    return f"urn:li:dataJob:(urn:li:dataFlow:(spark,{name},default),{name})"
