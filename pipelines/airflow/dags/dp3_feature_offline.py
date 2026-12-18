"""
dp3_feature_offline.py — DAG DP3: feature table offline feat_user_90d (point-in-time),
theo mẫu Write-Audit-Publish (WAP):

  feature_offline   (WRITE)   Spark tính rolling 90d PIT, ghi vào staging.feat_user_90d
        |
  validate_features (AUDIT)   data contract DP3 chạy trên bản staging, gửi kết quả lên DataHub
        |                     FAIL -> task đỏ -> publish_features bị upstream_failed
  publish_features  (PUBLISH) staging -> public.feat_user_90d trong 1 transaction

Bảng thật public.feat_user_90d chỉ đổi khi dữ liệu mới đạt contract.

Thí nghiệm dữ liệu xấu: trigger với conf {"inject_fault": true} -> feature_offline cố ý làm hỏng dữ
liệu (accuracy 1.5, trùng khóa) -> validate FAIL, publish không chạy, bảng thật giữ nguyên.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from common import spark_submit, validate_python

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
}

STAGING_TABLE = "staging.feat_user_90d"

with DAG(
    dag_id="dp3_feature_offline",
    description="DP3: feature feat_user_90d (point-in-time), Write-Audit-Publish qua data contract",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    params={
        "inject_fault": Param(False, type="boolean",
                              description="THÍ NGHIỆM: cố ý làm hỏng dữ liệu để contract chặn lại"),
    },
    tags=["toeic", "dp3", "feature", "wap"],
) as dag:
    write = BashOperator(
        task_id="feature_offline",
        bash_command=spark_submit(
            "feature_offline.py",
            f"--target {STAGING_TABLE} {{{{ '--inject-fault' if params.inject_fault else '' }}}}"),
    )
    audit = BashOperator(
        task_id="validate_features",
        bash_command=validate_python("validate_features.py") + " --schema staging",
        retries=0,  # dữ liệu sai thì chạy lại cũng sai, không retry
    )
    publish = BashOperator(
        task_id="publish_features",
        bash_command=validate_python("publish_features.py"),
    )

    write >> audit >> publish
