"""
emit_pipelines.py — đẩy pipeline (DataFlow/DataJob) và lineage pipeline <-> bảng lên DataHub.

Đọc pipelines.yml rồi emit:
  - DataFlow  (platform airflow, cluster prod) cho mỗi DAG: dp1_ingest_bronze, dp2_silver_gold, dp3_feature_offline
  - DataJob   cho mỗi task, kèm DataJobInputOutput:
      * task Python (validate/publish): dataset đọc vào / ghi ra khai báo trong yml + task phía trước
      * task Spark (`engine: spark`): KHÔNG có dataset (lineage bảng do Spark listener tự sinh vào job
        Spark `<dag_id>.<task_id>`); chỉ nối task Airflow với job Spark đó (inputDatajobs + property)
  - Dataset s3 (landing/bronze/silver trên MinIO): properties (đường dẫn s3a://...) để không chỉ là stub

Chạy bằng python của tool datahub (có sẵn SDK):
  ~/.local/share/uv/tools/acryl-datahub/bin/python governance/datahub/emit_pipelines.py
"""

import os
from pathlib import Path

import datahub.metadata.schema_classes as models
import yaml
from datahub.emitter.mce_builder import make_data_flow_urn, make_data_job_urn, make_dataset_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import DatahubRestEmitter

ROOT = Path(__file__).resolve().parents[2]
GMS = os.getenv("DATAHUB_GMS", "http://localhost:8085")
CLUSTER = "prod"


def expand(refs: list, tables: list) -> list:
    """Nhân mẫu {t} ra 7 bảng nguồn, giữ nguyên ref không có mẫu."""
    out = []
    for ref in refs:
        out.extend([ref.format(t=t) for t in tables] if "{t}" in ref else [ref])
    return out


def spark_job_urn(dag_id: str, task_id: str) -> str:
    """URN job Spark mà listener tạo cho task (giống spark_job_urn trong pipelines/airflow/dags/common.py)."""
    name = f"{dag_id}.{task_id}"
    return f"urn:li:dataJob:(urn:li:dataFlow:(spark,{name},default),{name})"


def dataset_urn(ref: str) -> str:
    """'s3:bronze/raw_users' -> URN dataset của DataHub."""
    platform, name = ref.split(":", 1)
    return make_dataset_urn(platform, name, "PROD")


def main() -> None:
    """Emit DataFlow/DataJob + lineage theo pipelines.yml."""
    spec = yaml.safe_load((Path(__file__).parent / "pipelines.yml").read_text(encoding="utf-8"))
    tables = spec["tables"]
    emitter = DatahubRestEmitter(GMS)
    mcps = []
    datasets = set()

    for p in spec["pipelines"]:
        flow_urn = make_data_flow_urn("airflow", p["dag_id"], CLUSTER)
        mcps.append(MetadataChangeProposalWrapper(entityUrn=flow_urn, aspect=models.DataFlowInfoClass(
            name=p["dag_id"], description=p["description"],
            customProperties={"dag_file": p["dag_file"], "orchestrator": "Airflow 2.10"},
        )))
        for t in p["tasks"]:
            job_urn = make_data_job_urn("airflow", p["dag_id"], t["task_id"], CLUSTER)
            inputs = [dataset_urn(r) for r in expand(t.get("inputs", []), tables)]
            outputs = [dataset_urn(r) for r in expand(t.get("outputs", []), tables)]
            datasets.update(inputs + outputs)
            props = {"script": t["script"]}
            if t.get("contracts"):
                props["data_contracts"] = t["contracts"]
            upstream_jobs = [make_data_job_urn("airflow", p["dag_id"], u, CLUSTER)
                             for u in t.get("upstream_tasks", [])]
            if t.get("engine") == "spark":
                spark_job = spark_job_urn(p["dag_id"], t["task_id"])
                props["lineage"] = "tự sinh: DataHub Spark listener (OpenLineage)"
                props["spark_job"] = spark_job
                upstream_jobs.append(spark_job)
            mcps.append(MetadataChangeProposalWrapper(entityUrn=job_urn, aspect=models.DataJobInfoClass(
                name=t["task_id"], type=models.AzkabanJobTypeClass.COMMAND,
                description=t["description"],
                flowUrn=flow_urn, customProperties=props,
            )))
            mcps.append(MetadataChangeProposalWrapper(entityUrn=job_urn, aspect=models.DataJobInputOutputClass(
                inputDatasets=inputs, outputDatasets=outputs, inputDatajobs=upstream_jobs,
            )))
        print(f"  {p['dag_id']}: {len(p['tasks'])} task")

    s3_datasets = [dataset_urn(r) for r in expand(spec.get("s3_datasets", []), tables)]
    datasets.update(s3_datasets)
    for urn in sorted(s3_datasets):
        name = urn.split(",")[1]
        layer = name.split("/")[0]
        mcps.append(MetadataChangeProposalWrapper(entityUrn=urn, aspect=models.DatasetPropertiesClass(
            name=name, description=f"Bảng {layer} trên MinIO ({'Parquet' if layer == 'landing' else 'Delta'})",
            customProperties={"path": f"s3a://{name}/", "layer": layer},
        )))

    for mcp in mcps:
        emitter.emit(mcp)
    print(f">>> Đã emit {len(mcps)} aspect: {len(spec['pipelines'])} pipeline, {len(datasets)} dataset -> {GMS}")


if __name__ == "__main__":
    main()
