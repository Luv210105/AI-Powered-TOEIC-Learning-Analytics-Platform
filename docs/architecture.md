# System Architecture — Deployment Diagram

Sơ đồ triển khai chi tiết của AI-Powered TOEIC Learning Analytics Platform. Mỗi node là một
**deployable unit** (service chạy được bằng Docker); mũi tên đi theo **luồng dữ liệu**, có đánh số +
mô tả.

---

## 1. Deployment diagram (data flow)

![Data flow diagram](images/architecture.png)

> Bản vector: [architecture.svg](images/architecture.svg) · bản chỉnh sửa được (kéo thả vào
> excalidraw.com): [architecture.excalidraw](images/architecture.excalidraw).
> Khung Docker gồm **main stack** (`docker-compose.yml`) và **DataHub stack** (compose riêng,
> `docker compose -p datahub`, dựng bằng `governance/datahub/start_datahub.sh`).

<details>
<summary>Bản text (Mermaid)</summary>

```mermaid
flowchart LR
    GEN["Data Generator<br/>(Python, uv run)"]
    KAFKA{{"Kafka<br/>toeic.events"}}
    subgraph DOCKER["Docker"]
        subgraph MAIN["main stack (docker-compose.yml)"]
            FLINK["Flink cluster<br/>jobmanager + taskmanager"]
            subgraph MINIO["MinIO"]
                LANDING[("landing<br/>raw Parquet")]
                BRONZE[("bronze<br/>raw_* (Delta) + stream_events (JSON)")]
                SILVER[("silver<br/>stg_* (Delta)")]
            end
            subgraph PG["PostgreSQL"]
                SRC[("src_users, src_questions")]
                GOLD[("Gold: dim / fact / obt")]
                FEAT[("feat_user_90d")]
            end
            SPARK["Spark cluster<br/>master + worker"]
            AIRFLOW["Airflow<br/>DP1 / DP2 / DP3"]
        end
        DATAHUB["DataHub<br/>(stack riêng)"]
    end

    GEN -- "1: offline Parquet" --> LANDING
    GEN -- "2: seed source tables" --> SRC
    GEN -- "3: events JSON" --> KAFKA
    KAFKA -- "4: consume" --> FLINK
    FLINK -- "5: raw stream (JSON)" --> BRONZE
    LANDING -- "6: DP1 ingest (Spark)" --> BRONZE
    BRONZE -- "7: DP2 silver_transform (Spark)" --> SILVER
    SILVER -- "8: DP2 gold_dim / gold_fact (Spark, JDBC)" --> GOLD
    SILVER -- "9: DP3 feature_offline (Spark, JDBC)" --> FEAT
    AIRFLOW -- "10: spark-submit (docker exec)" --> SPARK
    AIRFLOW -- "11: validate (data contract)" --> PG
    PG -- "12: schema metadata (postgres recipe)" --> DATAHUB
    AIRFLOW -- "13: kết quả contract + pipeline lineage" --> DATAHUB
```

</details>

### Mô tả luồng dữ liệu

| # | Luồng | Ý nghĩa |
|---|-------|---------|
| 1 | Generator → MinIO | Parquet offline (7 bảng) vào bucket `landing` (`upload_to_landing.py`) |
| 2 | Generator → Postgres | seed `src_users`, `src_questions` (mô phỏng DB department khác). Hiện **chưa có job nào đọc** 2 bảng này — DP1 chỉ ingest từ `landing` |
| 3 | Generator → Kafka | event streaming JSON (burst/late/duplicate) vào `toeic.events` |
| 4 | Kafka → Flink | Flink consume `toeic.events` |
| 5 | Flink → MinIO | `flink_to_bronze.py` ghi RAW (giữ nguyên lỗi, kể cả duplicate) → `s3a://bronze/stream_events/` (JSON, partition theo ngày). Windowing/watermark nằm ở `flink_stream.py` (sink `print`, demo) |
| 6 | landing → Bronze | DP1 `ingest_bronze.py`: 7 bảng → `raw_*` (Delta) |
| 7 | Bronze → Silver | DP2 `silver_transform.py`: `raw_*` → `stg_*` (Delta) |
| 8 | Silver → Gold (Postgres) | DP2 `gold_dim.py` → `gold_fact.py`: dim/fact/obt ghi qua JDBC (`gold_fact` đọc lại `dim_*` từ Postgres để lấy surrogate key) |
| 9 | Silver → Feature (Postgres) | DP3 `feature_offline.py`: `feat_user_90d` (point-in-time) từ `stg_*`, ghi vào `staging` → audit contract → `publish_features.py` đưa sang `public` (Write-Audit-Publish, xem [write_audit_publish.md](write_audit_publish.md)) |
| 10 | Airflow → Spark | `spark-submit` qua `docker exec` vào spark-master (DP1/DP2/DP3) |
| 11 | Airflow → Postgres | `validate_gold.py`, `validate_features.py` chạy data contract ngay trong Airflow (`validate_bronze.py` chạy bằng Spark SQL) |
| 12 | Postgres → DataHub | ingest schema metadata bằng `postgres_gold_recipe.yml` |
| 13 | pipeline → DataHub | pipeline DP1/DP2/DP3 (`pipelines.yml`, `emit_pipelines.py`); data contract (`governance/contracts/`); bước validate gửi kết quả contract mỗi lần chạy; mỗi job Spark do Airflow gọi gửi lineage bảng + cột qua listener OpenLineage ([openlineage.md](openlineage.md)). Trên sơ đồ gộp chung vào mũi tên Airflow → DataHub, dù lineage Spark đi thẳng từ driver Spark (container spark-master) |

---

## 2. Zone dữ liệu (medallion)

```
Source (MinIO landing + Postgres) → Bronze (raw_) → Silver (stg_) → Gold (dim_/fact_/obt_/feat_)
```
- **Bronze/Silver** = Delta Lake trên MinIO. **Gold** = PostgreSQL (BI + ML).
- Chi tiết schema: [schema_design.md](schema_design.md).

## 3. Ba data pipeline (Airflow)

| Pipeline | Luồng | Stage |
|----------|-------|-------|
| **DP1** | landing → Bronze | ingest → validate |
| **DP2** | Bronze → Silver → Gold | ingest (silver→gold_dim→gold_fact) → validate |
| **DP3** | feature offline `feat_user_90d` (point-in-time) | write (staging) → audit → publish |

Chi tiết: [orchestration.md](orchestration.md).

## 4. Developer flow (khác data flow)

```
dev viết code -> git commit -> docker compose build/up -> chạy job (Spark/Flink) + Airflow DAG
```
- Dev đẩy code, dùng `docker compose up` dựng toàn bộ stack local.
- **DataHub chạy stack Docker RIÊNG** (không trong `docker-compose.yml`) — đúng chuẩn production
  (governance là platform cross-cutting). Xem [governance.md](governance.md).

## 5. Deployable units (tổng hợp)

| Unit | Vai trò | Cổng chính |
|------|---------|-----------|
| MinIO | object storage (landing + Bronze/Silver Delta) | 9000/9001 |
| PostgreSQL | source DB + Gold warehouse | 5433 |
| Kafka (KRaft) | broker streaming `toeic.events` | 9092 |
| Spark (master+worker) | batch processing | 8080/8081 |
| Flink (jobmanager+taskmanager) | stream processing | 8082 |
| Airflow | orchestration DP1/DP2/DP3 | 8083 |
| DataHub (stack riêng) | governance: lineage + contract | 9002 |
