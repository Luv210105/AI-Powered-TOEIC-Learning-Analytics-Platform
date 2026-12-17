# Data Governance — DataHub (Phase 10)

Governance cho lakehouse TOEIC bằng **DataHub**: metadata catalog + **lineage** (dữ liệu chảy từ
đâu đến đâu) + **data contract** (assertion chất lượng).

- DataHub UI: `http://localhost:9002` (login `datahub`/`datahub`), GMS: `http://localhost:8085`
- Recipe/script: [`governance/datahub/`](../governance/datahub/)
- DataHub chạy **stack docker RIÊNG**, song song main stack — đúng chuẩn production (governance là
  platform cross-cutting, tách khỏi cụm pipeline).

---

## 1. Triển khai DataHub (bypass quickstart)

**Vấn đề:** `datahub docker quickstart` KHÔNG chạy được ở môi trường này — Docker Compose là **v5.x**
(quá mới) so với thứ quickstart CLI hỗ trợ (v2.x): CLI mới tự sinh compose có bug broker DNS, CLI cũ
không nhận ra compose v5.x. Không liên quan RAM/pipeline.

**Cách chạy được:** bypass CLI — chạy **compose CHÍNH THỨC v1.4.0.3 trực tiếp** bằng `docker compose`
v2, với các fix: kafka-setup dùng tag `:head` (bản version không publish), Confluent 7.9.2 (còn
zookeeper), Elasticsearch 7.10.1 (không OpenSearch), remap port GMS 8085 / broker 9095 / schema 8086
(tránh spark-master 8080 / kafka 9092 / spark-worker 8081). Script: [`governance/datahub/start_datahub.sh`](../governance/datahub/start_datahub.sh).

> Bài học: DataHub quickstart rất kén môi trường; deploy production chuẩn dùng Kubernetes + Helm.

## 2. Tổng quan: governance gắn vào pipeline

```
governance/contracts/dp*.yml ──(datahub datacontract upsert)──► DataHub: Data Contract (ACTIVE)
        │                                                                 ▲
        └── bước validate của DP1/DP2/DP3 đọc CHÍNH file này, chạy check ──┘ kết quả PASS/FAIL + giá trị thật
governance/datahub/pipelines.yml ──(emit_pipelines.py)──► DataHub: Pipeline (DataFlow) + Task (DataJob)
                                                          + lineage của task Python, link task ↔ job Spark
Spark job (listener OpenLineage) ──(mỗi lần chạy)──► DataHub: lineage bảng + cột của job Spark
postgres_gold_recipe.yml ──(datahub ingest)──► schema bảng Gold/feature
```

| Thành phần | File | Ai chạy |
|---|---|---|
| Data contract (9 bảng) | [`governance/contracts/`](../governance/contracts/) | khai báo 1 lần, đẩy bằng `publish_governance.sh` |
| Chạy contract + gửi kết quả | [`processing/spark/contract_runner.py`](../processing/spark/contract_runner.py) | bước validate trong Airflow, **mỗi lần DAG chạy** |
| Pipeline ↔ bảng | [`governance/datahub/pipelines.yml`](../governance/datahub/pipelines.yml) + [`emit_pipelines.py`](../governance/datahub/emit_pipelines.py) | `publish_governance.sh` |
| Lineage job Spark (bảng + cột) | listener `DatahubSparkListener` gắn trong [`common.py`](../pipelines/airflow/dags/common.py) ([openlineage.md](openlineage.md)) | mỗi task Spark, **mỗi lần DAG chạy** |
| Schema bảng Postgres | [`postgres_gold_recipe.yml`](../governance/datahub/postgres_gold_recipe.yml) | `publish_governance.sh` |
| Schema bảng Bronze (MinIO) | `publish_schema()` trong `contract_runner.py` | `validate_bronze`, mỗi lần chạy |

```bash
bash governance/datahub/publish_governance.sh     # schema + pipeline + contract -> DataHub (host)
# kết quả contract: tự gửi khi DAG chạy, hoặc chạy 1 task:
docker exec toeic-airflow airflow tasks test dp2_silver_gold validate_gold 2026-12-16
```

## 3. Pipeline ↔ bảng (lineage)

Mỗi DAG Airflow là 1 **DataFlow** (platform `airflow`), mỗi task là 1 **DataJob**. Lineage
**bảng → task → bảng** đến từ 2 nguồn (chi tiết: [openlineage.md](openlineage.md)):
- **Task Spark ghi bảng: tự sinh.** Listener OpenLineage của DataHub gắn vào mọi `spark-submit` báo
  bảng (và cột) mà job thật sự đọc/ghi, mỗi lần chạy. Job Spark hiện trên DataHub với tên
  `<dag_id>.<task_id>`, task Airflow tương ứng trỏ tới nó (property `spark_job`).
- **Task Python và `validate_bronze`: khai báo** trong `pipelines.yml`, vì listener không thấy chúng.

| Pipeline | Task | Đọc | Ghi |
|---|---|---|---|
| `dp1_ingest_bronze` | `ingest_bronze` *(tự sinh)* | `landing/*` (7 bảng) | `bronze/raw_*` (7) |
| | `validate_bronze` | `bronze/raw_attempt_answers`, `raw_users`, `raw_questions` | — |
| `dp2_silver_gold` | `ingest.silver_transform` *(tự sinh)* | `bronze/raw_*` | `silver/stg_*` |
| | `ingest.drop_gold_fk` | — (gỡ FK fact → dim trước khi ghi đè dim) | — |
| | `ingest.gold_dim` *(tự sinh)* | `stg_users/questions/mock_tests/attempt_answers` | `dim_user/question/test/date` |
| | `ingest.gold_fact` *(tự sinh)* | `stg_attempt_answers`, `stg_test_attempts`, `dim_user/question/test` | `fact_question_attempt`, `fact_mock_test_result`, `obt_…` |
| | `ingest.add_gold_constraints` | — (gắn lại PK + FK) | — |
| | `validate_gold` | 5 bảng Gold | — |
| `dp3_feature_offline` | `feature_offline` *(tự sinh)* | `stg_attempt_answers`, `stg_test_attempts`, `stg_users` | `staging.feat_user_90d` |
| | `validate_features` | `staging.feat_user_90d`, `dim_user` | — |
| | `publish_features` | `staging.feat_user_90d` | `public.feat_user_90d` |

Bản đầu khai báo lineage trực tiếp bảng → bảng trong `lineage.yml` (không có pipeline ở giữa, thiếu
nhiều bảng). Bản sau khai báo tay mọi task trong `pipelines.yml`. Bản hiện tại: task Spark tự sinh,
chỉ task Python còn khai báo.

## 4. Data contract + validation

Mỗi bảng chính có 1 **data contract** theo định dạng của DataHub
([`governance/contracts/`](../governance/contracts/)), gồm 2 phần:
- **schema**: các cột bắt buộc (vd Bronze phải có `ingest_ts/source/batch_id`).
- **data_quality**: các check, mỗi check là 1 câu SQL trả về 1 con số so với ngưỡng, hoặc `unique`.

```yaml
# governance/contracts/dp2_dim_user.yml (trích)
entity: urn:li:dataset:(urn:li:dataPlatform:postgres,toeic.public.dim_user,PROD)
data_quality:
  - type: unique
    id: user_sk_unique
    column: user_sk
  - type: custom_sql
    id: scd2_one_current_per_user
    sql: >-
      SELECT COUNT(*) FROM (SELECT user_id FROM dim_user WHERE is_current
      GROUP BY user_id HAVING COUNT(*) > 1) t
    operator: {type: less_than, value: 1}
```

| Pipeline | Contract | Số check | Engine | Bước validate |
|---|---|---|---|---|
| DP1 | `raw_attempt_answers`, `raw_users`, `raw_questions` | 12 | Spark SQL trên Delta | `validate_bronze.py` |
| DP2 | `dim_user`, `dim_question`, `fact_question_attempt`, `fact_mock_test_result`, `obt_…` | 16 | PostgreSQL | `validate_gold.py` |
| DP3 | `feat_user_90d` | 7 | PostgreSQL | `validate_features.py` |

**Contract là nguồn duy nhất.** Trước đây check viết tay trong từng script validate, còn assertion
trên DataHub được gửi riêng bằng `emit_assertion.py` với kết quả **viết cứng là PASS**. Giờ:
1. `publish_governance.sh` đẩy contract lên DataHub (`datahub datacontract upsert`) rồi đặt trạng thái
   **ACTIVE** (upsert mặc định để PENDING).
2. Mỗi lần DAG chạy, bước validate đọc **chính các file contract**, chạy từng check, in PASS/FAIL, và
   gửi kết quả **thật** (SUCCESS/FAILURE + giá trị đo được + câu SQL) lên DataHub làm kết quả của
   assertion trong contract. Có check FAIL → task thoát exit code 1 → Airflow đánh dấu lỗi.
3. URN của assertion được tính giống hệt SDK DataHub (đã kiểm khớp 100% cho 9 contract), nên kết quả
   gắn đúng vào contract.

Chi tiết kỹ thuật:
- Container Spark (Python 3.8) không có PyYAML: Airflow đọc contract DP1, đóng gói base64, truyền qua
  `--checks` (xem `contract_args()` trong `pipelines/airflow/dags/common.py`).
- `contract_runner.py` chỉ dùng thư viện chuẩn, gửi kết quả bằng REST (`/aspects?action=ingestProposal`),
  không cần cài SDK DataHub vào Airflow/Spark. DataHub không chạy thì chỉ cảnh báo, validate vẫn chạy.
- DataHub ở stack riêng: Airflow và Spark gọi GMS qua `host.docker.internal:8085`
  (`extra_hosts: host-gateway` trong `docker-compose.yml`).
- DataHub không crawl được Delta trên MinIO ở đây, nên `validate_bronze` gửi luôn **schema thực tế**
  của bảng Bronze (aspect `schemaMetadata`) mỗi lần chạy.

Kết quả chạy thật trong Airflow (`airflow tasks test`, 16/12/2026):
```
DP1 validate_bronze   : 12/12 PASS  (raw_attempt_answers 2.038.317 dòng, raw_users 5.000, raw_questions 8.000)
DP2 validate_gold     : 16/16 PASS  (fact_question_attempt 1.992.267 dòng, 0 FK mồ côi, SCD2 OK)
DP3 validate_features :  7/7  PASS  (feat_user_90d 34.132 dòng)
>>> Đã gửi 35/35 kết quả lên DataHub
```
Kiểm cả nhánh FAIL: sửa tạm contract (yêu cầu 4.999 dòng, thêm cột không tồn tại) → 2/2 FAIL, `run_contracts`
trả về 2 (script validate gặp số FAIL > 0 thì thoát exit code 1).

## 5. Bằng chứng trên DataHub UI

### DP1 — landing → Bronze
![DP1 pipeline](images/phase10/dp1-pipeline.png)
*Pipeline `dp1_ingest_bronze`: 2 task, `ingest_bronze` → `validate_bronze` (7 bảng vào, 7 bảng ra).*

![DP1 lineage](images/phase10/dp1-lineage.png)
*Lineage job Spark `dp1_ingest_bronze.ingest_bronze` (tự sinh): `landing/*` → job → `bronze/raw_*` (dấu ✓ xanh: bảng đang đạt contract).*

![DP1 contract](images/phase10/dp1-contract.png)
*Data contract `bronze/raw_attempt_answers`: schema + 4 check chất lượng, tất cả PASS.*

### DP2 — Bronze → Silver → Gold
![DP2 pipeline](images/phase10/dp2-pipeline.png)
*Pipeline `dp2_silver_gold`: silver_transform → drop_gold_fk → gold_dim → gold_fact → add_gold_constraints → validate_gold.*

![DP2 lineage](images/phase10/dp2-lineage.png)
*`fact_question_attempt` do job Spark `gold_fact` ghi (tự sinh); job đọc `dim_*` (Postgres) + `stg_*` (MinIO); task `validate_gold` đọc bảng ra.*

![DP2 contract](images/phase10/dp2-contract.png)
*Data contract `dim_user`: schema SCD2 + not null + unique `user_sk` + mỗi user 1 bản ghi current.*

### DP3 — Silver → feature offline
![DP3 pipeline](images/phase10/dp3-pipeline.png)
*Pipeline `dp3_feature_offline`: 3 task Write-Audit-Publish: feature_offline → validate_features → publish_features ([write_audit_publish.md](write_audit_publish.md)).*

![DP3 lineage](images/phase10/dp3-lineage.png)
*Lineage task `publish_features`: đọc `staging.feat_user_90d` sau khi `validate_features` PASS, ghi `public.feat_user_90d` (dấu ✓: bảng đạt contract).*

![DP3 contract](images/phase10/dp3-contract.png)
*Data contract `feat_user_90d`: key point-in-time duy nhất, không NULL, feature trong khoảng hợp lệ.*

Catalog 8 bảng Gold/feature trên PostgreSQL (schema từ `postgres_gold_recipe.yml`):
![DataHub datasets](images/phase10/datahub-datasets.png)

---

## Tóm tắt
- **Pipeline ↔ bảng:** 3 pipeline, 11 task, lineage bảng → task → bảng cho cả 3 DP; task Spark tự
  sinh lineage (bảng + cột + lịch sử chạy) qua OpenLineage.
- **Data contract:** 9 contract (schema + 35 check), trạng thái ACTIVE.
- **Validation:** chạy trong chính pipeline từ file contract, kết quả thật gửi lên DataHub mỗi lần chạy.
- **Giới hạn:** lịch sử chạy mới có cho job Spark (task Airflow chưa có); chưa có contract cho bảng
  Silver và `stg_*` (DP2 chỉ validate Gold); lineage task Python vẫn khai báo tay trong `pipelines.yml`.
