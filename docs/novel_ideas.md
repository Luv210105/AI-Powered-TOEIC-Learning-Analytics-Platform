# Novel Ideas

Hai ý tưởng ngoài yêu cầu của rubric, đều xây tiếp trên phần governance (DataHub) và có thí nghiệm làm
bằng chứng. Mục governance ([governance.md](governance.md)) chỉ yêu cầu "có data contract" và "pipeline
nối với bảng"; hai ý tưởng dưới đây trả lời câu hỏi tiếp theo: contract có **chặn** được dữ liệu xấu
không, và lineage có **tự đúng** khi code đổi không.

---

## Idea 1: Contract-as-code + Write-Audit-Publish (shift-left data quality)

**Chi tiết:** [write_audit_publish.md](write_audit_publish.md)

**Vấn đề.** Validate là task cuối DAG, chạy **sau khi** job đã ghi đè bảng thật. Contract FAIL thì dữ
liệu xấu đã nằm trong bảng, model/dashboard đã đọc được. Contract chỉ *báo* lỗi, không *chặn* lỗi.

**Ý tưởng.**
- **Contract là code:** mỗi contract là file YAML trong git ([`governance/contracts/`](../governance/contracts/)),
  review và version như code. Runner tự viết ([`contract_runner.py`](../processing/spark/contract_runner.py))
  biên dịch YAML thành câu SQL / check Spark và gửi kết quả về đúng assertion trên DataHub.
- **Shift-left bằng Write-Audit-Publish (DP3):** ghi vào `staging` → chạy contract trên bản staging →
  chỉ khi PASS mới đổi vào `public` trong 1 transaction (`DROP` + `ALTER TABLE ... SET SCHEMA`).

```
feature_offline (WRITE staging) ──► validate_features (AUDIT, contract) ──PASS──► publish_features (PUBLISH public)
                                                     └──FAIL──► task đỏ, publish không chạy, bảng thật giữ nguyên
```

**Bằng chứng: thí nghiệm dữ liệu xấu** (tham số DAG `inject_fault`: accuracy = 1.5 cho 2% user + 100 dòng trùng):

| | Run lỗi | Run sạch |
|---|---|---|
| Contract DP3 | 5/7 PASS (`pk_unique` = 100, `accuracy_in_range` = 676) | 7/7 PASS |
| Airflow | `validate_features` failed, `publish_features` upstream_failed | 3 task success |
| `public.feat_user_90d` | **không đổi** (34.132 dòng, max accuracy 0,86) | bản mới được publish |
| DataHub | "not meeting its contract", 2 assertion đỏ | "meeting its contract" |

Ảnh Airflow / log / DataHub: `docs/images/wap/`.

**Vì sao mới.** Đây là pattern của các lakehouse lớn (Netflix đặt tên WAP, Iceberg/Nessie có branch
cho việc này), làm ở đây bằng chính Postgres + Airflow, không thêm công cụ. Contract chuyển từ "giám
sát" thành "cổng chặn" (quality gate).

---

## Idea 2: Lineage tự sinh từ Spark bằng OpenLineage

**Chi tiết:** [openlineage.md](openlineage.md)

**Vấn đề.** Lineage trên DataHub khai báo tay trong `pipelines.yml`. Code Spark đổi bảng đọc/ghi mà
quên sửa file này thì lineage sai, không ai phát hiện.

**Ý tưởng.** Gắn listener OpenLineage của DataHub (`acryl-spark-lineage`) vào **mọi** `spark-submit`
do Airflow gọi (sửa 1 chỗ trong [`common.py`](../pipelines/airflow/dags/common.py)). Listener đọc
execution plan của Spark lúc chạy và gửi lên DataHub: bảng đọc/ghi thật, lineage **mức cột**, lịch sử
từng lần chạy. Mỗi task Spark thành 1 job `<dag_id>.<task_id>`, task Airflow trỏ tới job của nó.

**Bằng chứng.**

| Thí nghiệm | Kết quả |
|---|---|
| Xoá IO khai báo tay của 5 task Spark, chạy 3 DAG | Lineage cả 5 job tự hiện, khớp bảng khai báo cũ (kể cả `gold_fact` đọc lại `dim_*`); 152 cạnh mức cột; tab Runs có lịch sử chạy |
| Thêm `left_semi` join với `silver/stg_users` vào `feature_offline.py`, không sửa YAML | `stg_users` tự xuất hiện làm input của job sau 1 lần chạy |
| Lineage mức cột | `f_listening_acc_90d` ← `part`, `is_correct`, `attempt_date`, … (ảnh trong doc) |

Phải xử lý để chạy được: chọn bản listener 0.2.18 (Spark image dùng Java 11, bản mới cần Java 21);
chuẩn hoá tên dataset cho trùng URN có sẵn (bỏ scheme `s3a://`, bỏ thư mục partition, ghi bảng JDBC
kèm schema `public.`). Chạy lại DP2 còn làm lộ một lỗi có sẵn (khoá ngoại Gold chặn JDBC ghi đè),
đã sửa bằng 2 task gỡ / gắn lại FK.

**Vì sao mới.** OpenLineage là chuẩn mở cho lineage (Marquez, DataHub, OpenMetadata đều nhận), đưa
lineage từ "tài liệu viết tay" thành "metadata sinh ra từ chính lần chạy", và có cả lineage mức cột
mà khai báo tay gần như không làm được.

---

## Phụ lục: hai ý tưởng của bản trước

Bản đầu của file này nêu 2 ý tưởng khác. Chúng vẫn có trong repo nhưng không còn là novel idea chính:
`uv` + multistage đã được tính ở tiêu chí "Optimize Dockerfile", còn việc dựng DataHub là sửa lỗi môi
trường hơn là kỹ thuật mới.

### `uv` + multistage Docker build
- `uv sync --frozen --no-dev` cài đúng theo `uv.lock` (reproducible); multistage
  ([`docker/Dockerfile.app`](../docker/Dockerfile.app)) chỉ copy `.venv` + code sang base `python:3.14-slim`;
  `.dockerignore` loại `data/`, `.venv`, `.git`, `.env`.
- Kết quả: `toeic-app:naive` **2.18 GB** → `toeic-app:optimized` **651 MB** (giảm ~70%).

```bash
docker build -f docker/Dockerfile.app.naive -t toeic-app:naive .
docker build -f docker/Dockerfile.app       -t toeic-app:optimized .
docker images toeic-app
```

### Dựng DataHub không qua quickstart CLI
`datahub docker quickstart` không chạy với Docker Compose v5.x. Chạy thẳng compose chính thức v1.4.0.3
kèm các sửa: kafka-setup tag `:head`, Confluent 7.9.2, Elasticsearch 7.10.1, đổi port GMS 8085 /
broker 9095 / schema-registry 8086. Đóng gói trong
[`governance/datahub/start_datahub.sh`](../governance/datahub/start_datahub.sh); chi tiết ở mục 1 của
[governance.md](governance.md).
