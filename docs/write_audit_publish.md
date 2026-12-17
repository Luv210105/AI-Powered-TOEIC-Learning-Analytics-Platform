# Write-Audit-Publish cho DP3: data contract chặn dữ liệu xấu trước khi tới bảng thật

Novel idea 1. Mục governance ([governance.md](governance.md)) đưa data contract lên DataHub và chạy
nó ở bước validate. Nhưng validate là task **cuối** của DAG, chạy **sau khi** job đã ghi vào bảng thật:
contract FAIL thì dữ liệu xấu đã nằm sẵn trong `public.feat_user_90d`, người dùng (model, dashboard)
đã đọc được. Contract khi đó chỉ *báo* lỗi, không *chặn* lỗi.

Write-Audit-Publish (WAP) đổi thứ tự: **ghi vào chỗ tạm → kiểm contract → chỉ khi PASS mới công bố**.

## 1. Thiết kế

```mermaid
flowchart LR
    SILVER[("silver/stg_*<br/>(Delta)")] --> W
    subgraph DAG["DAG dp3_feature_offline"]
        W["feature_offline<br/><b>WRITE</b> (Spark)"] --> A["validate_features<br/><b>AUDIT</b> (data contract)"]
        A -- PASS --> P["publish_features<br/><b>PUBLISH</b>"]
    end
    W --> STG[("staging.feat_user_90d")]
    STG -. đọc .-> A
    A -- "kết quả 7 check" --> DH["DataHub<br/>Data Contract"]
    P -- "1 transaction:<br/>DROP public + SET SCHEMA" --> PUB[("public.feat_user_90d<br/>bảng thật")]
    A -- FAIL --> X["task đỏ<br/>publish = upstream_failed<br/>bảng thật giữ nguyên"]
```

| Bước | Task | Code | Làm gì |
|---|---|---|---|
| WRITE | `feature_offline` | [`feature_offline.py`](../processing/spark/feature_offline.py) `--target staging.feat_user_90d` | Spark tính feature, ghi JDBC vào schema `staging` (tự tạo schema nếu chưa có) |
| AUDIT | `validate_features` | [`validate_features.py`](../processing/validate_features.py) `--schema staging` | chạy [contract DP3](../governance/contracts/dp3_feat_user_90d.yml) trên bản staging, gửi kết quả lên DataHub; FAIL → exit 1 |
| PUBLISH | `publish_features` | [`publish_features.py`](../processing/publish_features.py) | trong 1 transaction: `DROP TABLE public.feat_user_90d` rồi `ALTER TABLE staging.feat_user_90d SET SCHEMA public` |

Các điểm kỹ thuật:
- **Contract không phải sửa.** SQL trong contract viết `FROM feat_user_90d` (không ghi schema). Khi
  audit staging, `run_postgres_contracts(..., schema="staging")` đặt
  `SET search_path TO staging, public`: `feat_user_90d` trỏ vào bản staging, còn `dim_user` (chỉ có
  ở public) vẫn đọc bảng thật, nên check khoá ngoại vẫn đúng.
- **Kết quả gửi vào contract của bảng thật** (`public.feat_user_90d`), vì đó là dữ liệu sắp được
  công bố vào bảng đó. Trên DataHub, contract chuyển sang "not meeting its contract" ngay khi một bản
  staging vi phạm, dù bảng thật chưa bị đụng tới.
- **Publish là atomic, không copy dữ liệu.** `SET SCHEMA` chỉ đổi metadata. DDL của PostgreSQL chạy
  trong transaction: lỗi giữa chừng thì rollback, bảng thật cũ còn nguyên. Người đọc không bao giờ
  thấy bảng rỗng hay bản chưa kiểm.
- **`validate_features` không retry** (`retries=0`): dữ liệu sai thì chạy lại vẫn sai.
- **Lineage DataHub** cập nhật theo ([`pipelines.yml`](../governance/datahub/pipelines.yml)):
  `feature_offline → staging.feat_user_90d → validate_features / publish_features → public.feat_user_90d`.

## 2. Thí nghiệm dữ liệu xấu

DAG có tham số `inject_fault` (mặc định `false`). Bật lên, `feature_offline` cố ý làm hỏng dữ liệu:
- `f_accuracy_90d = 1.5` cho mọi dòng có `user_id % 50 = 0` (vi phạm `accuracy_in_range`);
- nhân đôi 100 dòng (vi phạm `pk_unique` trên khoá `(user_id, event_timestamp)`).

```bash
# 1) dữ liệu xấu
docker exec toeic-airflow airflow dags test dp3_feature_offline <now> -c '{"inject_fault": true}' --use-executor
# 2) chạy lại sạch
docker exec toeic-airflow airflow dags test dp3_feature_offline <now> --use-executor
```
(`--use-executor`: task chạy qua executor như scheduler, có log đầy đủ trên UI. Có thể trigger từ UI
bằng nút "Trigger DAG w/ config".)

### Trạng thái bảng qua từng bước (đo bằng SQL)

| Thời điểm | Bảng | Số dòng | max `f_accuracy_90d` | khoá trùng | `created_ts` |
|---|---|---|---|---|---|
| Trước thí nghiệm | public | 34.132 | 0,86 | 0 | 16/12 08:37 |
| Sau run lỗi | **staging** | 34.232 | **1,5** | **100** | — |
| Sau run lỗi | public | 34.132 | 0,86 | 0 | 16/12 08:37 (**không đổi**) |
| Sau run sạch | public | 34.132 | 0,86 | 0 | **17/12 07:24** (bản mới đã publish) |

### Run lỗi: contract chặn lại

```
>>> INJECT FAULT: f_accuracy_90d = 1.5 cho user_id % 50 = 0, nhân đôi 100 dòng.
>>> FEATURE OFFLINE OK: staging.feat_user_90d -> PostgreSQL (34,232 dòng, ...)
>>> AUDIT trên schema 'staging' (search_path = staging, public)
  [PASS] schema / not_empty / keys_not_null / counts_positive / user_id_fk_dim_user
  [FAIL] pk_unique: (user_id, event_timestamp) duy nhất  (giá trị = 100 (yêu cầu < 1))
  [FAIL] accuracy_in_range: f_accuracy_90d nằm trong [0, 1]  (giá trị = 676 (yêu cầu < 1))
>>> TỔNG: 5/7 PASS, 2 FAIL
>>> Đã gửi 7/7 kết quả lên DataHub
>>> VALIDATE FEATURES FAIL: staging.feat_user_90d vi phạm contract -> không publish.
```
Trạng thái task: `feature_offline` success, `validate_features` **failed**, `publish_features`
**upstream_failed**.

![Airflow run lỗi](images/wap/airflow-fail.png)
*Run có `inject_fault`: WRITE xanh, AUDIT đỏ, PUBLISH cam (upstream_failed), không chạy.*

![Log audit](images/wap/airflow-fail-log.png)
*Log `validate_features`: 2 check FAIL kèm giá trị đo được (100 khoá trùng, 676 dòng accuracy > 1).*

![DataHub contract FAIL](images/wap/datahub-contract-fail.png)
*DataHub: `feat_user_90d` "not meeting its contract", 2 assertion đỏ đúng 2 check bị vi phạm.*

### Run sạch: publish

```
>>> FEATURE OFFLINE OK: staging.feat_user_90d -> PostgreSQL (34,132 dòng, ...)
>>> TỔNG: 7/7 PASS, 0 FAIL
>>> VALIDATE FEATURES OK: staging.feat_user_90d đạt data contract DP3.
>>> PUBLISH OK: staging.feat_user_90d -> public.feat_user_90d (34,132 dòng).
```

![Airflow run sạch](images/wap/airflow-pass.png)
*Run sạch: cả 3 task xanh. Cột bên trái: run lỗi (đỏ) rồi run sạch (xanh).*

![DataHub contract PASS](images/wap/datahub-contract-pass.png)
*DataHub: contract trở lại "meeting its contract" sau run sạch.*

![DataHub lineage publish](images/phase10/dp3-lineage.png)
*Lineage task `publish_features`: đọc `staging.feat_user_90d` (sau `validate_features`), ghi
`public.feat_user_90d`.*

## 3. So với trước

| | Trước (validate sau khi ghi) | WAP |
|---|---|---|
| Dữ liệu xấu vào bảng thật? | Có, trước khi validate chạy | **Không**, chỉ nằm ở staging |
| Contract FAIL thì | task đỏ, nhưng bảng thật đã hỏng | task đỏ, publish không chạy, bảng thật giữ bản tốt lần trước |
| Người đọc thấy bảng rỗng / dở dang? | Có thể (JDBC overwrite = drop + insert) | Không (đổi bảng trong 1 transaction) |
| Khôi phục | chạy lại job sau khi sửa | không cần: bảng thật chưa bao giờ hỏng |

## 4. Giới hạn
- Mới áp dụng cho DP3 (1 bảng). DP2 ghi 7 bảng Gold, phải publish cả nhóm cùng lúc (nhiều
  `SET SCHEMA` trong 1 transaction), chưa làm.
- Run lỗi để lại `staging.feat_user_90d` hỏng để điều tra; run sau ghi đè.
- `DROP` + `SET SCHEMA` làm mất quyền (GRANT) và index riêng trên bảng thật nếu có; hiện bảng không
  có, khi thêm phải tạo lại trong bước publish.
- Ảnh DAG trong [orchestration.md](orchestration.md) chụp trước khi có task `publish_features`.
