# Kế hoạch final coursework: ML (MLOps) + LLM (LLMOps)

Thời gian: **3 tuần, thứ Năm 17/12/2026 → thứ Năm 07/01/2027**.
Báo cáo tiến độ: **Chủ nhật 20/12, 27/12, 03/01** (mẫu ở mục 6). Từ 04/01 đến 07/01 là đệm + hoàn thiện.

Nguồn rubric: `Coursework Tracking (Feedback).xlsx`
- MLOps: sheet `rubic final-coursework (final -`, 100 điểm.
- LLMOps: sheet `Sheet3`, 100 điểm.

---

## 1. Mỗi phần làm gì trong project TOEIC

| | ML (MLOps) | LLM (LLMOps) |
|---|---|---|
| Câu hỏi trả lời | "Học viên này có đạt điểm mục tiêu ở kỳ thi thử tới không?" | "Tôi yếu phần nào, nên ôn gì?" (hỏi bằng ngôn ngữ tự nhiên) |
| Đầu vào | `feat_user_90d` qua Feast + bảng label `(user_id, label)` | feature học viên (MCP tool) + chunk tài liệu TOEIC (RAG qua Feast) |
| Đầu ra | xác suất / điểm dự đoán | câu trả lời cá nhân hoá |
| Hạ tầng riêng | Kubeflow Pipelines, MLflow, KServe | llm-d, kagent (agent + MCP tool), agent registry |

**Nhãn đề xuất:** `label = 1` nếu `total_score` của lần thi thử kế tiếp ≥ `target_score` (bài phân loại).
Chốt ở tuần 1 khi làm bảng label.

### Harness cho chatbot hỗ trợ học tập
Lõi agent dùng **kagent** (rubric chấm trên kagent: model config, agent nhiều replica, KEDA,
registry, UI). Chỉ tự build các lớp mỏng bao quanh:

```
Học viên ─► NGINX gateway (auth, rate limit) ─► UI chat (kagent)
          ─► Coordinator agent ─┬─► Agent dữ liệu ─► MCP tool kéo dữ liệu ─► Feast: feature học viên + chunk RAG
                                └─► Agent drift ───► MCP tool drift
   mỗi lần gọi LLM: agent ─► agent gateway ─► [PII guardrail] ─► llm-d
   xuyên suốt: trace (Jaeger) + metric token / TTFT / PII / số lần gọi tool + eval harness chấm chất lượng
```

| Thành phần | Dùng sẵn / tự build |
|---|---|
| Vòng lặp agent, điều phối nhiều agent, UI chat | kagent (khai báo YAML) |
| Persona "trợ lý ôn TOEIC" + luật trả lời (dựa vào tài liệu RAG, nói rõ khi không chắc, không làm hộ bài thi) | prompt trong YAML agent |
| Bộ nhớ về học viên | feature store, lấy qua MCP tool (lưu lịch sử hội thoại: kiểm khi dựng kagent) |
| MCP tool kéo dữ liệu, MCP tool drift | **tự build** (FastAPI) |
| **PII guardrail** | **tự build**: lọc PII (email, số điện thoại, họ tên…) trong prompt trước khi tới LLM, che hoặc chặn; đếm metric `pii_caught_total` cho Grafana. Đặt trong agent gateway nếu hỗ trợ, không thì một proxy FastAPI nhỏ trước llm-d. Thư viện dự kiến: Presidio |
| **Eval harness** | **tự build** (novel idea LLM): bộ câu hỏi mẫu kèm tool đúng / chunk đúng / ý chính phải có; chấm tỉ lệ gọi đúng tool, độ bám tài liệu; chạy trong CI và làm thước đo A/B test |

## 2. Ràng buộc và quyết định phải chốt ngay

Máy hiện tại (đo 17/12): 16 CPU, 22 GB RAM, GPU RTX 4050 6 GB VRAM. **Ổ đĩa gần đầy:**
`/` còn 2,8 GB, `/home` còn 1,2 GB; Docker đang dùng ~24 GB image + ~11 GB layer container đã dừng.
Chưa cài kubectl, kind, helm, terraform, gcloud.

**Đã chốt (17/12): chạy trên GCP, cả hệ thống nằm trong một VPC.** Máy local chỉ dùng để code,
chạy `terraform` / `ansible` / `kubectl`. Chi tiết có thể chỉnh lại khi làm tới.

| Thành phần | Chạy ở đâu | Dựng bằng |
|---|---|---|
| VPC, GKE zonal (node pool CPU Spot + node pool GPU L4 tự về 0), bucket GCS, budget alert | GCP | **Terraform** (`infra/terraform/`, chia thư mục theo service) |
| Stack Docker hiện có (MinIO, Postgres, Kafka, Flink, Spark, Airflow, DataHub) | 1 máy ảo GCE, ổ đĩa ~100 GB | **Ansible** (`infra/ansible/`, chia role: docker, app-stack, datahub) |
| Feast online store, API / MCP tool, KServe, Kubeflow, MLflow, kagent, observability, gateway, Vault | GKE | Helm, qua CI/CD |
| llm-d (phục vụ LLM) | **thử local trước** (minikube + RTX 4050), dự phòng: node pool GPU L4 trên GKE | Helm theo quickstart llm-d |

GKE và máy ảo chung VPC nên gọi nhau bằng IP nội bộ (Postgres, Kafka, MinIO không mở ra internet).
`docker-compose.yml` giữ nguyên, chỉ đổi nơi chạy.

**Việc của bạn (tôi không đăng nhập / thanh toán thay được), làm ngay tuần 1:**
1. Tạo project GCP, bật billing; nâng cấp lên tài khoản trả phí (tài khoản dùng thử không cho dùng GPU
   và không cho xin quota; credit chưa dùng vẫn giữ tới khi hết hạn 91 ngày từ lúc đăng ký).
2. Xin quota GPU (IAM & Admin → Quotas): `GPUS_ALL_REGIONS` ≥ 1 và GPU L4 ở vùng đã chọn. Quota có
   thể phải chờ duyệt, nên xin sớm vì llm-d nằm ở tuần 3.
3. Cài `gcloud`, chạy `gcloud auth login` và `gcloud auth application-default login`.

**LLM host local (chốt 17/12, cần thử trước):**
- Thời điểm: cuối tuần 2, sau khi stack Docker đã lên máy ảo GCE → xoá image/container Docker local
  (~35 GB) để có chỗ cho image vLLM + trọng số model.
- Thử trong **tối đa 1 ngày**: minikube có GPU, cài llm-d, chạy 1 model nhỏ (~1,5B fp16 hoặc 7B
  lượng tử hoá 4-bit), kiểm tra model gọi tool (function calling) đủ ổn cho kagent.
- Nếu chạy được: llm-d ở local, mở ra qua tunnel có xác thực (Tailscale hoặc Cloudflare Tunnel),
  gateway trên GKE trỏ về đó; benchmark + custom model làm trên GPU local. Laptop phải bật khi
  chạy agent / benchmark / chụp bằng chứng.
- Nếu không: bật node pool GPU L4 trên GKE (kế hoạch gốc).
- Vẫn **xin quota GPU ngay** (không tốn tiền) để phương án dự phòng không phải chờ duyệt.
- Rủi ro đã biết: tài liệu llm-d chưa nói gì về GPU 6 GB (ví dụ minikube dùng 4× L40S); model nhỏ
  gọi tool kém ổn định hơn.

**Vùng:** đề xuất `asia-southeast1` (Singapore, gần Việt Nam); kiểm tra còn L4 trước khi chốt.

**Giữ chi phí thấp (số liệu tham khảo 12/2026, kiểm lại trang giá):**
- Phí quản lý GKE $0,10/giờ/cluster; credit miễn phí $74,40/tháng đủ cho 1 cluster zonal. Tiền node tính riêng.
- Máy g2-standard-4 (1 L4) loại Spot khoảng $0,28/giờ.
- Quy tắc: node Spot; node pool GPU `min_node_count = 0`, chỉ bật khi chạy llm-d; tắt máy ảo và
  scale node pool về 0 khi nghỉ; budget alert; `terraform destroy` sau khi nộp.
- Mọi `terraform apply` đều được xem `plan` trước khi chạy.

Các lựa chọn công cụ mặc định (đổi được):
- Online store Feast: Redis; vector store cho RAG: Postgres + pgvector (Feast hỗ trợ).
- Log: Elasticsearch + Kibana (rubric nhắc Kibana); trace: Jaeger + OpenTelemetry; metric: Prometheus + Grafana + Pushgateway.
- CI/CD: GitHub Actions (secret để trong GitHub Secrets) hoặc Jenkins; quyết ở tuần 2.
- Data versioning: Delta Lake trên MinIO (mỗi version chỉ ghi file thay đổi = incremental) hoặc DVC.

## 3. Lộ trình 3 tuần

Nguyên tắc: **làm phần dùng chung trước** (ăn điểm cả 2 rubric), rồi tới phần riêng; mục ⭐ là
mục có thể bỏ nếu trễ (điểm thấp so với công sức).

### Tuần 1 (17/12 → 20/12): nền tảng chung + model đầu tiên
| Việc | Rubric | Xong khi |
|---|---|---|
| GCP: project + billing + xin quota GPU (bạn làm); cài gcloud/terraform/kubectl/helm/ansible | — | `gcloud auth` xong, đơn quota đã gửi |
| (Các việc dưới làm trên stack Docker local, tuần 2 chuyển lên GCP) Generator: giả lập data drift, dùng config, bảng label | ML 6 · LLM 4 | bảng label join được với `feat_user_90d`, ảnh config + bảng sau merge |
| Feast repo: entity `user`, feature view từ `feat_user_90d`, TTL từng bảng + giải thích | ML 2 | `feast apply` + `get_historical_features` chạy |
| Airflow DAG materialize incremental offline → online | ML 2 | DAG xanh, ảnh thứ tự stage |
| 2 job đẩy feature streaming (Flink) vào offline + online store | ML 2 | 2 job chạy, output kiểm được |
| Web API kéo feature: FastAPI + pydantic + healthcheck + async | ML 4 · LLM 3 | chạy local, `/health` + `/features/{user_id}` |
| Notebook ML: Feast + label → train/val → train → đánh giá → `.joblib` | ML 2 | notebook chạy hết, doc các bước |
| Gom tài liệu văn bản TOEIC cho RAG (ngữ pháp, mẹo từng Part) | LLM (chuẩn bị) | thư mục corpus + nguồn/giấy phép ghi rõ |
| **Báo cáo tuần 1** (CN 20/12) | | `docs/reports/week1.md` |

### Tuần 2 (21/12 → 27/12): Kubernetes + pipeline ML + RAG + kiểm thử
| Việc | Rubric | Xong khi |
|---|---|---|
| Terraform: VPC + GKE + máy ảo GCE + bucket + budget alert; Ansible dựng stack Docker lên máy ảo | ML 4 · LLM 2 | `terraform apply` + `ansible-playbook` xanh, 3 DAG chạy được trên máy ảo |
| Helm chart Web API kéo feature (LLM: dạng MCP tool): rolling update + `--atomic` tự quay về | ML 2 · LLM 2 | ảnh rollout lỗi bị rollback |
| Web API phát hiện drift (FastAPI, async, healthcheck, Helm; LLM: dạng MCP tool) | ML 6 · LLM 5 | như trên |
| KEDA autoscale cho 2 API theo request | ML 4 | ảnh số pod tăng khi load test |
| Kubeflow Pipelines: training pipeline giống notebook; bước train distributed ⭐ | ML 4 | run xanh trên KFP UI |
| MLflow Model Registry + version dữ liệu train incremental | ML 4 | model có version, data version chỉ lưu phần đổi |
| KServe phục vụ model (lấy model tag production) | ML 1 | gọi inference được |
| RAG pipeline Airflow: đọc text → chunk → embedding → Feast; lineage DataHub + contract | LLM 4 | DAG xanh, lineage trên DataHub |
| Kiểm thử: coverage > 90%, EP/BVA, mutmut > 80%, hypothesis, locust HTML | ML 10 · LLM 9 | ảnh coverage, mutation score, báo cáo locust |
| Dọn Docker local + **thử llm-d local** (≤ 1 ngày) → chốt local hay GKE GPU | (LLM 6, chuẩn bị) | model nhỏ trả lời + gọi tool được, hoặc quyết định chuyển GKE |
| **Báo cáo tuần 2** (CN 27/12) | | `docs/reports/week2.md` |

### Tuần 3 (28/12 → 03/01): LLM + agent + vận hành
| Việc | Rubric | Xong khi |
|---|---|---|
| llm-d (local qua tunnel, hoặc GKE GPU) + model riêng; benchmark + tối ưu ⭐ | LLM 6 | model trả lời qua gateway, bảng benchmark trước/sau |
| kagent: cấu hình model chung trỏ về llm-d | LLM 2 | ảnh config đã apply |
| Agent registry | LLM 2 | UI registry chạy |
| 3 agent (dữ liệu, drift, điều phối) dùng 2 MCP tool, nhiều replica + KEDA + publish registry | LLM 12 | chat được với agent điều phối trên UI |
| 2 notebook agent (feature + drift; RAG) | LLM 4 | output tương tác |
| Warm-up cho agent ⭐ | LLM 2 | số liệu thời gian khởi động trước/sau |
| PII guardrail trước llm-d (che/chặn PII, đếm `pii_caught_total`) | (LLM, phục vụ metric PII) | prompt có email/SĐT bị che, metric tăng trên Grafana |
| Observability: metric API, CPU/RAM, log, trace; metric LLM (token, TTFT, PII) + agent (số lần gọi, lỗi tool) | ML 8 · LLM 8 | dashboard Grafana, Kibana, Jaeger |
| Eval harness cho chatbot: bộ câu hỏi mẫu (soạn từ tuần 2 cùng corpus RAG), script chấm, job CI | (novel idea LLM) | báo cáo điểm: % gọi đúng tool, % câu trả lời bám tài liệu |
| Pipeline drift trong Airflow → Pushgateway → Grafana; gọi Kubeflow train lại ⭐ | ML 2 | dashboard drift, run retrain |
| NGINX Ingress: Grafana/Kibana/Jaeger/API/UI agent/UI registry sau gateway; basic auth + rate limit; domain + HTTPS ⭐ | ML 11 · LLM 13 | ảnh truy cập qua gateway, 401/429 |
| CI/CD: materialize, training, DP1–3, API, KServe, 2 job, RAG, 3 agent | ML 16 · LLM 12 | ảnh từng pipeline xanh |
| Vault; A/B test ⭐; service mesh ⭐ | ML 4 · LLM 3 | ảnh từng setup |
| **Báo cáo tuần 3** (CN 03/01) | | `docs/reports/week3.md` |

### Đệm (04/01 → 07/01): hoàn thiện
README + sơ đồ deploy mới (đánh số mũi tên, tách luồng end user / developer), thiết kế 5 class chính,
design pattern, 2 novel ideas mỗi rubric (LLM: eval harness là idea 1), rà docstring, tự chấm theo 2 rubric, `terraform destroy`.

## 4. Mục tiêu điểm thực tế

Làm đủ 200 điểm trong 3 tuần là rất căng. Mục tiêu: **mọi mục không ⭐ phải xong**; mục ⭐ làm khi
còn thời gian. Nếu trễ, cắt theo thứ tự: service mesh → A/B → warm-up → domain/HTTPS → distributed
training → benchmark llm-d → retrain trigger.

## 5. Quy trình làm một hạng mục (Definition of Done)

1. **Đọc lại dòng rubric** và ghi tiêu chí "xong khi" (cột trên).
2. **Code** có docstring đầu file + mọi hàm/class; config tách khỏi code, secret không nằm trong repo.
3. **Test** (unit test đi kèm, chạy được trong CI).
4. **Chạy thật** và **chụp bằng chứng** đúng thứ rubric đòi (UI, log, dashboard).
5. **Viết doc** trong `docs/<phần>.md` (ảnh đặt ngay trong doc kèm giải thích), link từ README.
6. **Commit** theo từng hạng mục (message rõ ràng), cập nhật bảng tracker ở mục 7.
7. Cuối ngày: ghi 3 dòng vào nhật ký tuần (xong gì, kẹt gì, mai làm gì) để Chủ nhật tổng hợp.

## 6. Mẫu báo cáo Chủ nhật (`docs/reports/weekN.md`)

```markdown
# Báo cáo tuần N (CN dd/mm)
## Đã xong
| Hạng mục rubric | Rubric | Điểm tự chấm | Bằng chứng (doc / ảnh / commit) |
## Đang làm (dở dang, % ước tính)
## Bị chặn / rủi ro (kèm việc cần người khác quyết)
## Kế hoạch tuần tới
## Điểm tự chấm luỹ kế: ML x/100, LLM y/100
```

## 7. Tracker

Trạng thái: ⬜ chưa làm · 🟨 đang làm · ✅ xong (có bằng chứng + doc).

| Tuần | Hạng mục | ML | LLM | Trạng thái |
|---|---|---:|---:|:--:|
| 1 | Generator: drift + config + label | 6 | 4 | ⬜ |
| 1 | Feast + TTL | 2 | — | ⬜ |
| 1 | Airflow materialize | 2 | — | ⬜ |
| 1 | 2 job streaming → offline/online (LLM chấm phần CI/CD của 2 job) | 2 | — | ⬜ |
| 1 | Web API kéo feature (FastAPI/pydantic/health/async) | 4 | 3 | ⬜ |
| 1 | Notebook ML | 2 | — | ⬜ |
| 2 | Helm + rolling update + atomic (API kéo feature) | 2 | 2 | ⬜ |
| 2 | Web API / MCP tool drift | 6 | 5 | ⬜ |
| 2 | Autoscale KEDA | 4 | — | ⬜ |
| 2 | Kubeflow training (+ distributed ⭐) | 4 | — | ⬜ |
| 2 | MLflow + data versioning | 4 | — | ⬜ |
| 2 | RAG pipeline + governance | — | 4 | ⬜ |
| 2 | Kiểm thử (coverage, EP/BVA, mutmut, hypothesis, locust) | 10 | 9 | ⬜ |
| 2 | IaC (Terraform GKE + VM, Ansible) | 4 | 2 | ⬜ |
| 3 | llm-d + model riêng + benchmark ⭐ | — | 6 | ⬜ |
| 3 | kagent model config + registry | — | 4 | ⬜ |
| 3 | Agent (dữ liệu, drift, điều phối) + KEDA + registry | — | 12 | ⬜ |
| 3 | Notebook agent ×2 | — | 4 | ⬜ |
| 3 | Warm-up agent ⭐ | — | 2 | ⬜ |
| 3 | PII guardrail (điểm tính trong Observability) | — | — | ⬜ |
| 3 | Eval harness chatbot (điểm tính trong Novel ideas) | — | — | ⬜ |
| 3 | Observability (+ metric LLM/agent) | 8 | 8 | ⬜ |
| 3 | Drift pipeline → Grafana + retrain ⭐ | 2 | — | ⬜ |
| 3 | Gateway, auth, rate limit, HTTPS ⭐ | 11 | 13 | ⬜ |
| 3 | CI/CD | 16 | 12 | ⬜ |
| 3 | Vault, A/B ⭐, service mesh ⭐ | 4 | 3 | ⬜ |
| đệm | Repo design, 5 class, novel ideas | 7 | 7 | ⬜ |
| | **Tổng** | **100** | **100** | |
