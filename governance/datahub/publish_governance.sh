#!/usr/bin/env bash
#
# publish_governance.sh — đẩy toàn bộ governance lên DataHub (chạy ở HOST, DataHub đang chạy):
#   1) schema các bảng Gold/feature từ PostgreSQL   (postgres_gold_recipe.yml)
#   2) pipeline DP1/DP2/DP3 + lineage pipeline <-> bảng (pipelines.yml -> emit_pipelines.py)
#   3) data contract cho từng bảng                  (governance/contracts/*.yml)
# Kết quả check của contract KHÔNG gửi ở đây: các bước validate trong Airflow tự gửi mỗi lần chạy.
#
# Chạy: bash governance/datahub/publish_governance.sh

set -euo pipefail
cd "$(dirname "$0")/../.."
export PATH="$HOME/.local/bin:$PATH"
export DATAHUB_GMS_URL="${DATAHUB_GMS_URL:-http://localhost:8085}"   # CLI datahub dùng biến này
DH_PY="$HOME/.local/share/uv/tools/acryl-datahub/bin/python"
set -a; source .env; set +a

echo ">>> 1/3 Ingest schema PostgreSQL (Gold + feature)"
datahub ingest -c governance/datahub/postgres_gold_recipe.yml

echo ">>> 2/3 Pipeline DP1/DP2/DP3 + lineage pipeline <-> bảng"
"$DH_PY" governance/datahub/emit_pipelines.py

echo ">>> 3/3 Data contract"
for f in governance/contracts/dp*.yml; do
  datahub datacontract upsert -f "$f"
done
"$DH_PY" governance/datahub/activate_contracts.py     # upsert để PENDING -> ACTIVE (pipeline áp thật)
echo ">>> XONG. DataHub UI: http://localhost:9002"
