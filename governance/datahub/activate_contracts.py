"""
activate_contracts.py — chuyển data contract trên DataHub từ PENDING sang ACTIVE.

`datahub datacontract upsert` luôn tạo contract ở trạng thái PENDING (mới đề xuất). Contract của
project được pipeline áp thật (bước validate của DP1/DP2/DP3 chạy đúng các check này), nên đánh dấu ACTIVE.

Chạy bằng python của tool datahub:
  ~/.local/share/uv/tools/acryl-datahub/bin/python governance/datahub/activate_contracts.py
"""

import os
import sys
from pathlib import Path

import datahub.metadata.schema_classes as models
import yaml
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import DatahubRestEmitter

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "processing" / "spark"))
from contract_runner import CONTRACTS_DIR, compile_contract  # noqa: E402

GMS = os.getenv("DATAHUB_GMS", "http://localhost:8085")


def main() -> None:
    """Đặt trạng thái ACTIVE cho mọi contract trong governance/contracts."""
    emitter = DatahubRestEmitter(GMS)
    files = sorted(CONTRACTS_DIR.glob("dp*.yml"))
    for f in files:
        urn = compile_contract(yaml.safe_load(f.read_text(encoding="utf-8")))["contract_urn"]
        emitter.emit(MetadataChangeProposalWrapper(
            entityUrn=urn, aspect=models.DataContractStatusClass(state=models.DataContractStateClass.ACTIVE)))
    print(f">>> {len(files)} contract -> ACTIVE")


if __name__ == "__main__":
    main()
