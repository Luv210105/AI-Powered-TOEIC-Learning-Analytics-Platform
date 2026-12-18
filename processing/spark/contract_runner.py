"""
contract_runner.py — chạy data contract (governance/contracts/*.yml) và gửi kết quả lên DataHub.

Dùng chung cho 3 bước validate:
  - DP1 validate_bronze.py   (Spark SQL trên Delta, trong container Spark)
  - DP2 validate_gold.py     (PostgreSQL, trong Airflow)
  - DP3 validate_features.py (PostgreSQL, trong Airflow)

Luồng: đọc contract YAML -> "biên dịch" thành danh sách check (kèm URN assertion giống hệt URN mà
`datahub datacontract upsert` tạo) -> chạy từng check bằng engine tương ứng -> in PASS/FAIL ->
gửi AssertionRunEvent (kết quả + giá trị thực tế) lên DataHub. Nhờ vậy contract là nguồn DUY NHẤT:
DataHub hiển thị đúng các check mà pipeline thực sự chạy.

Chỉ dùng thư viện chuẩn, tương thích Python 3.8 (container Spark không có PyYAML). PyYAML chỉ cần
khi đọc file contract (host / Airflow); Spark nhận bundle đã biên dịch (JSON base64) qua tham số.

Ở host, in bundle cho DP1 (để chạy validate_bronze.py bằng tay):
  uv run python processing/spark/contract_runner.py bundle dp1
"""

import base64
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Callable, Dict, List, Optional

CONTRACTS_DIR = Path(os.getenv(
    "CONTRACTS_DIR", str(Path(__file__).resolve().parents[2] / "governance" / "contracts")))


def datahub_guid(obj: dict) -> str:
    """Tính guid giống `datahub.emitter.mce_builder.datahub_guid` (md5 của JSON đã sắp key)."""
    key = json.dumps(obj, separators=(",", ":"), sort_keys=True)
    return hashlib.md5(key.encode("utf-8")).hexdigest()


def table_name(entity_urn: str) -> str:
    """Tên bảng ngắn từ URN dataset: '...,bronze/raw_users,PROD)' -> 'raw_users'."""
    name = entity_urn.split(",")[1]
    return name.replace("/", ".").split(".")[-1]


def compile_contract(doc: dict) -> dict:
    """Biến 1 contract YAML (đã parse) thành danh sách check có URN assertion của DataHub."""
    entity = doc["entity"]
    contract_urn = "urn:li:dataContract:" + datahub_guid({"entity": entity})
    checks = []
    if "schema" in doc:
        schema = doc["schema"]
        js = schema["json-schema"]
        guid = datahub_guid({"contract": contract_urn, "entity": entity, "schema": schema["type"]})
        checks.append({
            "id": "schema", "kind": "schema",
            "description": schema.get("description", "schema"),
            "required": js.get("required", list(js.get("properties", {}))),
            "assertion_urn": "urn:li:assertion:" + guid,
        })
    for dq in doc.get("data_quality", []):
        if not dq.get("id"):
            raise ValueError(f"{entity}: mỗi check data_quality phải có id")
        guid = datahub_guid({"contract": contract_urn, "entity": entity, "data_quality": dq["id"]})
        check = {"id": dq["id"], "kind": dq["type"], "description": dq.get("description", dq["id"]),
                 "assertion_urn": "urn:li:assertion:" + guid}
        if dq["type"] == "custom_sql":
            check.update(sql=" ".join(dq["sql"].split()), operator=dq["operator"])
        elif dq["type"] == "unique":
            check.update(column=dq["column"])
        else:
            raise ValueError(f"{entity}: loại check chưa hỗ trợ: {dq['type']}")
        checks.append(check)
    return {"entity": entity, "table": table_name(entity), "contract_urn": contract_urn,
            "checks": checks}


def load_contracts(prefix: str, contracts_dir: Path = CONTRACTS_DIR) -> List[dict]:
    """Đọc + biên dịch mọi contract `<prefix>_*.yml` (vd prefix 'dp2'). Cần PyYAML."""
    import yaml

    files = sorted(contracts_dir.glob(f"{prefix}_*.yml"))
    if not files:
        raise FileNotFoundError(f"Không có contract {prefix}_*.yml trong {contracts_dir}")
    return [compile_contract(yaml.safe_load(f.read_text(encoding="utf-8"))) for f in files]


def encode_bundle(contracts: List[dict]) -> str:
    """Đóng gói contract đã biên dịch thành chuỗi base64 (truyền qua dòng lệnh cho Spark)."""
    return base64.b64encode(json.dumps(contracts).encode("utf-8")).decode("ascii")


def decode_bundle(text: str) -> List[dict]:
    """Giải nén chuỗi base64 do encode_bundle tạo."""
    return json.loads(base64.b64decode(text).decode("utf-8"))


def compare(value: Optional[float], op: Dict) -> bool:
    """So giá trị thực tế với operator của contract (equal_to, less_than, between, ...)."""
    kind = op["type"]
    if kind == "not_null":
        return value is not None
    if value is None:
        return False
    if kind == "between":
        return float(op["min"]) <= value <= float(op["max"])
    target = float(op["value"])
    return {
        "equal_to": value == target,
        "less_than": value < target,
        "greater_than": value > target,
        "less_than_or_equal_to": value <= target,
        "greater_than_or_equal_to": value >= target,
    }[kind]


def describe_op(op: Dict) -> str:
    """Mô tả ngắn operator để in log, vd '< 1', '[0, 990]'."""
    symbols = {"equal_to": "=", "less_than": "<", "greater_than": ">",
               "less_than_or_equal_to": "<=", "greater_than_or_equal_to": ">="}
    if op["type"] == "between":
        return f"[{op['min']}, {op['max']}]"
    if op["type"] == "not_null":
        return "not null"
    return f"{symbols[op['type']]} {op['value']}"


def evaluate(contract: dict, scalar: Callable[[str], object],
             columns: Callable[[str], List[str]]) -> List[dict]:
    """Chạy mọi check của 1 contract. `scalar(sql)` trả 1 số, `columns(table)` trả danh sách cột."""
    table = contract["table"]
    results = []
    print(f"=== {table} ({contract['entity'].split(',')[0].split(':')[-1]}) ===")
    for check in contract["checks"]:
        detail = ""
        try:
            if check["kind"] == "schema":
                cols = set(columns(table))
                missing = [c for c in check["required"] if c not in cols]
                actual, passed = float(len(missing)), not missing
                detail = "thiếu cột: " + ", ".join(missing) if missing else "đủ cột bắt buộc"
            elif check["kind"] == "unique":
                col = check["column"]
                raw = scalar(f"SELECT COUNT(*) - COUNT(DISTINCT {col}) FROM {table}")
                actual = float(raw)
                passed = actual == 0
                detail = f"{int(actual)} giá trị trùng"
            else:
                raw = scalar(check["sql"])
                actual = None if raw is None else float(raw)
                passed = compare(actual, check["operator"])
                detail = f"giá trị = {raw} (yêu cầu {describe_op(check['operator'])})"
        except Exception as exc:   # check lỗi (SQL sai, bảng không có) = FAIL, không dừng cả lượt
            actual, passed = None, False
            detail = f"lỗi: {str(exc).splitlines()[0][:200]}"
        print(f"  [{'PASS' if passed else 'FAIL'}] {check['id']}: {check['description']}  ({detail})")
        results.append({"entity": contract["entity"], "table": table, "id": check["id"],
                        "assertion_urn": check["assertion_urn"], "passed": passed,
                        "actual": actual, "detail": detail, "sql": check.get("sql", "")})
    return results


def run_event(result: dict, run_id: str, ts_ms: int) -> dict:
    """Dựng aspect AssertionRunEvent (JSON) cho 1 kết quả check."""
    native = {"check_id": result["id"], "detail": result["detail"], "run_id": run_id}
    if result["sql"]:
        native["sql"] = result["sql"]
    res = {"type": "SUCCESS" if result["passed"] else "FAILURE", "nativeResults": native}
    if result["actual"] is not None:
        res["actualAggValue"] = result["actual"]
    return {"timestampMillis": ts_ms, "runId": run_id, "asserteeUrn": result["entity"],
            "assertionUrn": result["assertion_urn"], "status": "COMPLETE", "result": res}


def publish(results: List[dict], gms: str, run_id: str) -> int:
    """Gửi kết quả lên DataHub GMS (REST ingestProposal). Lỗi mạng chỉ cảnh báo, không làm FAIL."""
    ts_ms = int(time.time() * 1000)
    sent = 0
    for result in results:
        body = {"proposal": {
            "entityType": "assertion", "entityUrn": result["assertion_urn"],
            "changeType": "UPSERT", "aspectName": "assertionRunEvent",
            "aspect": {"contentType": "application/json",
                       "value": json.dumps(run_event(result, run_id, ts_ms))},
        }}
        req = urllib.request.Request(
            f"{gms.rstrip('/')}/aspects?action=ingestProposal",
            data=json.dumps(body).encode("utf-8"), method="POST",
            headers={"Content-Type": "application/json", "X-RestLi-Protocol-Version": "2.0.0"})
        try:
            with urllib.request.urlopen(req, timeout=10):
                sent += 1
        except (urllib.error.URLError, OSError) as exc:
            print(f"  [WARN] không gửi được kết quả lên DataHub ({gms}): {exc}")
            break
    return sent


def _field_type(native: str) -> str:
    """Kiểu Spark/SQL -> tên lớp kiểu cột của DataHub."""
    t = native.lower()
    if t.startswith(("int", "bigint", "smallint", "tinyint", "long", "double", "float", "decimal")):
        return "NumberType"
    if t.startswith("bool"):
        return "BooleanType"
    if t.startswith("timestamp"):
        return "TimeType"
    if t.startswith("date"):
        return "DateType"
    return "StringType"


def publish_schema(entity: str, fields: List[tuple], gms: str) -> bool:
    """Gửi schema thực tế (danh sách (tên cột, kiểu)) của 1 dataset lên DataHub (aspect schemaMetadata).

    Dùng cho bảng Bronze trên MinIO: DataHub không tự crawl được Delta ở đây, nên bước validate
    (đang đọc bảng) công bố luôn schema quan sát được, để trang dataset có cột và contract hiển thị đúng.
    """
    name = entity.split(",")[1]
    platform = entity.split(",")[0].split("(")[1]
    aspect = {
        "schemaName": name, "platform": platform, "version": 0, "hash": "",
        "platformSchema": {"com.linkedin.schema.OtherSchema": {"rawSchema": ""}},
        "fields": [{"fieldPath": col, "nativeDataType": native, "nullable": True,
                    "type": {"type": {f"com.linkedin.schema.{_field_type(native)}": {}}}}
                   for col, native in fields],
    }
    body = {"proposal": {"entityType": "dataset", "entityUrn": entity, "changeType": "UPSERT",
                         "aspectName": "schemaMetadata",
                         "aspect": {"contentType": "application/json", "value": json.dumps(aspect)}}}
    req = urllib.request.Request(
        f"{gms.rstrip('/')}/aspects?action=ingestProposal", data=json.dumps(body).encode("utf-8"),
        method="POST", headers={"Content-Type": "application/json", "X-RestLi-Protocol-Version": "2.0.0"})
    try:
        with urllib.request.urlopen(req, timeout=10):
            return True
    except (urllib.error.URLError, OSError) as exc:
        print(f"  [WARN] không gửi được schema {name} lên DataHub: {exc}")
        return False


def run_contracts(contracts: List[dict], scalar: Callable[[str], object],
                  columns: Callable[[str], List[str]], gms: Optional[str],
                  run_id: Optional[str] = None) -> int:
    """Chạy toàn bộ contract, in tổng kết, gửi kết quả lên DataHub. Trả về số check FAIL."""
    run_id = run_id or os.getenv("AIRFLOW_CTX_DAG_RUN_ID") or f"manual-{int(time.time())}"
    results = []
    for contract in contracts:
        results.extend(evaluate(contract, scalar, columns))
    n_fail = sum(1 for r in results if not r["passed"])
    print(f"\n>>> TỔNG: {len(results) - n_fail}/{len(results)} PASS, {n_fail} FAIL "
          f"({len(contracts)} contract, run_id={run_id})")
    if gms:
        sent = publish(results, gms, run_id)
        print(f">>> Đã gửi {sent}/{len(results)} kết quả lên DataHub ({gms})")
    return n_fail


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "bundle":
        print(encode_bundle(load_contracts(sys.argv[2])))
    else:
        print("Dùng: python contract_runner.py bundle <dp1|dp2|dp3>")
        sys.exit(2)
