# /opt/airflow/src/transform.py
from __future__ import annotations
import json
from pathlib import Path
from typing import Dict, List
import pandas as pd
from jsonschema import validate

from utils import RAW_DIR, PROCESSED_DIR, SCHEMAS_DIR, logger

SCHEMA_PATH = SCHEMAS_DIR / "pr_schema.json"


def _approved(review: Dict) -> bool:
    return (review or {}).get("state") == "APPROVED"


def _status_checks_passed(item: Dict) -> bool:
    """
    1) אם יש check_runs – כולם חייבים להיות success.
    2) אחרת, נשתמש ב-combined_status.state == 'success'.
    3) אחרת – False.
    """
    check_runs = item.get("check_runs") or []
    if check_runs:
        return all((cr.get("conclusion") == "success") for cr in check_runs)
    combined_status = item.get("combined_status") or {}
    if isinstance(combined_status, dict) and combined_status.get("state") == "success":
        return True
    return False


def transform_all(owner: str) -> str:
    owner_dir = RAW_DIR / owner
    records: List[Dict] = []
    schema = json.loads(SCHEMA_PATH.read_text())

    for path in owner_dir.glob("*.json"):
        payload = json.loads(path.read_text())
        validate(instance=payload, schema=schema)

        for item in payload:
            pr = item["pull"]
            reviews = item.get("reviews", [])
            approved = any(_approved(rv) for rv in reviews)
            checks_ok = _status_checks_passed(item)

            records.append(
                {
                    "pr_number": pr["number"],
                    "pr_title": pr["title"],
                    "author": pr["user"]["login"],
                    "repository": item["repo"],
                    "merged_at": pr.get("merged_at"),
                    "code_review_passed": approved,
                    "status_checks_passed": checks_ok,
                    "is_compliant": (approved and checks_ok),
                }
            )

    df = pd.DataFrame.from_records(records)
    summary = {
        "total_prs": int(len(df)),
        "compliance_rate": float(df["is_compliant"].mean() if len(df) else 0.0),
        "violations_by_repo": (
            df.loc[~df["is_compliant"], "repository"].value_counts().to_dict()
            if len(df) else {}
        ),
    }

    out_dir = PROCESSED_DIR / owner
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2))

    parquet_path = out_dir / "latest.parquet"
    df.to_parquet(parquet_path, index=False)
    logger.info("Wrote parquet: %s", parquet_path)
    return str(parquet_path)
