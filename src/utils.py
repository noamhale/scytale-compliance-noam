from __future__ import annotations
import logging
import os
from pathlib import Path

RAW_DIR = Path("/opt/airflow/include/raw")
PROCESSED_DIR = Path("/opt/airflow/include/processed")
SCHEMAS_DIR = Path("/opt/airflow/include/schemas")

for d in (RAW_DIR, PROCESSED_DIR, SCHEMAS_DIR):
    d.mkdir(parents=True, exist_ok=True)

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")
GITHUB_OWNER = os.getenv("GITHUB_OWNER", "Scytale-exercise")
REPO_ALLOWLIST = set(r.strip() for r in os.getenv("REPO_ALLOWLIST", "").split(",") if r.strip())

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)

logger = logging.getLogger("scytale")
