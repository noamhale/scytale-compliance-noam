# /opt/airflow/src/load.py
from __future__ import annotations
import time
from pathlib import Path
import errno
import shutil

def finalize_output(parquet_path: str) -> str:
    src = Path(parquet_path)
    ts = time.strftime("%Y%m%d_%H%M%S")
    dst = src.with_name(f"pr_compliance_{ts}.parquet")

    try:
        src.rename(dst)
    except OSError as e:
        if e.errno == errno.EXDEV:
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
            src.unlink()
        else:
            raise

    return str(dst)
