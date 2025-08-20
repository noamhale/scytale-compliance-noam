# /opt/airflow/src/extract.py
from __future__ import annotations
import os
import json
from typing import List, Dict, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed

from pathlib import Path
from utils import RAW_DIR, GITHUB_OWNER, REPO_ALLOWLIST, logger
from clients.github_client import (
    list_org_repos,
    list_user_repos,
    list_open_prs,       # נשתמש עם state="all"
    list_reviews,
    list_pr_commits,
    get_combined_status,
    list_check_runs,
)

MAX_WORKERS = int(os.getenv("EXTRACT_MAX_WORKERS", "8"))


def _discover_repos(owner: str) -> List[Dict]:
    repos: List[Dict] = []
    try:
        repos = list_org_repos(owner)
        if repos:
            logger.info("Discovered %d org repos under '%s'", len(repos), owner)
            return repos
        logger.warning("Org repos for '%s' empty, trying user.", owner)
    except Exception as e:
        logger.warning("Org repos fetch failed for '%s' (%s) – trying user.", owner, e)

    try:
        repos = list_user_repos(owner)
        if repos:
            logger.info("Discovered %d user repos under '%s'", len(repos), owner)
            return repos
        logger.warning("User repos for '%s' empty.", owner)
    except Exception as e:
        logger.warning("User repos fetch failed for '%s' (%s).", owner, e)
    return []


def _enrich_repo(owner: str, repo_name: str) -> Tuple[str, List[Dict]]:
    prs = list_open_prs(owner, repo_name, state="all")
    enriched: List[Dict] = []
    for pr in prs:
        merged_at = pr.get("merged_at")
        if not merged_at:
            continue  # רק merged

        head = pr.get("head") or {}
        sha = head.get("sha")

        reviews = list_reviews(owner, repo_name, pr["number"])
        commits = list_pr_commits(owner, repo_name, pr["number"])
        combined_status = get_combined_status(owner, repo_name, sha) if sha else {}
        check_runs = list_check_runs(owner, repo_name, sha) if sha else []

        enriched.append({
            "repo": repo_name,
            "pull": pr,
            "reviews": reviews,
            "commits": [
                {
                    "sha": c.get("sha"),
                    "author": {
                        "name": (c.get("commit", {}).get("author", {}) or {}).get("name"),
                        "email": (c.get("commit", {}).get("author", {}) or {}).get("email"),
                        "date": (c.get("commit", {}).get("author", {}) or {}).get("date"),
                    },
                } for c in commits
            ],
            "combined_status": combined_status,
            "check_runs": [
                {
                    "name": cr.get("name"),
                    "conclusion": cr.get("conclusion"),
                    "completed_at": cr.get("completed_at"),
                } for cr in check_runs
            ],
        })
    return repo_name, enriched


def run_extract(**context) -> Dict:
    if not GITHUB_OWNER:
        raise RuntimeError("GITHUB_OWNER env var is not set")

    repos = _discover_repos(GITHUB_OWNER)
    if not repos:
        raise RuntimeError(f"No repositories discovered for '{GITHUB_OWNER}'.")

    repo_names = [
        r["name"] for r in repos
        if not REPO_ALLOWLIST or r["name"] in REPO_ALLOWLIST
    ]
    if not repo_names:
        raise RuntimeError("After filtering, no repositories left to process.")

    results: Dict[str, List[Dict]] = {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [pool.submit(_enrich_repo, GITHUB_OWNER, name) for name in repo_names]
        for fut in as_completed(futures):
            repo, enriched = fut.result()
            results[repo] = enriched
            logger.info("Repo '%s': %d merged PR(s)", repo, len(enriched))

    owner_dir = RAW_DIR / GITHUB_OWNER
    owner_dir.mkdir(parents=True, exist_ok=True)
    for repo, payload in results.items():
        out = owner_dir / f"{GITHUB_OWNER}__{repo}.json"
        out.write_text(json.dumps(payload, ensure_ascii=False, indent=2))
        logger.info("Wrote raw JSON: %s", out)

    total_prs = sum(len(v) for v in results.values())
    summary = {
        "owner": GITHUB_OWNER,
        "repo_count": len(repo_names),
        "total_merged_prs": total_prs,
        "repos": [{"name": n, "merged_prs": len(results.get(n, []))} for n in sorted(repo_names)],
    }
    logger.info("Extraction summary: %s", summary)
    return summary
