# /opt/airflow/src/clients/github_client.py
from __future__ import annotations
import os
import time
from typing import Dict, Iterable, List, Optional

import requests
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from utils import logger  # ← לוגר אחיד

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")
BASE = os.getenv("GITHUB_API_BASE", "https://api.github.com")

DEFAULT_TIMEOUT = int(os.getenv("GITHUB_HTTP_TIMEOUT", "60"))
PER_PAGE = 100


def _headers() -> Dict[str, str]:
    h = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "scytale-compliance-etl",
    }
    if GITHUB_TOKEN:
        h["Authorization"] = f"Bearer {GITHUB_TOKEN}"
    return h


class GithubHttpError(Exception):
    pass


def _respect_rate_limit(resp: requests.Response) -> None:
    """If rate limited, sleep until reset."""
    try:
        remaining = int(resp.headers.get("X-RateLimit-Remaining", "1"))
        if remaining <= 0:
            reset_ts = int(resp.headers.get("X-RateLimit-Reset", "0"))
            now = int(time.time())
            sleep_s = max(0, reset_ts - now) + 1
            logger.warning("GitHub rate limit reached. Sleeping %ds…", sleep_s)
            time.sleep(sleep_s)
    except Exception:
        # Be conservative if parsing headers failed
        time.sleep(2)


@retry(
    retry=retry_if_exception_type((requests.RequestException, GithubHttpError)),
    wait=wait_exponential(multiplier=1, min=1, max=30),
    stop=stop_after_attempt(5),
    reraise=True,
)
def _get(url: str, params: Optional[Dict] = None) -> requests.Response:
    resp = requests.get(url, headers=_headers(), params=params or {}, timeout=DEFAULT_TIMEOUT)
    if resp.status_code == 403:
        _respect_rate_limit(resp)
    if not resp.ok:
        raise GithubHttpError(f"GET {url} failed: {resp.status_code} {resp.text[:200]}")
    return resp


def _paginate(url: str, params: Optional[Dict] = None) -> Iterable[Dict]:
    params = dict(params or {})
    params.setdefault("per_page", 100)
    page = 1
    while True:
        params["page"] = page
        resp = _get(url, params)
        items = resp.json()
        if not isinstance(items, list):
            items = items.get("items") if isinstance(items, dict) else []
            items = items or []
        if not items:
            break
        for it in items:
            yield it
        if len(items) < params["per_page"]:
            break
        page += 1


# ---------- Repos ----------
def list_org_repos(org: str) -> List[Dict]:
    url = f"{BASE}/orgs/{org}/repos"
    return list(_paginate(url, {"type": "all", "sort": "updated"}))


def list_user_repos(user: str) -> List[Dict]:
    url = f"{BASE}/users/{user}/repos"
    return list(_paginate(url, {"type": "all", "sort": "updated"}))


def get_repo(owner: str, repo: str) -> Dict:
    url = f"{BASE}/repos/{owner}/{repo}"
    return _get(url).json()


# ---------- Pull Requests ----------
def list_open_prs(owner: str, repo: str, state: str = "all") -> List[Dict]:
    """Despite the name, supports state='open'|'closed'|'all'."""
    url = f"{BASE}/repos/{owner}/{repo}/pulls"
    return list(_paginate(url, {"state": state}))


def list_reviews(owner: str, repo: str, pr_number: int) -> List[Dict]:
    url = f"{BASE}/repos/{owner}/{repo}/pulls/{pr_number}/reviews"
    return list(_paginate(url))


def list_pr_commits(owner: str, repo: str, pr_number: int) -> List[Dict]:
    url = f"{BASE}/repos/{owner}/{repo}/pulls/{pr_number}/commits"
    return list(_paginate(url))


# ---------- Status / Checks ----------
def get_combined_status(owner: str, repo: str, sha: str) -> Dict:
    """Legacy combined status API."""
    url = f"{BASE}/repos/{owner}/{repo}/commits/{sha}/status"
    return _get(url).json()


def list_check_runs(owner: str, repo: str, sha: str) -> List[Dict]:
    """Checks API."""
    url = f"{BASE}/repos/{owner}/{repo}/commits/{sha}/check-runs"
    resp = _get(url).json()
    runs = resp.get("check_runs") if isinstance(resp, dict) else None
    return runs or []
