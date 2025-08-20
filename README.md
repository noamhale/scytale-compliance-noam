# GitHub PR Compliance ETL (Airflow 2.11)

This repo contains a complete, Dockerized ETL that analyzes GitHub PRs to determine code-review & status-check compliance.

## What it does
- **Extract**: Fetches merged PRs, reviews, commits, combined status, and check-runs across an owner/org.
- **Transform**: Applies business rules to compute `code_review_passed`, `status_checks_passed`, and `is_compliant` per PR.
- **Load**: Writes a timestamped Parquet to `include/processed/<owner>/` and summary stats to JSON.

## Quickstart (Windows PowerShell)

```powershell
git clone https://github.com/<your-org-or-user>/<repo>.git
cd <repo>
Copy-Item .env.example .env
# Edit .env with real values (do NOT commit .env)
docker compose up -d --build
# Airflow Web UI: http://localhost:8080
```

### First run
- Open Airflow UI, unpause the `github_pr_compliance` DAG, and trigger a run.
- Outputs will be written under `include/processed/<owner>/`.

## Structure
```
.
├── dags/
│   └── github_compliance_dag.py
├── src/
│   ├── extract.py
│   ├── transform.py
│   ├── load.py
│   ├── utils.py
│   └── clients/
│       ├── __init__.py
│       └── github_client.py
├── include/
│   ├── schemas/pr_schema.json
│   └── sample/           # synthetic sample files
├── docs/Scytale exercise on english.docx
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Notes
- Provide your own `GITHUB_TOKEN` (classic or fine-grained) with repo read scope.
- To vendor/lock external dependencies, pin Docker base image and Python deps in `requirements.txt`.
- Secrets must never be committed; `.env` is excluded by `.gitignore`.

## License
MIT
