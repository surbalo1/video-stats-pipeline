# video-stats-pipeline

Small bronze/silver/gold (medallion) pipeline in Python and SQLite. It runs on synthetic data only.

## Run and test

- Sample data: `python -m pipeline.sample_data`
- Tests: `python -m pytest -q` (CI runs the same in `.github/workflows/ci.yml`)

## Rules

- Synthetic data only. Never add real channel data, tokens or personal details.
- Keep each layer's job clear: bronze = raw, silver = cleaned, gold = metrics.
- Add or update a test with every change; run pytest before pushing.
