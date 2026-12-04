# Engineering & Quality Constraints

Last reviewed: 2026-12-04

## Floor (Always Enforced)

- No unjustified suppression comments (`# noqa`, `# type: ignore`); any unavoidable exception requires an inline reason and scope code.
- No unimplemented stubs (`NotImplementedError`, empty `except:` blocks) in committed code.
- No skipped or deleted tests without a documented reason in the commit message.
- No secrets or real `.env` files committed to version control.
- Monetary and exchange-rate arithmetic uses `Decimal` in Python and explicit `NUMERIC(p, s)` in PostgreSQL (never IEEE 754 `float` in financial records).
- `DATA_SOURCE_MODE=live` never falls back silently to synthetic/fixture data on upstream failures.
- This file is never weakened to make a failing check pass.

## Enforced With Numbers

| Dimension | Rule | Checked By | Runs At |
|---|---|---|---|
| Python Lint | Zero lint violations | `uv run ruff check src tests scripts` | every task, CI |
| Python Format | Zero formatting drift | `uv run ruff format --check src tests scripts` | every task, CI |
| Static Typing | Strict typing across `src/` | `uv run mypy --strict src` | every task, CI |
| SQL Style | Zero PostgreSQL/Jinja lint errors | `uv run sqlfluff lint dbt_vn_stock` | every task, CI |
| Unit Tests & Coverage | All unit tests pass; `src/vn_stock_etl` coverage >= 85% | `uv run pytest -m "not integration and not airflow" --cov=vn_stock_etl --cov-fail-under=85` | every task, CI |
| Repo Cleanliness | Zero tracked/untracked worktree dirt; `git clean -ndX` only allowlisted paths | `git status --porcelain` & `git clean -ndX` | every task |
| Container Memory Budget | Core Docker stack RSS <= 3.0 GiB (hard stop > 3.5 GiB); with `bi` <= 4.5 GiB | `docker stats --no-stream` | infra check, E2E |
| Line Endings | LF (`\n`) enforced across all repository files | `.gitattributes` | git & CI |
