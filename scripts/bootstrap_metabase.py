"""Idempotent CLI entrypoint to provision the VN30 Metabase dashboard."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict

from vn_stock_etl.bi import MetabaseBootstrapConfig, MetabaseBootstrapper


def main(argv: list[str] | None = None) -> int:
    """Provision Metabase database connection, 5 SQL cards, and VN30 dashboard."""
    parser = argparse.ArgumentParser(
        description="Idempotently provision Metabase BI over read-only gold_marts."
    )
    parser.add_argument(
        "--url",
        default=None,
        help="Override Metabase base URL (default: METABASE_URL env or http://127.0.0.1:3000).",
    )
    parser.add_argument(
        "--verify-queries",
        action="store_true",
        help="Execute all 5 provisioned SQL cards via Metabase API after provisioning.",
    )
    args = parser.parse_args(argv)

    cfg = MetabaseBootstrapConfig()
    if args.url:
        cfg = cfg.model_copy(update={"metabase_url": str(args.url)})

    result, query_counts = MetabaseBootstrapper(cfg).run(verify_queries=bool(args.verify_queries))
    payload: dict[str, object] = asdict(result)
    if args.verify_queries:
        payload["verified_row_counts"] = query_counts
    print(json.dumps(payload, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
