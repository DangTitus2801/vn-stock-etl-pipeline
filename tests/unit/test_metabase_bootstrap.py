"""Unit tests for idempotent Metabase BI dashboard-as-code bootstrapper."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from vn_stock_etl.bi import (
    MetabaseBootstrapConfig,
    MetabaseBootstrapper,
    parse_dashboard_queries,
)


def _make_config() -> MetabaseBootstrapConfig:
    return MetabaseBootstrapConfig(
        _env_file=None,
        metabase_url="http://metabase.test:3000",
        bi_reader_password="secret_bi_password",
        queries_path=Path("docs/metabase_dashboard_queries.sql"),
    )


def test_parse_dashboard_queries_extracts_five_sql_blocks() -> None:
    parsed = parse_dashboard_queries(Path("docs/metabase_dashboard_queries.sql"))
    assert len(parsed) == 5
    titles = [title for title, _ in parsed]
    assert titles[0].startswith("Latest VN30 Equity Screener")
    assert titles[4].startswith("Sector Breadth & Halted Constituent Monitor")
    for _, sql in parsed:
        assert "gold_marts." in sql
        assert not sql.endswith(";")


@respx.mock
def test_metabase_bootstrap_fresh_setup_creates_db_cards_and_dashboard() -> None:
    base = "http://metabase.test:3000"
    respx.get(f"{base}/api/health").mock(return_value=httpx.Response(200, json={"status": "ok"}))
    respx.get(f"{base}/api/session/properties").mock(
        return_value=httpx.Response(200, json={"setup-token": "tok-123"})
    )
    setup_route = respx.post(f"{base}/api/setup").mock(
        return_value=httpx.Response(200, json={"id": "sess-1"})
    )
    respx.get(f"{base}/api/database").mock(return_value=httpx.Response(200, json={"data": []}))
    db_post = respx.post(f"{base}/api/database").mock(
        return_value=httpx.Response(200, json={"id": 10})
    )
    respx.post(f"{base}/api/database/10/sync_schema").mock(
        return_value=httpx.Response(200, json={"status": "ok"})
    )
    respx.get(f"{base}/api/collection").mock(return_value=httpx.Response(200, json=[]))
    respx.post(f"{base}/api/collection").mock(return_value=httpx.Response(200, json={"id": 20}))
    respx.get(f"{base}/api/collection/20/items").mock(
        return_value=httpx.Response(200, json={"data": []})
    )

    next_card_id = 100

    def _create_card(request: httpx.Request) -> httpx.Response:
        nonlocal next_card_id
        next_card_id += 1
        body = json.loads(request.content.decode("utf-8"))
        assert body["dataset_query"]["database"] == 10
        return httpx.Response(200, json={"id": next_card_id, "name": body["name"]})

    card_post = respx.post(f"{base}/api/card").mock(side_effect=_create_card)
    respx.post(f"{base}/api/dashboard").mock(return_value=httpx.Response(200, json={"id": 30}))
    respx.get(f"{base}/api/dashboard/30").mock(
        return_value=httpx.Response(200, json={"id": 30, "dashcards": []})
    )
    dash_put = respx.put(f"{base}/api/dashboard/30").mock(
        return_value=httpx.Response(200, json={"id": 30})
    )
    query_routes = [
        respx.post(f"{base}/api/card/{cid}/query").mock(
            return_value=httpx.Response(
                200, json={"status": "completed", "data": {"rows": [[1], [2]]}}
            )
        )
        for cid in range(101, 106)
    ]

    with httpx.Client(base_url=base) as client:
        res, counts = MetabaseBootstrapper(_make_config(), client=client).run(verify_queries=True)

    assert setup_route.call_count == 1
    assert db_post.call_count == 1
    assert card_post.call_count == 5
    assert dash_put.call_count == 1
    dash_payload: dict[str, Any] = json.loads(dash_put.calls[0].request.content.decode("utf-8"))
    assert len(dash_payload["dashcards"]) == 5
    assert [dc["id"] for dc in dash_payload["dashcards"]] == [-1, -2, -3, -4, -5]
    assert res.setup_performed is True
    assert res.database_id == 10
    assert res.collection_id == 20
    assert res.dashboard_id == 30
    assert all(r.call_count == 1 for r in query_routes)
    assert all(v == 2 for v in counts.values())


@respx.mock
def test_metabase_bootstrap_rerun_is_idempotent() -> None:
    base = "http://metabase.test:3000"
    queries = parse_dashboard_queries(Path("docs/metabase_dashboard_queries.sql"))
    titles = [t for t, _ in queries]

    respx.get(f"{base}/api/health").mock(return_value=httpx.Response(200, json={"status": "ok"}))
    respx.get(f"{base}/api/session/properties").mock(
        return_value=httpx.Response(200, json={"setup-token": None})
    )
    login_route = respx.post(f"{base}/api/session").mock(
        return_value=httpx.Response(200, json={"id": "sess-2"})
    )
    respx.get(f"{base}/api/database").mock(
        return_value=httpx.Response(
            200, json={"data": [{"id": 10, "name": "VN Market DW (gold_marts)"}]}
        )
    )
    db_put = respx.put(f"{base}/api/database/10").mock(
        return_value=httpx.Response(200, json={"id": 10})
    )
    respx.post(f"{base}/api/database/10/sync_schema").mock(
        return_value=httpx.Response(200, json={"status": "ok"})
    )
    respx.get(f"{base}/api/collection").mock(
        return_value=httpx.Response(
            200, json=[{"id": 20, "name": "VN30 Market Analytics", "archived": False}]
        )
    )
    existing_cards = [
        {"id": 200 + idx, "name": title, "model": "card"}
        for idx, title in enumerate(titles, start=1)
    ]
    respx.get(f"{base}/api/collection/20/items", params={"models": "card"}).mock(
        return_value=httpx.Response(200, json={"data": existing_cards})
    )
    card_puts = [
        respx.put(f"{base}/api/card/{200 + idx}").mock(
            return_value=httpx.Response(200, json={"id": 200 + idx})
        )
        for idx in range(1, 6)
    ]
    respx.get(f"{base}/api/collection/20/items", params={"models": "dashboard"}).mock(
        return_value=httpx.Response(
            200, json={"data": [{"id": 30, "name": "VN30 Market Overview", "model": "dashboard"}]}
        )
    )
    respx.get(f"{base}/api/dashboard/30").mock(
        return_value=httpx.Response(
            200,
            json={
                "id": 30,
                "dashcards": [{"id": 900 + idx, "card_id": 200 + idx} for idx in range(1, 6)],
            },
        )
    )
    dash_put = respx.put(f"{base}/api/dashboard/30").mock(
        return_value=httpx.Response(200, json={"id": 30})
    )

    with httpx.Client(base_url=base) as client:
        res, _ = MetabaseBootstrapper(_make_config(), client=client).run(verify_queries=False)

    assert login_route.call_count == 1
    assert db_put.call_count == 1
    assert all(r.call_count == 1 for r in card_puts)
    dash_payload = json.loads(dash_put.calls[0].request.content.decode("utf-8"))
    assert [dc["id"] for dc in dash_payload["dashcards"]] == [901, 902, 903, 904, 905]
    assert res.setup_performed is False
    assert res.dashboard_id == 30


@respx.mock
def test_metabase_verify_cards_raises_on_query_error() -> None:
    base = "http://metabase.test:3000"
    respx.post(f"{base}/api/card/55/query").mock(
        return_value=httpx.Response(200, json={"status": "failed", "error": "permission denied"})
    )
    with httpx.Client(base_url=base) as client:
        bs = MetabaseBootstrapper(_make_config(), client=client)
        with pytest.raises(RuntimeError, match="permission denied"):
            bs.verify_cards(client, {"X-Metabase-Session": "s"}, {"Broken Card": 55})
