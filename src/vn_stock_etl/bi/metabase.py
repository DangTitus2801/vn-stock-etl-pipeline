"""Idempotent Metabase REST API bootstrapper for VN30 gold_marts analytics."""

from __future__ import annotations

import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

_QUERY_HEADER_RE = re.compile(r"^--\s*(\d+)\.\s*(.+?)\s*$")


@dataclass(frozen=True)
class DashboardCardSpec:
    """Layout and chart specification for a Metabase dashboard card."""

    index: int
    title: str
    sql: str
    display: str
    visualization_settings: dict[str, Any]
    row: int
    col: int
    size_x: int
    size_y: int


@dataclass(frozen=True)
class MetabaseBootstrapResult:
    """Summary of provisioned Metabase resources."""

    metabase_url: str
    admin_email: str
    database_id: int
    collection_id: int
    dashboard_id: int
    dashboard_url: str
    card_ids: dict[str, int]
    setup_performed: bool


class MetabaseBootstrapConfig(BaseSettings):
    """Configuration for provisioning Metabase against read-only gold_marts."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    metabase_url: str = "http://127.0.0.1:3000"
    metabase_admin_email: str = "admin@vnstock.local"
    metabase_admin_password: SecretStr = SecretStr("VnStockAdmin123!")
    metabase_db_host: str = "postgres"
    metabase_db_port: int = Field(default=5432, ge=1)
    pg_database: str = "vn_market_dw"
    bi_reader_user: str = "bi_reader"
    bi_reader_password: SecretStr
    queries_path: Path = Path("docs/metabase_dashboard_queries.sql")
    database_name: str = "VN Market DW (gold_marts)"
    collection_name: str = "VN30 Market Analytics"
    dashboard_name: str = "VN30 Market Overview"
    health_timeout_seconds: float = Field(default=120.0, gt=0)


def parse_dashboard_queries(sql_path: Path) -> list[tuple[str, str]]:
    """Extract numbered SQL statements and titles from metabase_dashboard_queries.sql."""
    text = sql_path.read_text(encoding="utf-8")
    sections: list[tuple[str, list[str]]] = []
    current_title: str | None = None
    current_lines: list[str] = []

    for line in text.splitlines():
        match = _QUERY_HEADER_RE.match(line)
        if match:
            if current_title is not None:
                sections.append((current_title, current_lines))
            current_title = match.group(2).strip()
            current_lines = []
        elif current_title is not None:
            current_lines.append(line)

    if current_title is not None:
        sections.append((current_title, current_lines))

    parsed: list[tuple[str, str]] = []
    for title, lines in sections:
        sql = "\n".join(lines).strip().rstrip(";").strip()
        if not sql:
            raise ValueError(f"Empty SQL body for query {title!r} in {sql_path}")
        parsed.append((title, sql))

    if len(parsed) != 5:
        raise ValueError(f"Expected 5 numbered dashboard queries in {sql_path}, got {len(parsed)}")
    return parsed


def _build_card_specs(queries: list[tuple[str, str]]) -> list[DashboardCardSpec]:
    layouts: list[tuple[str, dict[str, Any], int, int, int, int]] = [
        ("table", {}, 0, 0, 24, 8),
        (
            "bar",
            {
                "graph.dimensions": ["icb_industry_name"],
                "graph.metrics": ["avg_daily_return_pct", "avg_excess_return_vs_vnindex_pct"],
            },
            8,
            0,
            12,
            7,
        ),
        (
            "line",
            {
                "graph.dimensions": ["trading_date", "symbol"],
                "graph.metrics": ["equity_rebased_100"],
            },
            8,
            12,
            12,
            7,
        ),
        (
            "line",
            {
                "graph.dimensions": ["rate_date"],
                "graph.metrics": ["usd_vnd_rate", "eur_vnd_rate"],
            },
            15,
            0,
            12,
            7,
        ),
        ("table", {}, 15, 12, 12, 7),
    ]
    specs: list[DashboardCardSpec] = []
    for idx, ((title, sql), (display, viz, row, col, size_x, size_y)) in enumerate(
        zip(queries, layouts, strict=True), start=1
    ):
        specs.append(
            DashboardCardSpec(
                index=idx,
                title=title,
                sql=sql,
                display=display,
                visualization_settings=viz,
                row=row,
                col=col,
                size_x=size_x,
                size_y=size_y,
            )
        )
    return specs


def _unwrap_items(payload: object) -> list[dict[str, Any]]:
    if isinstance(payload, dict) and isinstance(payload.get("data"), list):
        return [item for item in payload["data"] if isinstance(item, dict)]
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    raise RuntimeError(f"Unexpected Metabase list payload shape: {type(payload).__name__}")


def _raise_with_body(resp: httpx.Response) -> None:
    if resp.is_error:
        raise RuntimeError(
            f"Metabase API error {resp.status_code} on {resp.request.method} "
            f"{resp.request.url}: {resp.text[:800]}"
        )


class MetabaseBootstrapper:
    """Idempotently configures Metabase DB connection, saved questions, and dashboard."""

    def __init__(
        self,
        config: MetabaseBootstrapConfig,
        *,
        client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._cfg = config
        self._external_client = client
        self._sleep = sleep_fn

    def _client(self) -> tuple[httpx.Client, bool]:
        if self._external_client is not None:
            return self._external_client, False
        base_url = self._cfg.metabase_url.rstrip("/")
        return httpx.Client(base_url=base_url, timeout=30.0), True

    def wait_until_healthy(self, client: httpx.Client) -> None:
        """Poll GET /api/health until Metabase responds with status ok."""
        deadline = time.monotonic() + self._cfg.health_timeout_seconds
        last_err: str = "no response"
        while True:
            try:
                resp = client.get("/api/health")
                if resp.status_code == 200 and resp.json().get("status") == "ok":
                    return
                last_err = f"HTTP {resp.status_code}: {resp.text[:200]}"
            except (httpx.HTTPError, ValueError) as exc:
                last_err = str(exc)

            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Metabase at {self._cfg.metabase_url} not healthy within "
                    f"{self._cfg.health_timeout_seconds}s (last={last_err})"
                )
            self._sleep(2.0)

    def _authenticate(self, client: httpx.Client) -> tuple[dict[str, str], bool]:
        props_resp = client.get("/api/session/properties")
        _raise_with_body(props_resp)
        setup_token = props_resp.json().get("setup-token")

        if isinstance(setup_token, str) and setup_token.strip():
            setup_payload = {
                "token": setup_token,
                "user": {
                    "first_name": "VNStock",
                    "last_name": "Admin",
                    "email": self._cfg.metabase_admin_email,
                    "password": self._cfg.metabase_admin_password.get_secret_value(),
                    "site_name": self._cfg.collection_name,
                },
                "prefs": {
                    "site_name": self._cfg.collection_name,
                    "allow_tracking": False,
                },
                "invite": None,
            }
            resp = client.post("/api/setup", json=setup_payload)
            _raise_with_body(resp)
            session_id = str(resp.json()["id"])
            return {"X-Metabase-Session": session_id}, True

        login_resp = client.post(
            "/api/session",
            json={
                "username": self._cfg.metabase_admin_email,
                "password": self._cfg.metabase_admin_password.get_secret_value(),
            },
        )
        _raise_with_body(login_resp)
        session_id = str(login_resp.json()["id"])
        return {"X-Metabase-Session": session_id}, False

    def _ensure_database(self, client: httpx.Client, headers: dict[str, str]) -> int:
        list_resp = client.get("/api/database", headers=headers)
        _raise_with_body(list_resp)
        databases = _unwrap_items(list_resp.json())
        existing = next(
            (db for db in databases if db.get("name") == self._cfg.database_name),
            None,
        )
        payload = {
            "engine": "postgres",
            "name": self._cfg.database_name,
            "is_full_sync": True,
            "details": {
                "host": self._cfg.metabase_db_host,
                "port": self._cfg.metabase_db_port,
                "dbname": self._cfg.pg_database,
                "user": self._cfg.bi_reader_user,
                "password": self._cfg.bi_reader_password.get_secret_value(),
                "ssl": False,
                "schema-filters-type": "inclusion",
                "schema-filters-patterns": "gold_marts",
                "tunnel-enabled": False,
            },
        }
        if existing is not None:
            db_id = int(existing["id"])
            resp = client.put(f"/api/database/{db_id}", json=payload, headers=headers)
            _raise_with_body(resp)
        else:
            resp = client.post("/api/database", json=payload, headers=headers)
            _raise_with_body(resp)
            db_id = int(resp.json()["id"])

        sync_resp = client.post(f"/api/database/{db_id}/sync_schema", headers=headers)
        _raise_with_body(sync_resp)
        return db_id

    def _ensure_collection(self, client: httpx.Client, headers: dict[str, str]) -> int:
        resp = client.get("/api/collection", headers=headers)
        _raise_with_body(resp)
        collections = _unwrap_items(resp.json())
        existing = next(
            (
                c
                for c in collections
                if c.get("name") == self._cfg.collection_name and not c.get("archived", False)
            ),
            None,
        )
        if existing is not None:
            return int(existing["id"])

        create_resp = client.post(
            "/api/collection",
            json={
                "name": self._cfg.collection_name,
                "description": "VN30 Gold marts analytics provisioned by vn-stock-etl",
            },
            headers=headers,
        )
        _raise_with_body(create_resp)
        return int(create_resp.json()["id"])

    def _ensure_cards(
        self,
        client: httpx.Client,
        headers: dict[str, str],
        *,
        db_id: int,
        collection_id: int,
        specs: list[DashboardCardSpec],
    ) -> dict[str, int]:
        items_resp = client.get(
            f"/api/collection/{collection_id}/items",
            params={"models": "card"},
            headers=headers,
        )
        _raise_with_body(items_resp)
        existing_by_name = {
            str(item["name"]): int(item["id"])
            for item in _unwrap_items(items_resp.json())
            if item.get("model") in (None, "card") and "name" in item and "id" in item
        }

        card_ids: dict[str, int] = {}
        for spec in specs:
            body = {
                "name": spec.title,
                "collection_id": collection_id,
                "display": spec.display,
                "visualization_settings": spec.visualization_settings,
                "dataset_query": {
                    "type": "native",
                    "native": {"query": spec.sql},
                    "database": db_id,
                },
            }
            if spec.title in existing_by_name:
                cid = existing_by_name[spec.title]
                resp = client.put(f"/api/card/{cid}", json=body, headers=headers)
                _raise_with_body(resp)
                card_ids[spec.title] = cid
            else:
                resp = client.post("/api/card", json=body, headers=headers)
                _raise_with_body(resp)
                card_ids[spec.title] = int(resp.json()["id"])
        return card_ids

    def _ensure_dashboard(
        self,
        client: httpx.Client,
        headers: dict[str, str],
        *,
        collection_id: int,
        specs: list[DashboardCardSpec],
        card_ids: dict[str, int],
    ) -> int:
        items_resp = client.get(
            f"/api/collection/{collection_id}/items",
            params={"models": "dashboard"},
            headers=headers,
        )
        _raise_with_body(items_resp)
        existing_dash = next(
            (
                item
                for item in _unwrap_items(items_resp.json())
                if item.get("name") == self._cfg.dashboard_name
            ),
            None,
        )
        if existing_dash is not None:
            dash_id = int(existing_dash["id"])
        else:
            create_resp = client.post(
                "/api/dashboard",
                json={
                    "name": self._cfg.dashboard_name,
                    "collection_id": collection_id,
                    "description": "Auto-provisioned VN30 equity, sector, and FX BI overview.",
                },
                headers=headers,
            )
            _raise_with_body(create_resp)
            dash_id = int(create_resp.json()["id"])

        dash_resp = client.get(f"/api/dashboard/{dash_id}", headers=headers)
        _raise_with_body(dash_resp)
        dash_json = dash_resp.json()
        raw_cards = dash_json.get("dashcards") or dash_json.get("ordered_cards") or []
        existing_dashcards = {
            int(dc["card_id"]): int(dc["id"])
            for dc in raw_cards
            if isinstance(dc, dict) and dc.get("card_id") is not None and dc.get("id") is not None
        }

        dashcards_payload: list[dict[str, Any]] = []
        for spec in specs:
            cid = card_ids[spec.title]
            dc_id = existing_dashcards.get(cid, -spec.index)
            dashcards_payload.append(
                {
                    "id": dc_id,
                    "card_id": cid,
                    "row": spec.row,
                    "col": spec.col,
                    "size_x": spec.size_x,
                    "size_y": spec.size_y,
                    "parameter_mappings": [],
                    "visualization_settings": {},
                }
            )

        update_resp = client.put(
            f"/api/dashboard/{dash_id}",
            json={"dashcards": dashcards_payload},
            headers=headers,
        )
        _raise_with_body(update_resp)
        return dash_id

    def verify_cards(
        self,
        client: httpx.Client,
        headers: dict[str, str],
        card_ids: dict[str, int],
    ) -> dict[str, int]:
        """Execute every saved card via Metabase query API and return row counts."""
        row_counts: dict[str, int] = {}
        for title, cid in card_ids.items():
            resp = client.post(f"/api/card/{cid}/query", json={}, headers=headers)
            _raise_with_body(resp)
            body = resp.json()
            status = body.get("status")
            if status != "completed" or body.get("error"):
                raise RuntimeError(
                    f"Metabase query failed for card {title!r} (id={cid}): "
                    f"status={status!r}, error={body.get('error')!r}"
                )
            rows = body.get("data", {}).get("rows", [])
            row_counts[title] = len(rows) if isinstance(rows, list) else 0
        return row_counts

    def run(
        self,
        *,
        verify_queries: bool = False,
    ) -> tuple[MetabaseBootstrapResult, dict[str, int]]:
        """Provision Metabase idempotently and optionally execute all saved queries."""
        queries = parse_dashboard_queries(self._cfg.queries_path)
        specs = _build_card_specs(queries)
        client, should_close = self._client()
        try:
            self.wait_until_healthy(client)
            headers, setup_performed = self._authenticate(client)
            db_id = self._ensure_database(client, headers)
            collection_id = self._ensure_collection(client, headers)
            card_ids = self._ensure_cards(
                client,
                headers,
                db_id=db_id,
                collection_id=collection_id,
                specs=specs,
            )
            dash_id = self._ensure_dashboard(
                client,
                headers,
                collection_id=collection_id,
                specs=specs,
                card_ids=card_ids,
            )
            query_counts = self.verify_cards(client, headers, card_ids) if verify_queries else {}
            base = self._cfg.metabase_url.rstrip("/")
            result = MetabaseBootstrapResult(
                metabase_url=base,
                admin_email=self._cfg.metabase_admin_email,
                database_id=db_id,
                collection_id=collection_id,
                dashboard_id=dash_id,
                dashboard_url=f"{base}/dashboard/{dash_id}",
                card_ids=card_ids,
                setup_performed=setup_performed,
            )
            return result, query_counts
        finally:
            if should_close:
                client.close()
