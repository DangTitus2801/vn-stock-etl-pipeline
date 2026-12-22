"""Typed configuration for the Vietnam equity and FX ELT pipeline."""

from __future__ import annotations

import csv
import datetime as dt
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal
from urllib.parse import quote

from psycopg.conninfo import conninfo_to_dict
from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Every ticker that has been a VN30 member since the August 2023 review.
DEFAULT_VN30_SYMBOLS: tuple[str, ...] = (
    "ACB",
    "BCM",
    "BID",
    "BSR",
    "BVH",
    "CTG",
    "DGC",
    "FPT",
    "GAS",
    "GVR",
    "HDB",
    "HPG",
    "LPB",
    "MBB",
    "MCH",
    "MSN",
    "MWG",
    "PLX",
    "POW",
    "SAB",
    "SHB",
    "SSB",
    "SSI",
    "STB",
    "TCB",
    "TCX",
    "TPB",
    "VCB",
    "VHM",
    "VIB",
    "VIC",
    "VJC",
    "VNM",
    "VPB",
    "VPL",
    "VRE",
)


def _reveal(value: Any) -> str:
    return value.get_secret_value() if isinstance(value, SecretStr) else str(value)


def _load_symbols_from_seed(seed_path: Path) -> tuple[str, ...] | None:
    if not seed_path.is_file():
        return None
    symbols: list[str] = []
    with seed_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            sym = (row.get("symbol") or "").strip().upper()
            if sym:
                symbols.append(sym)
    return tuple(symbols) if symbols else None


class PipelineSettings(BaseSettings):
    """Runtime settings validated from environment variables or .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
    )

    data_source_mode: Literal["live", "fixture"] = "live"
    history_start_date: dt.date = dt.date(2023, 12, 1)
    warmup_days: int = Field(default=450, gt=0)
    vn30_seed_path: Path = Path("dbt_vn_stock/seeds/vn30_constituents.csv")
    vn30_symbols: tuple[str, ...] = ()
    fx_pairs: tuple[str, ...] = ("USDVND=X", "EURVND=X", "JPY=X")
    min_equity_coverage: int = Field(default=32, ge=1)
    max_fx_staleness_days: int = Field(default=5, ge=1)
    revision_rel_tol: Decimal = Decimal("0.002")
    revision_abs_tol_vnd: Decimal = Decimal("20")

    s3_endpoint_url: str = "http://127.0.0.1:8333"
    s3_bucket: str = "vn-market-lake"
    s3_access_key: SecretStr
    s3_secret_key: SecretStr

    pg_host: str = "127.0.0.1"
    pg_port: int = 5432
    pg_database: str = "vn_market_dw"
    pg_user: str = "etl_writer"
    etl_writer_password: SecretStr | None = None
    pg_dsn: SecretStr

    @model_validator(mode="before")
    @classmethod
    def _compose_pg_dsn(cls, data: Any) -> Any:
        """Build ``pg_dsn`` from the PG_* parts unless an explicit PG_DSN is supplied."""
        if not isinstance(data, dict) or data.get("pg_dsn"):
            return data
        password = data.get("etl_writer_password")
        if not password or not _reveal(password):
            raise ValueError("set PG_DSN, or ETL_WRITER_PASSWORD plus the PG_* variables")
        host = data.get("pg_host") or cls.model_fields["pg_host"].default
        port = data.get("pg_port") or cls.model_fields["pg_port"].default
        database = data.get("pg_database") or cls.model_fields["pg_database"].default
        user = data.get("pg_user") or cls.model_fields["pg_user"].default
        credentials = f"{quote(str(user), safe='')}:{quote(_reveal(password), safe='')}"
        dsn = f"postgresql://{credentials}@{host}:{port}/{database}"
        return {**data, "pg_dsn": dsn}

    @model_validator(mode="after")
    def _populate_vn30_symbols(self) -> PipelineSettings:
        if not self.vn30_symbols:
            from_seed = _load_symbols_from_seed(self.vn30_seed_path)
            self.vn30_symbols = from_seed if from_seed is not None else DEFAULT_VN30_SYMBOLS
        return self

    @property
    def dbt_env(self) -> dict[str, str]:
        """Connection variables for profiles.yml, so dbt always targets the pg_dsn database."""
        parts = conninfo_to_dict(self.pg_dsn.get_secret_value())
        return {
            "PG_HOST": str(parts.get("host") or self.pg_host),
            "PG_PORT": str(parts.get("port") or self.pg_port),
            "PG_DATABASE": str(parts.get("dbname") or self.pg_database),
            "PG_USER": str(parts.get("user") or self.pg_user),
            "ETL_WRITER_PASSWORD": str(parts.get("password") or ""),
        }

    @property
    def warmup_start_date(self) -> dt.date:
        """Earliest date ingested so SMA-200 and 52w metrics are populated from day one."""
        return self.history_start_date - dt.timedelta(days=self.warmup_days)
