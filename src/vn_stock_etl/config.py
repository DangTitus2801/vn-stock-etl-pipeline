"""Typed configuration for the Vietnam equity and FX ELT pipeline."""

from __future__ import annotations

import csv
import datetime as dt
from decimal import Decimal
from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_VN30_SYMBOLS: tuple[str, ...] = (
    "ACB",
    "BCM",
    "BID",
    "BVH",
    "CTG",
    "FPT",
    "GAS",
    "GVR",
    "HDB",
    "HPG",
    "MBB",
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
    "TPB",
    "VCB",
    "VHM",
    "VIB",
    "VIC",
    "VJC",
    "VNM",
    "VPB",
    "VRE",
)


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
    )

    data_source_mode: Literal["live", "fixture"] = "live"
    history_start_date: dt.date = dt.date(2023, 12, 1)
    warmup_days: int = Field(default=450, gt=0)
    vn30_seed_path: Path = Path("dbt_vn_stock/seeds/vn30_constituents.csv")
    vn30_symbols: tuple[str, ...] = ()
    fx_pairs: tuple[str, ...] = ("USDVND=X", "EURVND=X", "JPY=X")
    min_equity_coverage: int = Field(default=27, ge=1)
    max_fx_staleness_days: int = Field(default=5, ge=1)
    revision_rel_tol: Decimal = Decimal("0.002")
    revision_abs_tol_vnd: Decimal = Decimal("20")

    s3_endpoint_url: str = "http://127.0.0.1:8333"
    s3_bucket: str = "vn-market-lake"
    s3_access_key: SecretStr
    s3_secret_key: SecretStr
    pg_dsn: SecretStr

    @model_validator(mode="after")
    def _populate_vn30_symbols(self) -> PipelineSettings:
        if not self.vn30_symbols:
            from_seed = _load_symbols_from_seed(self.vn30_seed_path)
            self.vn30_symbols = from_seed if from_seed is not None else DEFAULT_VN30_SYMBOLS
        return self

    @property
    def warmup_start_date(self) -> dt.date:
        """Earliest date ingested so SMA-200 and 52w metrics are populated from day one."""
        return self.history_start_date - dt.timedelta(days=self.warmup_days)
