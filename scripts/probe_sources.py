"""Probe public market APIs to empirically verify Task 0 source contracts (§12A).

Uses Python 3.12 standard library only so it can run standalone before project
dependencies are installed.
"""

from __future__ import annotations

import argparse
import collections
import datetime as dt
import json
import pathlib
import time
import urllib.error
import urllib.parse
import urllib.request
import zoneinfo
from typing import Any

USER_AGENT = "Mozilla/5.0 (compatible; vn-stock-etl-probe/0.1)"
PACING_SECONDS = 0.25

TZ_ICT = zoneinfo.ZoneInfo("Asia/Ho_Chi_Minh")
TZ_LONDON = zoneinfo.ZoneInfo("Europe/London")

WARMUP_START_DATE = dt.date(2022, 9, 7)  # 2023-12-01 - 450 days
FX_BUFFER_START_DATE = dt.date(2022, 8, 25)
PROBE_END_DATE = dt.date(2026, 12, 3)

DNSE_EQUITIES = ("FPT", "VCB", "HPG")
YAHOO_FX_PAIRS = ("USDVND=X", "EURVND=X", "JPY=X")
SIMPLIZE_TICKERS = ("FPT", "VCB", "HPG", "VNM", "TCB", "VIC", "MWG", "MBB", "SSI", "VHM")
SIMPLIZE_CONTRACT_FIELDS = (
    "ticker",
    "nameVi",
    "nameEn",
    "stockExchange",
    "bcIndustryGroupCode",
    "bcEconomicSectorName",
    "industryActivity",
    "bcIndustryGroupType",
)


def fetch_json(
    url: str,
    stats: list[dict[str, Any]],
    max_attempts: int = 4,
) -> dict[str, Any]:
    """Fetch JSON with polite pacing, Retry-After support, and call telemetry."""
    last_err: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        time.sleep(PACING_SECONDS)
        req = urllib.request.Request(
            url,
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        )
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read().decode("utf-8")
                latency_ms = round((time.perf_counter() - t0) * 1000, 1)
                stats.append(
                    {
                        "url": url,
                        "status": resp.status,
                        "latency_ms": latency_ms,
                        "attempt": attempt,
                        "retry_after": resp.headers.get("Retry-After"),
                    }
                )
                return dict(json.loads(raw))
        except urllib.error.HTTPError as exc:
            latency_ms = round((time.perf_counter() - t0) * 1000, 1)
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            stats.append(
                {
                    "url": url,
                    "status": exc.code,
                    "latency_ms": latency_ms,
                    "attempt": attempt,
                    "retry_after": retry_after,
                }
            )
            last_err = exc
            if exc.code in (429, 500, 502, 503, 504) and attempt < max_attempts:
                wait_s = (
                    float(retry_after) if retry_after and retry_after.isdigit() else 2.0**attempt
                )
                time.sleep(min(wait_s, 15.0))
                continue
            raise
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
            latency_ms = round((time.perf_counter() - t0) * 1000, 1)
            stats.append(
                {
                    "url": url,
                    "status": "ERR",
                    "error": str(exc),
                    "latency_ms": latency_ms,
                    "attempt": attempt,
                    "retry_after": None,
                }
            )
            last_err = exc
            if attempt < max_attempts:
                time.sleep(2.0**attempt)
                continue
            raise
    raise RuntimeError(f"Exhausted retries for {url}: {last_err}")


def to_epoch(d: dt.date, tz: zoneinfo.ZoneInfo, hour: int = 0) -> int:
    return int(dt.datetime(d.year, d.month, d.day, hour, 0, 0, tzinfo=tz).timestamp())


def epoch_to_dt(ts: int, tz: zoneinfo.ZoneInfo) -> dt.datetime:
    return dt.datetime.fromtimestamp(ts, tz=dt.UTC).astimezone(tz)


def dnse_url(kind: str, symbol: str, start_date: dt.date, end_date: dt.date) -> str:
    frm = to_epoch(start_date, TZ_ICT, 0)
    to = to_epoch(end_date, TZ_ICT, 23) + 3599
    params = urllib.parse.urlencode({"from": frm, "to": to, "symbol": symbol, "resolution": "1D"})
    return f"https://services.entrade.com.vn/chart-api/v2/ohlcs/{kind}?{params}"


def yahoo_url(symbol: str, start_date: dt.date, end_date: dt.date, events: str = "") -> str:
    p1 = to_epoch(start_date, dt.UTC, 0)
    p2 = to_epoch(end_date + dt.timedelta(days=1), dt.UTC, 0)
    q: dict[str, Any] = {"period1": p1, "period2": p2, "interval": "1d"}
    if events:
        q["events"] = events
    params = urllib.parse.urlencode(q)
    return (
        f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(symbol)}?{params}"
    )


def simplize_url(ticker: str) -> str:
    return f"https://api2.simplize.vn/api/company/summary/{ticker}"


def probe_dnse(stats: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    results: dict[str, Any] = {}
    raw_payloads: dict[str, dict[str, Any]] = {}

    queries: list[tuple[str, str]] = [("stock", s) for s in DNSE_EQUITIES] + [("index", "VNINDEX")]
    for kind, sym in queries:
        payload = fetch_json(dnse_url(kind, sym, WARMUP_START_DATE, PROBE_END_DATE), stats)
        raw_payloads[f"{kind}:{sym}"] = payload
        ts_list = payload.get("t", [])
        ict_dts = [epoch_to_dt(t, TZ_ICT) for t in ts_list]
        time_of_day_counts = collections.Counter(d.strftime("%H:%M:%S") for d in ict_dts)
        closes = payload.get("c", [])
        vols = payload.get("v", [])
        results[sym] = {
            "kind": kind,
            "keys": sorted(payload.keys()),
            "count": len(ts_list),
            "nextTime": payload.get("nextTime"),
            "first_date_ict": ict_dts[0].date().isoformat() if ict_dts else None,
            "last_date_ict": ict_dts[-1].date().isoformat() if ict_dts else None,
            "ict_times": dict(time_of_day_counts),
            "min_close_raw": min(closes) if closes else None,
            "max_close_raw": max(closes) if closes else None,
            "zero_volume_days": sum(1 for v in vols if v == 0),
            "trading_dates": [d.date() for d in ict_dts],
        }
    return results, raw_payloads


def probe_split_volumes(
    dnse_payloads: dict[str, dict[str, Any]],
    stats: list[dict[str, Any]],
) -> dict[str, Any]:
    """Compare DNSE volume & close against Yahoo Finance .VN around real split events."""
    comparisons: dict[str, Any] = {}
    for sym in DNSE_EQUITIES:
        y_payload = fetch_json(
            yahoo_url(f"{sym}.VN", WARMUP_START_DATE, PROBE_END_DATE, events="div,split"),
            stats,
        )
        res = y_payload["chart"]["result"][0]
        y_ts = res.get("timestamp", [])
        quote = res["indicators"]["quote"][0]
        adj_list = res["indicators"].get("adjclose", [{}])[0].get("adjclose", [])
        y_by_date: dict[dt.date, dict[str, Any]] = {}
        for idx, t in enumerate(y_ts):
            d = epoch_to_dt(t, TZ_ICT).date()
            y_by_date[d] = {
                "close": quote["close"][idx],
                "volume": quote["volume"][idx],
                "adjclose": adj_list[idx] if idx < len(adj_list) else None,
            }

        d_raw = dnse_payloads[f"stock:{sym}"]
        d_by_date: dict[dt.date, dict[str, Any]] = {}
        for idx, t in enumerate(d_raw.get("t", [])):
            d = epoch_to_dt(t, TZ_ICT).date()
            d_by_date[d] = {
                "close_vnd": round(d_raw["c"][idx] * 1000.0, 2),
                "volume": d_raw["v"][idx],
            }

        events = res.get("events", {})
        splits = []
        for k, ev in sorted(events.get("splits", {}).items()):
            ev_date = epoch_to_dt(int(k), TZ_ICT).date()
            splits.append(
                {
                    "date": ev_date.isoformat(),
                    "numerator": ev.get("numerator"),
                    "denominator": ev.get("denominator"),
                    "splitRatio": ev.get("splitRatio"),
                }
            )

        # Pick 2 pre-2024 dates, split-window dates, and 2 recent common dates
        common_dates = sorted(
            d
            for d in (set(y_by_date) & set(d_by_date))
            if y_by_date[d]["close"] is not None and y_by_date[d]["volume"] is not None
        )
        sample_dates: list[dt.date] = []
        if common_dates:
            sample_dates.extend(common_dates[:2])
            for sp in splits:
                sp_d = dt.date.fromisoformat(sp["date"])
                near = [d for d in common_dates if abs((d - sp_d).days) <= 5]
                sample_dates.extend(near[:4])
            sample_dates.extend(common_dates[-2:])
        # Deduplicate while preserving chronological order
        seen: set[dt.date] = set()
        ordered_dates = [d for d in sample_dates if not (d in seen or seen.add(d))]

        rows = []
        vol_ratios = []
        for d in common_dates:
            yv = y_by_date[d]["volume"]
            dv = d_by_date[d]["volume"]
            if yv and dv:
                vol_ratios.append((d, dv / yv))

        for d in ordered_dates:
            yv = y_by_date[d]["volume"]
            dv = d_by_date[d]["volume"]
            yc = y_by_date[d]["close"]
            ya = y_by_date[d]["adjclose"]
            dc = d_by_date[d]["close_vnd"]
            rows.append(
                {
                    "date": d.isoformat(),
                    "dnse_close_vnd": dc,
                    "yahoo_close_vnd": round(yc, 2) if yc is not None else None,
                    "yahoo_adjclose_vnd": round(ya, 2) if ya is not None else None,
                    "dnse_volume": dv,
                    "yahoo_volume": yv,
                    "vol_ratio_dnse_over_yahoo": round(dv / yv, 4) if yv else None,
                    "price_ratio_dnse_over_yahoo_close": round(dc / yc, 4) if yc else None,
                }
            )

        # Check early (2022/2023) vs recent (2026) volume ratios
        early_ratios = [r for d, r in vol_ratios if d < dt.date(2024, 1, 1)]
        recent_ratios = [r for d, r in vol_ratios if d >= dt.date(2026, 1, 1)]
        comparisons[sym] = {
            "yahoo_splits": splits,
            "yahoo_dividends_count": len(events.get("dividends", {})),
            "common_dates_count": len(common_dates),
            "early_vol_ratio_median": round(sorted(early_ratios)[len(early_ratios) // 2], 4)
            if early_ratios
            else None,
            "recent_vol_ratio_median": round(sorted(recent_ratios)[len(recent_ratios) // 2], 4)
            if recent_ratios
            else None,
            "samples": rows,
        }
    return comparisons


def compute_fx_staleness(
    trading_dates: list[dt.date],
    fx_series: dict[dt.date, float],
    same_day_18ict_cutoff: bool,
) -> dict[str, Any]:
    """Compute max staleness_days across trading dates >= 2023-12-01 (and full warmup)."""
    sorted_fx_dates = sorted(fx_series.keys())
    max_staleness_all = -1
    max_staleness_gold = -1
    max_gold_detail: dict[str, Any] | None = None
    null_gold_days: list[str] = []

    gold_start = dt.date(2023, 12, 1)
    for td in trading_dates:
        # At 18:00 ICT on day td, London is 11:00 GMT or 12:00 BST on calendar date td.
        # Closed London bars satisfy rate_date < td (strictly less) for same-day 18:00 ICT run,
        # or rate_date <= td for settled T+1 view.
        eligible = [
            rd for rd in sorted_fx_dates if (rd < td if same_day_18ict_cutoff else rd <= td)
        ]
        if not eligible:
            if td >= gold_start:
                null_gold_days.append(td.isoformat())
            continue
        src_date = eligible[-1]
        staleness = (td - src_date).days
        if staleness > max_staleness_all:
            max_staleness_all = staleness
        if td >= gold_start and staleness > max_staleness_gold:
            max_staleness_gold = staleness
            max_gold_detail = {
                "trading_date": td.isoformat(),
                "source_rate_date": src_date.isoformat(),
                "staleness_days": staleness,
            }
    return {
        "max_staleness_all_days": max_staleness_all,
        "max_staleness_gold_days": max_staleness_gold,
        "max_gold_detail": max_gold_detail,
        "null_gold_days": null_gold_days,
    }


def probe_yahoo_fx(
    vnindex_trading_dates: list[dt.date],
    stats: list[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, dict[str, Any]], dict[str, dict[dt.date, float]]]:
    results: dict[str, Any] = {}
    raw_payloads: dict[str, dict[str, Any]] = {}
    series_by_pair: dict[str, dict[dt.date, float]] = {}

    for pair in YAHOO_FX_PAIRS:
        payload = fetch_json(yahoo_url(pair, FX_BUFFER_START_DATE, PROBE_END_DATE), stats)
        raw_payloads[pair] = payload
        res = payload["chart"]["result"][0]
        meta = res["meta"]
        ts_list = res.get("timestamp", [])
        closes = res["indicators"]["quote"][0].get("close", [])

        weekday_counts: collections.Counter[str] = collections.Counter()
        utc_hours: collections.Counter[int] = collections.Counter()
        london_dates_valid: dict[dt.date, float] = {}
        null_closes = 0

        for idx, t in enumerate(ts_list):
            dt_utc = dt.datetime.fromtimestamp(t, tz=dt.UTC)
            dt_lon = dt_utc.astimezone(TZ_LONDON)
            weekday_counts[dt_lon.strftime("%a")] += 1
            utc_hours[dt_utc.hour] += 1
            c = closes[idx] if idx < len(closes) else None
            if c is None:
                null_closes += 1
            else:
                london_dates_valid[dt_lon.date()] = float(c)

        series_by_pair[pair] = london_dates_valid
        vals = list(london_dates_valid.values())
        results[pair] = {
            "meta_timezone": meta.get("timezone"),
            "meta_exchangeTimezoneName": meta.get("exchangeTimezoneName"),
            "meta_currency": meta.get("currency"),
            "total_timestamps": len(ts_list),
            "valid_non_null_bars": len(london_dates_valid),
            "null_close_bars": null_closes,
            "first_london_date": min(london_dates_valid).isoformat()
            if london_dates_valid
            else None,
            "last_london_date": max(london_dates_valid).isoformat() if london_dates_valid else None,
            "london_weekday_counts": dict(weekday_counts),
            "utc_hours": dict(utc_hours),
            "min_close": round(min(vals), 4) if vals else None,
            "max_close": round(max(vals), 4) if vals else None,
            "staleness_settled_t_plus_1": compute_fx_staleness(
                vnindex_trading_dates, london_dates_valid, same_day_18ict_cutoff=False
            ),
            "staleness_18ict_same_day": compute_fx_staleness(
                vnindex_trading_dates, london_dates_valid, same_day_18ict_cutoff=True
            ),
        }

    # Check derived JPY/VND = (USD/VND) / (USD/JPY) staleness (GREATEST of both legs)
    usd_vnd = series_by_pair["USDVND=X"]
    usd_jpy = series_by_pair["JPY=X"]
    common_jpy_dates = sorted(set(usd_vnd) & set(usd_jpy))
    derived_jpy = {d: usd_vnd[d] / usd_jpy[d] for d in common_jpy_dates if usd_jpy[d] > 0}
    results["DERIVED_JPYVND"] = {
        "common_dates_count": len(derived_jpy),
        "min_derived_rate": round(min(derived_jpy.values()), 4) if derived_jpy else None,
        "max_derived_rate": round(max(derived_jpy.values()), 4) if derived_jpy else None,
        "staleness_settled_t_plus_1": compute_fx_staleness(
            vnindex_trading_dates, derived_jpy, same_day_18ict_cutoff=False
        ),
        "staleness_18ict_same_day": compute_fx_staleness(
            vnindex_trading_dates, derived_jpy, same_day_18ict_cutoff=True
        ),
    }

    return results, raw_payloads, series_by_pair


def probe_simplize(stats: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    per_ticker: dict[str, Any] = {}
    raw_payloads: dict[str, dict[str, Any]] = {}
    key_sets: list[frozenset[str]] = []
    null_counts: collections.Counter[str] = collections.Counter()

    for ticker in SIMPLIZE_TICKERS:
        payload = fetch_json(simplize_url(ticker), stats)
        raw_payloads[ticker] = payload
        data = payload.get("data", {})
        key_sets.append(frozenset(data.keys()))
        extracted = {}
        for field in SIMPLIZE_CONTRACT_FIELDS:
            val = data.get(field)
            if val is None or (isinstance(val, str) and not val.strip()):
                null_counts[field] += 1
            extracted[field] = val
        per_ticker[ticker] = extracted

    common_keys = set.intersection(*(set(ks) for ks in key_sets)) if key_sets else set()
    union_keys = set.union(*(set(ks) for ks in key_sets)) if key_sets else set()
    summary = {
        "tickers_probed": len(SIMPLIZE_TICKERS),
        "all_have_identical_keys": len(set(key_sets)) == 1,
        "key_diff_across_tickers": sorted(union_keys - common_keys),
        "contract_fields_null_or_empty_counts": {
            f: null_counts[f] for f in SIMPLIZE_CONTRACT_FIELDS
        },
        "samples": per_ticker,
    }
    return summary, raw_payloads


def trim_dnse_payload(payload: dict[str, Any], count: int = 8) -> dict[str, Any]:
    """Keep first 4 and last 4 bars so fixtures stay compact while covering ranges."""
    ts = payload.get("t", [])
    if len(ts) <= count:
        return payload
    half = count // 2
    idx = list(range(half)) + list(range(len(ts) - half, len(ts)))
    trimmed: dict[str, Any] = {}
    for k, v in payload.items():
        if isinstance(v, list) and len(v) == len(ts):
            trimmed[k] = [v[i] for i in idx]
        else:
            trimmed[k] = v
    return trimmed


def trim_yahoo_fx_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Keep winter GMT + summer BST + recent bars (8 bars total) for timezone/unit tests."""
    res = payload["chart"]["result"][0]
    ts = res.get("timestamp", [])
    quote = res["indicators"]["quote"][0]

    # Pick bars covering Jan (GMT), Jul (BST), and latest 4 bars
    selected_idx: list[int] = []
    jan_picked = 0
    jul_picked = 0
    for i, t in enumerate(ts):
        d = dt.datetime.fromtimestamp(t, tz=dt.UTC).astimezone(TZ_LONDON)
        if d.year == 2024 and d.month == 1 and jan_picked < 2:
            selected_idx.append(i)
            jan_picked += 1
        elif d.year == 2024 and d.month == 7 and jul_picked < 2:
            selected_idx.append(i)
            jul_picked += 1
    for i in range(max(0, len(ts) - 4), len(ts)):
        if i not in selected_idx:
            selected_idx.append(i)

    trimmed_quote = {
        k: [v[i] for i in selected_idx] if isinstance(v, list) and len(v) == len(ts) else v
        for k, v in quote.items()
    }
    trimmed_res = {
        "meta": res["meta"],
        "timestamp": [ts[i] for i in selected_idx],
        "indicators": {"quote": [trimmed_quote]},
    }
    return {"chart": {"result": [trimmed_res], "error": None}}


def trim_simplize_payload(payload: dict[str, Any]) -> dict[str, Any]:
    data = payload.get("data", {})
    keep = {
        k: data.get(k)
        for k in (
            "id",
            "ticker",
            "nameVi",
            "nameEn",
            "name",
            "stockExchange",
            "bcIndustryGroupId",
            "bcIndustryGroupCode",
            "bcIndustryGroupType",
            "bcEconomicSectorId",
            "bcEconomicSectorName",
            "industryActivity",
            "outstandingSharesValue",
        )
    }
    return {"status": payload.get("status"), "message": payload.get("message"), "data": keep}


def write_fixtures(
    fixtures_dir: pathlib.Path,
    dnse_payloads: dict[str, dict[str, Any]],
    yahoo_payloads: dict[str, dict[str, Any]],
    simplize_payloads: dict[str, dict[str, Any]],
) -> list[str]:
    fixtures_dir.mkdir(parents=True, exist_ok=True)
    files_map: dict[str, dict[str, Any]] = {
        "dnse_stock_fpt_sample.json": trim_dnse_payload(dnse_payloads["stock:FPT"]),
        "dnse_index_vnindex_sample.json": trim_dnse_payload(dnse_payloads["index:VNINDEX"]),
        "yahoo_fx_usdvnd_sample.json": trim_yahoo_fx_payload(yahoo_payloads["USDVND=X"]),
        "yahoo_fx_eurvnd_sample.json": trim_yahoo_fx_payload(yahoo_payloads["EURVND=X"]),
        "yahoo_fx_usdjpy_sample.json": trim_yahoo_fx_payload(yahoo_payloads["JPY=X"]),
        "simplize_company_fpt_sample.json": trim_simplize_payload(simplize_payloads["FPT"]),
        "simplize_company_vcb_sample.json": trim_simplize_payload(simplize_payloads["VCB"]),
    }
    written: list[str] = []
    for fname, content in files_map.items():
        path = fixtures_dir / fname
        path.write_text(json.dumps(content, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        written.append(str(path))
    return written


def main() -> None:
    parser = argparse.ArgumentParser(description="Probe public market APIs for vn-stock-etl.")
    parser.add_argument(
        "--write-fixtures",
        action="store_true",
        help="Write trimmed JSON samples into tests/fixtures/http/.",
    )
    args = parser.parse_args()

    stats: list[dict[str, Any]] = []
    dnse_summary, dnse_raw = probe_dnse(stats)
    vnindex_dates: list[dt.date] = dnse_summary["VNINDEX"]["trading_dates"]

    # Strip trading_dates before JSON serialization
    dnse_print = {
        k: {kk: vv for kk, vv in v.items() if kk != "trading_dates"}
        for k, v in dnse_summary.items()
    }
    split_summary = probe_split_volumes(dnse_raw, stats)
    fx_summary, fx_raw, _ = probe_yahoo_fx(vnindex_dates, stats)
    simplize_summary, simplize_raw = probe_simplize(stats)

    written_fixtures: list[str] = []
    if args.write_fixtures:
        repo_root = pathlib.Path(__file__).resolve().parents[1]
        written_fixtures = write_fixtures(
            repo_root / "tests" / "fixtures" / "http",
            dnse_raw,
            fx_raw,
            simplize_raw,
        )

    http_429 = [s for s in stats if s["status"] == 429]
    http_err = [s for s in stats if s["status"] != 200]
    latencies = [s["latency_ms"] for s in stats if isinstance(s.get("latency_ms"), (int, float))]

    report = {
        "probed_at_utc": dt.datetime.now(dt.UTC).isoformat(),
        "probed_at_ict": dt.datetime.now(TZ_ICT).isoformat(),
        "query_window": {
            "warmup_start_date": WARMUP_START_DATE.isoformat(),
            "fx_buffer_start_date": FX_BUFFER_START_DATE.isoformat(),
            "end_date": PROBE_END_DATE.isoformat(),
        },
        "dnse": dnse_print,
        "split_volume_comparison": split_summary,
        "yahoo_fx": fx_summary,
        "simplize": simplize_summary,
        "http_telemetry": {
            "total_calls": len(stats),
            "http_200_count": sum(1 for s in stats if s["status"] == 200),
            "http_429_count": len(http_429),
            "non_200_calls": http_err,
            "min_latency_ms": min(latencies) if latencies else None,
            "max_latency_ms": max(latencies) if latencies else None,
            "avg_latency_ms": round(sum(latencies) / len(latencies), 1) if latencies else None,
        },
        "fixtures_written": written_fixtures,
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
