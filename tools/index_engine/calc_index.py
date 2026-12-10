from __future__ import annotations

import argparse
import datetime as _dt
import math
import os
import sys
from pathlib import Path
from typing import Callable, Dict, List, Tuple

REPO_ROOT = Path(__file__).resolve().parents[2]
APP_ROOT = REPO_ROOT / "app"
for path in (REPO_ROOT, APP_ROOT):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

from tools.index_engine.env_loader import load_default_env
from index_engine.price_move_review import matching_review
from index_engine.data_quality import generate_weekdays
from index_engine.alert_state import should_send_alert_once_per_day
from index_engine.alerts import send_email
from index_engine.index_calc_v1 import (
    compute_holdings_at_rebalance,
    compute_levels,
    compute_stats,
)
from index_engine.run_log import finish_run, start_run
from index_engine import db_index_calc as db
from index_engine import db as engine_db
from index_engine import db_corporate_actions as db_ca
from index_engine.corporate_actions import (
    adjusted_basis_is_consistent,
    detect_split_candidate,
)


BASE_DATE = _dt.date(2025, 1, 2)
BASE_LEVEL = 1000.0
UNIVERSE_DEF = "top25_port_weight_gt0_latest_port_date_le_trade_date"
TRADING_DAY_FALLBACK_MAX_GAP_ENV = "SC_IDX_TRADING_DAY_FALLBACK_MAX_GAP"
DEFAULT_TRADING_DAY_FALLBACK_MAX_GAP = 3
MAX_ABS_CONSTITUENT_RETURN_ENV = "SC_IDX_MAX_ABS_CONSTITUENT_RETURN"
DEFAULT_MAX_ABS_CONSTITUENT_RETURN = 0.20
REBALANCE_CONTINUITY_ABS_TOL_ENV = "SC_IDX_REBALANCE_CONTINUITY_ABS_TOL"
DEFAULT_REBALANCE_CONTINUITY_ABS_TOL = 1e-6
REBALANCE_CONTINUITY_REL_TOL_ENV = "SC_IDX_REBALANCE_CONTINUITY_REL_TOL"
DEFAULT_REBALANCE_CONTINUITY_REL_TOL = 1e-8


class IndexValidationError(RuntimeError):
    """Expected validation failure that should stop publication cleanly."""


def price_validation_report(error: IndexValidationError) -> dict:
    """Expose only fields emitted by the price guard, never arbitrary exception text."""
    import re

    category, _, fields = str(error).partition(":")
    keys = {"ticker": "ticker", "prev_date": "previous_trade_date",
            "trade_date": "trade_date", "effective_date": "trade_date",
            "prev_price": "previous_price", "current_price": "current_price",
            "ret_1d": "observed_return", "threshold": "validation_threshold"}
    details = {"error_category": category, "verification_status": "blocked",
               "corporate_action_status": "requires_review" if category.startswith("corporate_action")
                                          else "not_established",
               "recommended_action": "Review both adjusted closes and the action register before retrying."}
    safe = []
    for field in fields.split():
        key, _, value = field.partition("=")
        if key in keys and re.fullmatch(r"[A-Za-z0-9_.+-]{1,48}", value):
            details[keys[key]] = value
            safe.append(field)
    return {"status": "FAILED", "detail": category, "error": category + ":" + " ".join(safe),
            "context": {"price_validation": details}, "error_token": "calc_exit_code",
            "retryable": False, "remediation": details["recommended_action"]}


def _parse_date(value: str) -> _dt.date:
    text = value.strip().lower()
    if text == "today":
        return _dt.date.today()
    return _dt.date.fromisoformat(text)


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _sample(values: List[str], limit: int = 10) -> str:
    return ",".join(values[:limit])


def _extend_short_trading_calendar(
    trading_days: List[_dt.date],
    *,
    start_date: _dt.date,
    end_date: _dt.date,
) -> tuple[List[_dt.date], List[_dt.date]]:
    if not trading_days:
        max_gap = max(0, _env_int(TRADING_DAY_FALLBACK_MAX_GAP_ENV, DEFAULT_TRADING_DAY_FALLBACK_MAX_GAP))
        synthetic_days = generate_weekdays(start_date, end_date)
        if not synthetic_days or len(synthetic_days) > max_gap:
            return trading_days, []
        return synthetic_days, synthetic_days

    ordered = sorted(set(trading_days))
    last_known = ordered[-1]
    if last_known >= end_date:
        return ordered, []

    max_gap = max(0, _env_int(TRADING_DAY_FALLBACK_MAX_GAP_ENV, DEFAULT_TRADING_DAY_FALLBACK_MAX_GAP))
    synthetic_days = generate_weekdays(max(last_known + _dt.timedelta(days=1), start_date), end_date)
    if not synthetic_days or len(synthetic_days) > max_gap:
        return ordered, []
    return sorted(set(ordered + synthetic_days)), synthetic_days


def _next_trading_day(trading_days: List[_dt.date], date: _dt.date) -> _dt.date | None:
    for day in trading_days:
        if day > date:
            return day
    return None


def _compute_returns_1d_from_levels(
    ordered_days: List[_dt.date],
    levels: Dict[_dt.date, float],
) -> Dict[_dt.date, float]:
    returns: Dict[_dt.date, float] = {}
    for idx in range(1, len(ordered_days)):
        prev_date = ordered_days[idx - 1]
        trade_date = ordered_days[idx]
        prev_level = levels.get(prev_date)
        current_level = levels.get(trade_date)
        if prev_level is None or current_level is None or prev_level == 0:
            continue
        returns[trade_date] = current_level / prev_level - 1.0
    return returns


def _select_calc_window(
    *,
    trading_days: List[_dt.date],
    start_date: _dt.date,
    end_date: _dt.date,
    max_complete_date: _dt.date | None,
    rebuild: bool,
) -> tuple[_dt.date, List[_dt.date], str | None]:
    if not trading_days:
        return start_date, trading_days, "no_trading_days"
    if rebuild or max_complete_date is None:
        return start_date, trading_days, None
    if end_date <= max_complete_date:
        return start_date, [], "up_to_date"
    next_day = _next_trading_day(trading_days, max_complete_date)
    if next_day is None:
        return start_date, [], "missing_next_trading_day"
    if next_day > start_date:
        start_date = next_day
    filtered = [day for day in trading_days if day >= start_date]
    if not filtered:
        return start_date, filtered, "no_trading_days_after_level"
    return start_date, filtered, None


def _seed_prior_state(
    *,
    start_date: _dt.date,
    allow_close: bool,
) -> tuple[_dt.date | None, _dt.date | None, _dt.date | None, Dict[_dt.date, Dict[str, float]], Dict[_dt.date, float], Dict[_dt.date, float]]:
    prev_trade, prev_level = db.fetch_last_level_before(start_date)
    holdings_by_reb: Dict[_dt.date, Dict[str, float]] = {}
    divisors_by_reb: Dict[_dt.date, float] = {}
    levels: Dict[_dt.date, float] = {}
    current_reb: _dt.date | None = None
    prev_port_date: _dt.date | None = None

    if prev_trade and prev_level is not None:
        levels[prev_trade] = prev_level
        shares_prev = db.fetch_constituent_shares(prev_trade)
        if shares_prev:
            prices_prev = db.fetch_prices(prev_trade, list(shares_prev.keys()), allow_close=allow_close)
            price_map_prev = {
                ticker: float(info["price"])
                for ticker, info in prices_prev.items()
                if info.get("price") is not None
            }
            mv_prev = sum(shares_prev[ticker] * price_map_prev[ticker] for ticker in shares_prev if ticker in price_map_prev)
            if mv_prev > 0:
                holdings_by_reb[prev_trade] = shares_prev
                divisors_by_reb[prev_trade] = mv_prev / prev_level
                current_reb = prev_trade
                prev_port_date, _tickers = db.fetch_universe(prev_trade)
                return prev_trade, current_reb, prev_port_date, holdings_by_reb, divisors_by_reb, levels

    rebalance_date = db.fetch_latest_rebalance_date(start_date)
    if rebalance_date:
        holdings = db.fetch_holdings_for_rebalance(rebalance_date)
        if holdings:
            holdings_by_reb[rebalance_date] = holdings
            current_reb = rebalance_date
            divisor = db.fetch_divisor_for_date(rebalance_date)
            if divisor is None:
                level_at_reb = db.fetch_level_for_date(rebalance_date)
                if level_at_reb is None:
                    raise RuntimeError("missing_divisor_and_level_for_rebalance")
                prices_prev = db.fetch_prices(rebalance_date, list(holdings.keys()), allow_close=allow_close)
                price_map_prev = {
                    ticker: float(info["price"])
                    for ticker, info in prices_prev.items()
                    if info.get("price") is not None
                }
                if not price_map_prev:
                    raise RuntimeError("missing_prices_for_rebalance")
                mv_prev = sum(holdings[ticker] * price_map_prev[ticker] for ticker in holdings if ticker in price_map_prev)
                if mv_prev <= 0:
                    raise RuntimeError("invalid_mv_for_rebalance")
                divisor = mv_prev / level_at_reb
            divisors_by_reb[rebalance_date] = divisor
            port_date, _tickers = db.fetch_universe(rebalance_date)
            prev_port_date = port_date

    return prev_trade, current_reb, prev_port_date, holdings_by_reb, divisors_by_reb, levels


def _stage_seeded_rebalance_for_rebuild(
    *,
    rebuild: bool,
    trading_days: List[_dt.date],
    current_reb: _dt.date | None,
    holdings_by_reb: Dict[_dt.date, Dict[str, float]],
    divisors_by_reb: Dict[_dt.date, float],
    pending_holdings_rows: Dict[_dt.date, list[dict]],
    pending_divisor_rows: Dict[_dt.date, float],
) -> None:
    """Retain a seeded snapshot that the bounded rebuild will delete.

    A base-date rebuild can seed its initial holdings and divisor from the
    existing row.  The later range delete includes that same date, so the
    snapshot must be staged for identical repersistence even though the
    universe does not transition on the first calculation day.
    """

    if not rebuild or current_reb is None or current_reb not in trading_days:
        return
    shares = holdings_by_reb.get(current_reb)
    divisor = divisors_by_reb.get(current_reb)
    if not shares or divisor is None:
        raise RuntimeError(f"seeded_rebalance_state_incomplete:{current_reb.isoformat()}")
    target_weight = 1.0 / len(shares)
    pending_holdings_rows.setdefault(
        current_reb,
        [
            {"ticker": ticker, "target_weight": target_weight, "shares": share_count}
            for ticker, share_count in shares.items()
        ],
    )
    pending_divisor_rows.setdefault(current_reb, divisor)


def _collect_missing(
    trade_date: _dt.date,
    tickers: List[str],
    prices: Dict[str, Dict[str, object]],
) -> list[str]:
    missing = []
    for ticker in tickers:
        price = prices.get(ticker, {}).get("price")
        if price is None:
            missing.append(ticker)
    return missing


def validate_rebalance_prior_prices(
    *,
    rebalance_date: _dt.date,
    prev_date: _dt.date,
    tickers: List[str],
    prices_prev: Dict[str, Dict[str, object]],
) -> None:
    missing = _collect_missing(prev_date, tickers, prices_prev)
    if missing:
        raise IndexValidationError(
            "rebalance_prior_price_missing:"
            f"rebalance_date={rebalance_date.isoformat()} "
            f"prev_date={prev_date.isoformat()} "
            f"missing_count={len(missing)} "
            f"sample={_sample(missing)}"
        )

    stale_quality = [
        ticker
        for ticker in tickers
        if str(prices_prev.get(ticker, {}).get("quality") or "").upper()
        in {"HISTORICAL", "CURRENT", "STALE"}
    ]
    if stale_quality:
        raise IndexValidationError(
            "rebalance_prior_price_stale_anchor:"
            f"rebalance_date={rebalance_date.isoformat()} "
            f"prev_date={prev_date.isoformat()} "
            f"count={len(stale_quality)} "
            f"sample={_sample(stale_quality)}"
        )


def fetch_rebalance_prior_prices(
    *,
    prev_date: _dt.date,
    tickers: List[str],
    allow_close: bool,
) -> Dict[str, Dict[str, object]]:
    """Fetch the exact anchor and make one bounded repair attempt before validation."""
    prices = db.fetch_prices(prev_date, tickers, allow_close=allow_close)
    missing = _collect_missing(prev_date, tickers, prices)
    if not missing:
        return prices
    print(
        "rebalance_prior_price_backfill:"
        f"prev_date={prev_date.isoformat()} count={len(missing)} sample={_sample(missing)}"
    )
    _attempt_missing_backfill(
        trade_date=prev_date,
        tickers=missing,
        max_provider_calls=min(10, max(1, len(missing))),
    )
    return db.fetch_prices(prev_date, tickers, allow_close=allow_close)


def should_retry_rebalance_anchor(*, rebuild: bool, strict: bool) -> bool:
    return rebuild and strict


def validate_price_return_sanity(
    *,
    prev_date: _dt.date,
    trade_date: _dt.date,
    tickers: List[str],
    prices_prev: Dict[str, float],
    prices_now: Dict[str, float],
    max_abs_return: float,
    action_lookup: Callable[[str, _dt.date], object | None] | None = None,
    candidate_recorder: Callable[[object], object] | None = None,
    allow_reviewed_non_split_moves: bool = False,
    adjusted_prices: bool = True,
    action_present: Callable[[str, _dt.date, _dt.date], bool] | None = None,
) -> None:
    for ticker in tickers:
        p0 = prices_prev.get(ticker)
        p1 = prices_now.get(ticker)
        if p0 is None or p1 is None:
            raise IndexValidationError(f"missing_price_for_return:ticker={ticker} prev_date={prev_date} trade_date={trade_date}")
        if not all(math.isfinite(p) and p > 0 for p in (p0, p1)):
            raise IndexValidationError(
                "invalid_price_for_return:"
                f"ticker={ticker} "
                f"prev_date={prev_date.isoformat()} "
                f"trade_date={trade_date.isoformat()} "
                f"prev_price={p0:.6f} "
                f"current_price={p1:.6f}"
            )
        ret_1d = p1 / p0 - 1.0
        if abs(ret_1d) > max_abs_return:
            candidate = detect_split_candidate(
                ticker=ticker,
                effective_date=trade_date,
                previous_price=p0,
                current_price=p1,
            )
            reviewed = None
            if candidate is None and adjusted_prices:
                reviewed = matching_review(ticker, prev_date, trade_date, p0, p1)
                if reviewed and action_present and action_present(ticker, prev_date, trade_date):
                    raise IndexValidationError(f"corporate_action_review_required:ticker={ticker} prev_date={prev_date} trade_date={trade_date}")
            if candidate is None and (allow_reviewed_non_split_moves or reviewed):
                print(
                    "index_calc_reviewed_non_split_move:"
                    f"ticker={ticker} prev_date={prev_date.isoformat()} "
                    f"trade_date={trade_date.isoformat()} ret_1d={ret_1d:.8f} evidence={reviewed or 'reconstruction'}",
                    file=sys.stderr,
                )
                continue
            confirmed = action_lookup(ticker, trade_date) if candidate and action_lookup else None
            if candidate and confirmed is None and candidate_recorder:
                candidate_recorder(candidate)
            if confirmed is not None and not adjusted_basis_is_consistent(
                previous_adjusted_price=p0,
                current_adjusted_price=p1,
                confirmed_action=confirmed,
                max_economic_return=max_abs_return,
            ):
                raise IndexValidationError(
                    "corporate_action_adjusted_basis_unresolved:"
                    f"ticker={ticker} effective_date={trade_date.isoformat()} "
                    f"action_type={confirmed.action_type} ratio={confirmed.ratio:.8f} "
                    "required_method=REFRESH_ADJUSTED_HISTORY"
                )
            if candidate and confirmed is None and action_lookup is not None:
                raise IndexValidationError(
                    "corporate_action_confirmation_required:"
                    f"ticker={ticker} effective_date={trade_date.isoformat()} "
                    f"candidate_type={candidate.action_type} candidate_ratio={candidate.ratio:.8f}"
                )
            raise IndexValidationError(
                "suspicious_price_return:"
                f"ticker={ticker} "
                f"prev_date={prev_date.isoformat()} "
                f"trade_date={trade_date.isoformat()} "
                f"prev_price={p0:.6f} "
                f"current_price={p1:.6f} "
                f"ret_1d={ret_1d:.8f} "
                f"threshold={max_abs_return:.4f}"
            )


def validate_rebalance_continuity(
    *,
    rebalance_date: _dt.date,
    prev_date: _dt.date,
    prev_level: float,
    shares: Dict[str, float],
    prices_prev: Dict[str, float],
    divisor: float,
    abs_tol: float,
    rel_tol: float,
) -> None:
    if prev_level <= 0 or divisor <= 0:
        raise IndexValidationError(
            "rebalance_continuity_invalid_input:"
            f"rebalance_date={rebalance_date.isoformat()} "
            f"prev_date={prev_date.isoformat()} "
            f"prev_level={prev_level:.6f} "
            f"divisor={divisor:.12f}"
        )
    missing = [ticker for ticker in shares if ticker not in prices_prev]
    if missing:
        raise IndexValidationError(
            "rebalance_continuity_missing_price:"
            f"rebalance_date={rebalance_date.isoformat()} "
            f"prev_date={prev_date.isoformat()} "
            f"missing_count={len(missing)} "
            f"sample={_sample(missing)}"
        )
    bridge_level = sum(shares[ticker] * prices_prev[ticker] for ticker in shares) / divisor
    diff = bridge_level - prev_level
    tolerance = max(abs_tol, abs(prev_level) * rel_tol)
    if abs(diff) > tolerance:
        diff_pct = bridge_level / prev_level - 1.0
        raise IndexValidationError(
            "rebalance_continuity_mismatch:"
            f"rebalance_date={rebalance_date.isoformat()} "
            f"prev_date={prev_date.isoformat()} "
            f"expected_level={prev_level:.8f} "
            f"bridge_level={bridge_level:.8f} "
            f"diff={diff:.8f} "
            f"diff_pct={diff_pct:.8f} "
            f"tolerance={tolerance:.8f}"
        )


def _weights_from_shares_and_prices(
    *,
    shares: Dict[str, float],
    prices: Dict[str, float],
) -> Dict[str, float]:
    market_values = {
        ticker: shares[ticker] * prices[ticker]
        for ticker in shares
        if ticker in prices and prices[ticker] > 0
    }
    total_market_value = sum(market_values.values())
    if total_market_value <= 0:
        return {}
    return {
        ticker: market_value / total_market_value
        for ticker, market_value in market_values.items()
    }


def _contribution_rows_for_day(
    *,
    trade_date: _dt.date,
    weights_prev: Dict[str, float],
    prices_prev: Dict[str, float],
    prices_now: Dict[str, float],
) -> tuple[list[dict], float]:
    rows: list[dict] = []
    total = 0.0
    for ticker, weight_prev in weights_prev.items():
        p0 = prices_prev.get(ticker)
        p1 = prices_now.get(ticker)
        if p0 is None or p1 is None or p0 == 0:
            continue
        ret_1d = p1 / p0 - 1.0
        contribution = weight_prev * ret_1d
        rows.append(
            {
                "trade_date": trade_date,
                "ticker": ticker,
                "weight_prev": weight_prev,
                "ret_1d": ret_1d,
                "contribution": contribution,
            }
        )
        total += contribution
    return rows, total


def _prime_rebalance_prev_snapshot(
    *,
    prev_date: _dt.date,
    shares: Dict[str, float],
    price_map_prev: Dict[str, float],
    quality_map_prev: Dict[str, str],
    prices_by_date: Dict[_dt.date, Dict[str, float]],
    prices_quality_by_date: Dict[_dt.date, Dict[str, str]],
) -> Dict[str, float]:
    prices_by_date.setdefault(prev_date, {}).update(price_map_prev)
    prices_quality_by_date.setdefault(prev_date, {}).update(quality_map_prev)
    return _weights_from_shares_and_prices(
        shares=shares,
        prices=price_map_prev,
    )


def _attempt_missing_backfill(
    *,
    trade_date: _dt.date,
    tickers: list[str],
    max_provider_calls: int,
) -> tuple[int, dict]:
    if not tickers:
        return 0, {}
    from tools.index_engine import ingest_prices

    args = argparse.Namespace(
        date=None,
        start=trade_date.isoformat(),
        end=trade_date.isoformat(),
        backfill=False,
        backfill_missing=True,
        tickers=",".join(sorted(set(tickers))),
        debug=False,
        max_provider_calls=max_provider_calls,
    )
    return ingest_prices._run_backfill_missing(args)


def _collect_impacted_universe(trading_days: List[_dt.date]) -> tuple[dict[_dt.date, list[str]], list[str]]:
    impacted_cache: dict[_dt.date, list[str]] = {}
    impacted_by_date: dict[_dt.date, list[str]] = {}
    union: list[str] = []
    seen = set()
    for trade_date in trading_days:
        tickers = engine_db.fetch_impacted_tickers_for_trade_date(trade_date, cache=impacted_cache)
        impacted_by_date[trade_date] = tickers
        for ticker in tickers:
            if ticker in seen:
                continue
            seen.add(ticker)
            union.append(ticker)
    return impacted_by_date, union


def _collect_missing_diagnostics(
    *,
    start_date: _dt.date,
    end_date: _dt.date,
    max_dates: int,
    max_tickers: int,
    max_samples: int,
) -> dict[str, object]:
    return db.diagnose_missing_canon_sql(
        start=start_date,
        end=end_date,
        max_dates=max_dates,
        max_tickers=max_tickers,
        max_samples=max_samples,
    )


def _render_missing_diagnostics(
    *,
    start_date: _dt.date,
    end_date: _dt.date,
    diagnostics: dict[str, object],
) -> str:
    lines = [
        "index_calc_missing_diagnostics:",
        f"date_range={start_date.isoformat()}..{end_date.isoformat()}",
        f"impacted_universe={UNIVERSE_DEF}",
    ]

    worst_dates: List[Tuple[_dt.date, int, int, int]] = diagnostics.get("missing_by_date", [])
    worst_tickers: List[Tuple[str, int]] = diagnostics.get("missing_by_ticker", [])
    sample_missing: List[Tuple[_dt.date, str, str]] = diagnostics.get("sample_missing", [])

    lines.append("top_missing_dates:")
    if worst_dates:
        for date, missing_count, expected, imputed in worst_dates:
            lines.append(
                f"  {date.isoformat()} missing={missing_count} expected={expected} imputed={imputed}"
            )
    else:
        lines.append("  none")

    lines.append("top_missing_tickers:")
    if worst_tickers:
        for ticker, count in worst_tickers:
            lines.append(f"  {ticker} missing_days={count}")
    else:
        lines.append("  none")

    lines.append("sample_missing:")
    if sample_missing:
        for trade_date, ticker, reason in sample_missing:
            lines.append(f"  {trade_date.isoformat()} {ticker} reason={reason}")
    else:
        lines.append("  none")

    return "\n".join(lines)


def _print_missing_diagnostics(
    *,
    start_date: _dt.date,
    end_date: _dt.date,
    max_dates: int,
    max_tickers: int,
    max_samples: int,
) -> str:
    print("starting diagnostics...", flush=True)
    diagnostics = _collect_missing_diagnostics(
        start_date=start_date,
        end_date=end_date,
        max_dates=max_dates,
        max_tickers=max_tickers,
        max_samples=max_samples,
    )
    output = _render_missing_diagnostics(
        start_date=start_date,
        end_date=end_date,
        diagnostics=diagnostics,
    )
    print(output, flush=True)
    return output


def _run_self_heal(
    *,
    start_date: _dt.date,
    end_date: _dt.date,
    allow_close: bool,
    debug: bool,
) -> None:
    from tools.index_engine import run_daily

    trading_days = engine_db.fetch_trading_days(start_date, end_date)
    _impacted_by_date, union = _collect_impacted_universe(trading_days)
    previous_override = os.environ.get("SC_IDX_TICKERS")
    if union:
        os.environ["SC_IDX_TICKERS"] = ",".join(union)

    run_args: list[str] = []
    if debug:
        run_args.append("--debug")
    run_daily.main(run_args)

    # Clear override so later runs do not inherit
    if previous_override is None:
        os.environ.pop("SC_IDX_TICKERS", None)
    else:
        os.environ["SC_IDX_TICKERS"] = previous_override

    # run_daily already handles completeness + imputation; nothing else required here


def main(argv: list[str] | None = None) -> int:
    return calculate(argv, propagate_validation=False)


def calculate(argv: list[str] | None, *, propagate_validation: bool, fill_missing: bool = False) -> int:
    parser = argparse.ArgumentParser(description="TECH100 index calc v1")
    parser.add_argument("--start", help="Start date YYYY-MM-DD")
    parser.add_argument("--end", help="End date YYYY-MM-DD (default: max trading day)")
    parser.add_argument("--since-base", action="store_true", help="Use base date 2025-01-02")
    parser.add_argument("--rebuild", action="store_true")
    parser.add_argument(
        "--allow-reviewed-non-split-moves",
        action="store_true",
        help="During a strict rebuild, audit and allow large moves that are not split-ratio candidates",
    )
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--debug", action="store_true")
    parser.add_argument("--allow-close", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--email-on-fail", action="store_true")
    parser.add_argument(
        "--preflight-self-heal",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Run ingest+impute before strict calc (default: on)",
    )
    parser.add_argument(
        "--diagnose-missing",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Print missing tickers/dates on strict failure (default: on)",
    )
    parser.add_argument(
        "--diagnose-missing-sql",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Use SQL-based diagnostics (default: on)",
    )
    parser.add_argument("--diagnose-only", action="store_true", help="Run diagnostics and exit immediately")
    parser.add_argument("--max-dates", type=int, default=10)
    parser.add_argument("--max-tickers", type=int, default=10)
    parser.add_argument("--max-samples", type=int, default=25)
    args = parser.parse_args(argv)
    if fill_missing and (args.rebuild or not args.strict or args.preflight_self_heal):
        parser.error("gap filling requires strict database-only incremental calculation")
    if args.allow_reviewed_non_split_moves and not (args.rebuild and args.strict):
        parser.error("--allow-reviewed-non-split-moves requires --rebuild and --strict")

    load_default_env()

    preflight_self_heal = args.preflight_self_heal and not args.dry_run and not args.diagnose_only
    if preflight_self_heal:
        from tools.index_engine import update_trading_days

        try:
            update_trading_days.update_trading_days_with_retry(
                auto_extend=True,
                allow_cached_on_403=True,
            )
        except Exception as exc:
            print(f"warning: trading_days_update_failed:{exc}", file=sys.stderr)

    if args.since_base:
        start_date = BASE_DATE
    elif args.start:
        start_date = _parse_date(args.start)
    else:
        start_date = BASE_DATE

    if args.end:
        end_date = _parse_date(args.end)
    elif args.diagnose_only:
        end_date = start_date
    else:
        end_date = db.fetch_max_trading_day()
    if end_date is None:
        print("no_trading_days")
        return 1

    if args.diagnose_only:
        if args.diagnose_missing and args.diagnose_missing_sql:
            output = _print_missing_diagnostics(
                start_date=start_date,
                end_date=end_date,
                max_dates=args.max_dates,
                max_tickers=args.max_tickers,
                max_samples=args.max_samples,
            )
            if "missing=0" in output or "missing_days=0" in output:
                return 0
            return 2
        return 0

    trading_days = db.fetch_trading_days(start_date, end_date)
    trading_days, synthetic_days = _extend_short_trading_calendar(
        trading_days,
        start_date=start_date,
        end_date=end_date,
    )
    if synthetic_days:
        print(
            "index_calc_calendar_fallback: start={start} end={end} count={count}".format(
                start=synthetic_days[0].isoformat(),
                end=synthetic_days[-1].isoformat(),
                count=len(synthetic_days),
            )
        )
    max_complete_date = db.fetch_calc_completion_max_date()
    start_date, trading_days, window_status = _select_calc_window(
        trading_days=trading_days,
        start_date=start_date,
        end_date=end_date,
        max_complete_date=None if fill_missing else max_complete_date,
        rebuild=args.rebuild,
    )
    if window_status == "up_to_date":
        print("index_calc_noop_up_to_date")
        return 0
    if window_status == "missing_next_trading_day":
        print("index_calc_missing_next_trading_day")
        return 1
    if window_status == "no_trading_days_after_level":
        print("index_calc_no_trading_days_after_level")
        return 1
    if window_status == "no_trading_days":
        print("no_trading_days_in_range")
        return 1

    pre_diag_output = ""
    if args.diagnose_missing and not args.dry_run and args.diagnose_missing_sql:
        pre_diag_output = _print_missing_diagnostics(
            start_date=start_date,
            end_date=end_date,
            max_dates=args.max_dates,
            max_tickers=args.max_tickers,
            max_samples=args.max_samples,
        )
    if args.dry_run:
        if args.diagnose_missing:
            _print_missing_diagnostics(
                start_date=start_date,
                end_date=end_date,
                max_dates=args.max_dates,
                max_tickers=args.max_tickers,
                max_samples=args.max_samples,
            )
        return 0

    if preflight_self_heal:
        _run_self_heal(
            start_date=start_date,
            end_date=end_date,
            allow_close=args.allow_close,
            debug=args.debug,
        )

        from tools.index_engine import check_price_completeness

        completeness = check_price_completeness.run_check(
            start_date=start_date,
            end_date=end_date,
            min_daily_coverage=1.0,
            max_bad_days=0,
            provider="CANON",
            allow_canon_close=args.allow_close,
            allow_imputation=True,
            email_on_fail=False,
        )
        if str(completeness.get("status")) in {"FAIL", "ERROR"}:
            summary = pre_diag_output or ""
            if args.diagnose_missing:
                if not summary:
                    summary = _print_missing_diagnostics(
                        start_date=start_date,
                        end_date=end_date,
                        max_dates=args.max_dates,
                        max_tickers=args.max_tickers,
                        max_samples=args.max_samples,
                    )
            if args.email_on_fail and should_send_alert_once_per_day(
                "sc_idx_index_calc_fail", detail=summary, status="FAIL"
            ):
                send_email(
                    "SC_IDX index calc missing prices",
                    summary,
                )
            return 2

    run_id = start_run(
        "index_calc_v1",
        end_date=end_date,
        provider="CANON",
        max_provider_calls=0,
        meta={"start_date": start_date},
    )

    max_canon_trade_date = engine_db.fetch_max_canon_trade_date()
    if max_canon_trade_date and end_date > max_canon_trade_date:
        missing_days = [d for d in trading_days if d > max_canon_trade_date]
        sample = ",".join(d.isoformat() for d in missing_days[:5])
        error_msg = (
            "canon_lag:"
            f"max_canon={max_canon_trade_date.isoformat()} "
            f"end_date={end_date.isoformat()} "
            f"missing_dates={sample}"
        )
        finish_run(run_id, status="ERROR", error=error_msg)
        return 2

    holdings_by_reb: Dict[_dt.date, Dict[str, float]] = {}
    divisors_by_reb: Dict[_dt.date, float] = {}
    weights_by_date: Dict[_dt.date, Dict[str, float]] = {}
    pending_holdings_rows: Dict[_dt.date, list[dict]] = {}
    pending_divisor_rows: Dict[_dt.date, float] = {}
    constituent_rows_all: list[dict] = []
    contrib_rows: list[dict] = []
    contribution_sum_by_date: Dict[_dt.date, float] = {}
    n_imputed_by_date: Dict[_dt.date, int] = {}
    levels: Dict[_dt.date, float] = {}
    returns_1d: Dict[_dt.date, float] = {}
    missing_by_date: Dict[_dt.date, list[str]] = {}
    max_abs_constituent_return = max(
        0.0,
        _env_float(MAX_ABS_CONSTITUENT_RETURN_ENV, DEFAULT_MAX_ABS_CONSTITUENT_RETURN),
    )
    continuity_abs_tol = max(
        0.0,
        _env_float(REBALANCE_CONTINUITY_ABS_TOL_ENV, DEFAULT_REBALANCE_CONTINUITY_ABS_TOL),
    )
    continuity_rel_tol = max(
        0.0,
        _env_float(REBALANCE_CONTINUITY_REL_TOL_ENV, DEFAULT_REBALANCE_CONTINUITY_REL_TOL),
    )

    prev_trade: _dt.date | None = None
    prev_port_date: _dt.date | None = None
    current_reb: _dt.date | None = None
    total_constituent_rows = 0
    total_contrib_rows = 0
    previous_prices: Dict[str, float] = {}
    previous_weights: Dict[str, float] = {}

    if trading_days:
        prev_trade, current_reb, prev_port_date, holdings_by_reb, divisors_by_reb, levels = _seed_prior_state(
            start_date=trading_days[0],
            allow_close=args.allow_close,
        )
        _stage_seeded_rebalance_for_rebuild(
            rebuild=args.rebuild,
            trading_days=trading_days,
            current_reb=current_reb,
            holdings_by_reb=holdings_by_reb,
            divisors_by_reb=divisors_by_reb,
            pending_holdings_rows=pending_holdings_rows,
            pending_divisor_rows=pending_divisor_rows,
        )
        if prev_trade and current_reb and current_reb in holdings_by_reb:
            prices_prev = db.fetch_prices(
                prev_trade,
                list(holdings_by_reb[current_reb].keys()),
                allow_close=args.allow_close,
            )
            price_map_prev = {
                ticker: float(info["price"])
                for ticker, info in prices_prev.items()
                if info.get("price") is not None
            }
            if price_map_prev:
                previous_prices = price_map_prev
                previous_weights = _weights_from_shares_and_prices(
                    shares=holdings_by_reb[current_reb],
                    prices=price_map_prev,
                )

    for trade_date in trading_days:
        port_date, tickers = db.fetch_universe(trade_date)
        if port_date is None or not tickers:
            continue

        is_rebalance = port_date != prev_port_date

        rebalance_weights_prev: Dict[str, float] = {}
        if is_rebalance:
            prev_date = prev_trade or trade_date
            prev_level = levels.get(prev_date, BASE_LEVEL)
            prev_divisor = divisors_by_reb.get(current_reb or trade_date, 1.0)
            if should_retry_rebalance_anchor(rebuild=args.rebuild, strict=args.strict):
                prices_prev = fetch_rebalance_prior_prices(
                    prev_date=prev_date,
                    tickers=tickers,
                    allow_close=args.allow_close,
                )
            else:
                prices_prev = db.fetch_prices(prev_date, tickers, allow_close=args.allow_close)
            if prev_trade is not None:
                try:
                    validate_rebalance_prior_prices(
                        rebalance_date=trade_date,
                        prev_date=prev_date,
                        tickers=tickers,
                        prices_prev=prices_prev,
                    )
                except IndexValidationError as exc:
                    finish_run(run_id, status="ERROR", error=str(exc))
                    print(f"index_calc_validation_failed:{exc}", file=sys.stderr)
                    return 2
            price_map_prev = {
                ticker: float(info["price"])
                for ticker, info in prices_prev.items()
                if info.get("price") is not None
            }
            try:
                shares, divisor = compute_holdings_at_rebalance(
                    tickers=tickers,
                    prices_prev=price_map_prev,
                    level_prev=prev_level,
                    divisor_prev=prev_divisor,
                )
                validate_rebalance_continuity(
                    rebalance_date=trade_date,
                    prev_date=prev_date,
                    prev_level=prev_level,
                    shares=shares,
                    prices_prev=price_map_prev,
                    divisor=divisor,
                    abs_tol=continuity_abs_tol,
                    rel_tol=continuity_rel_tol,
                )
            except (IndexValidationError, ValueError) as exc:
                error_msg = f"rebalance_validation_failed:{exc}"
                finish_run(run_id, status="ERROR", error=error_msg)
                print(f"index_calc_validation_failed:{error_msg}", file=sys.stderr)
                return 2
            rebalance_weights_prev = _weights_from_shares_and_prices(
                shares=shares,
                prices=price_map_prev,
            )
            previous_prices.update(price_map_prev)
            current_reb = trade_date
            prev_port_date = port_date
            holdings_by_reb[trade_date] = shares
            divisors_by_reb[trade_date] = divisor

            holdings_rows = [
                {"ticker": ticker, "target_weight": 1.0 / len(tickers), "shares": shares[ticker]}
                for ticker in shares
            ]
            pending_holdings_rows[trade_date] = holdings_rows
            pending_divisor_rows[trade_date] = divisor

        if current_reb is None:
            continue

        prices_now = db.fetch_prices(trade_date, list(holdings_by_reb[current_reb].keys()), allow_close=args.allow_close)
        missing_now = _collect_missing(trade_date, list(holdings_by_reb[current_reb].keys()), prices_now)
        if missing_now:
            retry_calls = min(10, max(1, len(missing_now)))
            _attempt_missing_backfill(
                trade_date=trade_date,
                tickers=missing_now,
                max_provider_calls=retry_calls,
            )
            prices_now = db.fetch_prices(
                trade_date,
                list(holdings_by_reb[current_reb].keys()),
                allow_close=args.allow_close,
            )
            missing_now = _collect_missing(
                trade_date,
                list(holdings_by_reb[current_reb].keys()),
                prices_now,
            )
            if missing_now:
                missing_by_date[trade_date] = missing_now
                if args.strict:
                    continue

        price_map = {
            ticker: float(info["price"])
            for ticker, info in prices_now.items()
            if info.get("price") is not None
        }
        quality_map = {
            ticker: str(info.get("quality") or "").upper()
            for ticker, info in prices_now.items()
            if info.get("price") is not None
        }
        n_imputed_by_date[trade_date] = sum(
            1 for quality in quality_map.values() if quality == "IMPUTED"
        )

        if prev_trade and previous_prices:
            try:
                validate_price_return_sanity(
                    prev_date=prev_trade,
                    trade_date=trade_date,
                    tickers=list(holdings_by_reb[current_reb].keys()),
                    prices_prev=price_map_prev if is_rebalance else previous_prices,
                    prices_now=price_map,
                    adjusted_prices=not args.allow_close,
                    action_present=db_ca.has_action_in_window,
                    max_abs_return=max_abs_constituent_return,
                    action_lookup=db_ca.fetch_confirmed_action,
                    candidate_recorder=lambda candidate: db_ca.record_pending_candidate(candidate, run_id),
                    allow_reviewed_non_split_moves=args.allow_reviewed_non_split_moves,
                )
            except IndexValidationError as exc:
                finish_run(run_id, status="ERROR", error=str(exc))
                print(f"index_calc_validation_failed:{exc}", file=sys.stderr)
                if propagate_validation:
                    raise
                return 2

        level = compute_levels(
            trading_days=[trade_date],
            holdings_by_rebalance={current_reb: holdings_by_reb[current_reb]},
            divisors_by_rebalance={current_reb: divisors_by_reb[current_reb]},
            prices_by_date={trade_date: price_map},
        ).get(trade_date)
        if level is None:
            continue
        levels[trade_date] = level
        if prev_trade and prev_trade in levels:
            returns_1d[trade_date] = level / levels[prev_trade] - 1.0

        current_weights = _weights_from_shares_and_prices(
            shares=holdings_by_reb[current_reb],
            prices=price_map,
        )
        weights_by_date[trade_date] = current_weights

        if prev_trade:
            weight_prev_map = rebalance_weights_prev or previous_weights
            daily_contrib_rows, contribution_sum = _contribution_rows_for_day(
                trade_date=trade_date,
                weights_prev=weight_prev_map,
                prices_prev=previous_prices,
                prices_now=price_map,
            )
            contrib_rows.extend(daily_contrib_rows)
            total_contrib_rows += len(daily_contrib_rows)
            contribution_sum_by_date[trade_date] = contribution_sum

        constituent_rows = []
        for ticker, shares in holdings_by_reb[current_reb].items():
            info = prices_now.get(ticker, {})
            price_used = info.get("price")
            if price_used is None:
                continue
            quality = str(info.get("quality") or "").upper()
            price_quality = "IMPUTED" if quality == "IMPUTED" else "REAL"
            market_value = shares * float(price_used)
            weight = current_weights.get(ticker)
            constituent_rows.append(
                {
                    "trade_date": trade_date,
                    "ticker": ticker,
                    "rebalance_date": current_reb,
                    "shares": shares,
                    "price_used": price_used,
                    "market_value": market_value,
                    "weight": weight,
                    "price_quality": price_quality,
                }
            )
        constituent_rows_all.extend(constituent_rows)
        total_constituent_rows += len(constituent_rows)
        previous_prices = price_map
        previous_weights = current_weights
        prev_trade = trade_date

    if args.strict and missing_by_date:
        first_date = sorted(missing_by_date.keys())[0]
        sample = ",".join(missing_by_date[first_date][:10])
        error_msg = (
            "missing_prices:"
            f"date={first_date.isoformat()} "
            f"missing_count={len(missing_by_date[first_date])} "
            f"sample={sample}"
        )
        summary = pre_diag_output or ""
        if args.diagnose_missing:
            if not summary:
                summary = _print_missing_diagnostics(
                    start_date=start_date,
                    end_date=end_date,
                    max_dates=args.max_dates,
                    max_tickers=args.max_tickers,
                    max_samples=args.max_samples,
                )
        if args.email_on_fail and should_send_alert_once_per_day(
            "sc_idx_index_calc_fail", detail=summary, status="FAIL"
        ):
            send_email("SC_IDX index calc missing prices", summary)
        finish_run(run_id, status="ERROR", error=error_msg)
        return 2

    levels_rows = [
        {"trade_date": date, "level_tr": level}
        for date, level in levels.items()
        if date in trading_days
    ]
    if trading_days and not levels_rows:
        finish_run(run_id, status="ERROR", error="no_levels_computed")
        return 2
    ordered_levels = sorted(levels.keys())
    lookback_days: list[_dt.date] = []
    if trading_days:
        lookback_days = db.fetch_trading_days_before(trading_days[0], limit=25)
    levels_for_stats = dict(levels)
    if lookback_days:
        lookback_start = lookback_days[0]
        lookback_levels = db.fetch_existing_levels(lookback_start, trading_days[0] - _dt.timedelta(days=1))
        levels_for_stats.update(lookback_levels)
    ordered_levels = sorted(levels_for_stats.keys())
    returns_1d_full = _compute_returns_1d_from_levels(ordered_levels, levels_for_stats)
    stats = compute_stats(
        trading_days=ordered_levels,
        levels=levels_for_stats,
        weights_by_date=weights_by_date,
        returns_1d=returns_1d_full,
    )
    stats_rows = []
    for trade_date, row in stats.items():
        if trade_date not in trading_days:
            continue
        n_imputed = n_imputed_by_date.get(trade_date, 0)
        stats_rows.append(
            {
                "trade_date": trade_date,
                "level_tr": row.get("level_tr"),
                "ret_1d": row.get("ret_1d"),
                "ret_5d": row.get("ret_5d"),
                "ret_20d": row.get("ret_20d"),
                "vol_20d": row.get("vol_20d"),
                "max_drawdown_252d": None,
                "n_constituents": row.get("n_constituents"),
                "n_imputed": n_imputed,
                "top5_weight": row.get("top5_weight"),
                "herfindahl": row.get("herfindahl"),
            }
        )
    if levels_rows:
        latest_date = max(row["trade_date"] for row in levels_rows)
        prev_date = _prev_trading_day(ordered_levels, latest_date)
        prev_level = levels_for_stats.get(prev_date) if prev_date else None
        latest_level = levels_for_stats.get(latest_date)
        latest_level_value = float(latest_level) if latest_level is not None else None
        index_ret = returns_1d_full.get(latest_date)
        contrib_sum = None
        if latest_date in contribution_sum_by_date:
            contrib_sum = contribution_sum_by_date[latest_date]
        stats_ret = stats.get(latest_date, {}).get("ret_1d")
        if (
            prev_level is not None
            and latest_level_value is not None
            and latest_date != BASE_DATE
            and abs(latest_level_value - BASE_LEVEL) < 1e-6
        ):
            finish_run(
                run_id,
                status="ERROR",
                error=(
                    "level_reset:"
                    f"date={latest_date.isoformat()} "
                    f"prev_date={prev_date.isoformat() if prev_date else 'n/a'} "
                    f"prev_level={prev_level:.6f} "
                    f"level={latest_level_value:.6f}"
                ),
            )
            return 2
        if prev_level is not None and stats_ret is None and latest_level_value is not None:
            finish_run(
                run_id,
                status="ERROR",
                error=(
                    "ret_1d_missing:"
                    f"date={latest_date.isoformat()} "
                    f"prev_date={prev_date.isoformat() if prev_date else 'n/a'} "
                    f"prev_level={prev_level:.6f} "
                    f"level={latest_level_value:.6f}"
                ),
            )
            return 2
        if index_ret is not None and stats_ret is not None and abs(index_ret - stats_ret) > 1e-6:
            finish_run(
                run_id,
                status="ERROR",
                error=(
                    "ret_1d_mismatch:"
                    f"date={latest_date.isoformat()} "
                    f"index_ret={index_ret:.8f} stats_ret={stats_ret:.8f}"
                ),
            )
            return 2
        if index_ret is not None and contrib_sum is not None and abs(contrib_sum - index_ret) > 1e-4:
            finish_run(
                run_id,
                status="ERROR",
                error=(
                    "contrib_mismatch:"
                    f"date={latest_date.isoformat()} "
                    f"index_ret={index_ret:.8f} contrib_sum={contrib_sum:.8f}"
                ),
            )
            return 2
    if fill_missing:
        # Missing output keys can coexist with published levels. Check their
        # stored precision before inserting any rows into the existing series.
        published = db.fetch_existing_levels(start_date, end_date)
        if any(day not in levels or abs(levels[day] - value) > 0.000001 for day, value in published.items()):
            finish_run(run_id, status="ERROR", error="published_level_mismatch")
            return 2
    write_options = {"insert_only": True} if fill_missing else {}
    if args.rebuild:
        db.delete_index_range(start_date, end_date)
        db.delete_holdings_divisor(trading_days)
    for rebalance_date, rows in pending_holdings_rows.items():
        db.upsert_holdings(rebalance_date, rows, **write_options)
    for rebalance_date, divisor in pending_divisor_rows.items():
        db.upsert_divisor(rebalance_date, divisor, reason="rebalance", **write_options)
    db.upsert_constituent_daily(constituent_rows_all, **write_options)
    db.upsert_levels(levels_rows, **write_options)
    db.upsert_contribution_daily(contrib_rows, **write_options)
    db.upsert_stats_daily(stats_rows, **write_options)

    finish_run(run_id, status="OK", error=None)

    if args.debug:
        print(f"levels_written={len(levels_rows)}")
        print(f"constituent_rows={total_constituent_rows}")
        print(f"contribution_rows={total_contrib_rows}")
        print(f"stats_rows={len(stats_rows)}")

    return 0


def _prev_trading_day(trading_days: List[_dt.date], trade_date: _dt.date) -> _dt.date | None:
    for idx, day in enumerate(trading_days):
        if day == trade_date and idx > 0:
            return trading_days[idx - 1]
    return None


if __name__ == "__main__":
    sys.exit(main())
