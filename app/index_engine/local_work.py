"""Read-only planning for completed SC_IDX sessions under the pipeline lock."""
from __future__ import annotations

import datetime as dt
from collections import defaultdict

from index_engine import db, db_index_calc as calc, db_portfolio_analytics as portfolio
from index_engine.portfolio_analytics_v1 import DEFAULT_MODEL_SPECS

BASE_DATE = dt.date(2025, 1, 2)


# Full US equity closures only, including observed holidays. Early closes
# remain sessions. Extend from https://www.nyse.com/trade/hours-calendars
# as schedules are published. Unknown weekdays still require verification.
_FULL_CLOSURES = frozenset(
    dt.date.fromisoformat(f"{year}-{day}")
    for year, dates in {
        2026: "01-01 01-19 02-16 04-03 05-25 06-19 07-03 09-07 11-26 12-25",
        2027: "01-01 01-18 02-15 03-26 05-31 06-18 07-05 09-06 11-25 12-24",
        2028: "01-17 02-21 04-14 05-29 06-19 07-04 09-04 11-23 12-25",
    }.items()
    for day in dates.split()
)


def calendar_guard(today: dt.date) -> dt.date:
    # The production EOD contract admits a session starting the next UTC day.
    guard = today - dt.timedelta(days=1)
    while guard.weekday() >= 5 or guard in _FULL_CLOSURES:
        guard -= dt.timedelta(days=1)
    return guard


def calendar_window(today: dt.date) -> list[dt.date]:
    guard = calendar_guard(today)
    latest = db.fetch_latest_trading_day()
    if latest is None or latest < guard:
        return []  # A trailing weekday gap could be a holiday or a stale feed.
    days = db.fetch_trading_days(BASE_DATE, guard)
    # A future calendar row cannot establish coverage of the cutoff.
    return days if days and days[-1] == guard else []


def _keys(cur, columns, source, start, end, condition="1=1"):
    cur.execute(f"SELECT trade_date, {columns} FROM {source} "
                f"WHERE trade_date BETWEEN :lo AND :hi AND {condition}", lo=start, hi=end)
    result = defaultdict(set)
    for day, *key in cur:
        result[day.date()].add(tuple(key))
    return result


def assess(days, replacement_days):
    """Check exact keys in the active recovery window and the required rebalance snapshot."""
    target = days[-1]
    maxima = {
        "max_canon_before": db.fetch_max_canon_trade_date(),
        "max_level_before": calc.fetch_max_level_date(),
        "max_contribution_before": calc.fetch_max_contribution_date(),
        "max_stats_before": calc.fetch_max_stats_date(),
        "max_portfolio_before": portfolio.fetch_portfolio_analytics_max_date(),
        "max_portfolio_position_before": portfolio.fetch_portfolio_position_max_date(),
        "max_portfolio_opt_inputs_before": portfolio.fetch_portfolio_opt_inputs_max_date(),
    }
    start = min([target] + [value or BASE_DATE for key, value in maxima.items()
                            if key != "max_portfolio_opt_inputs_before"])
    start = max(BASE_DATE, min(start, target - dt.timedelta(days=max(0, replacement_days))))
    window = [day for day in days if day >= start]
    models = {spec.code for spec in DEFAULT_MODEL_SPECS}
    gaps = {"price_gap": None, "calc_gap": None, "portfolio_gap": None}
    with db.get_connection() as conn:
        cur = conn.cursor()
        prices = _keys(cur, "ticker", "sc_idx_prices_canon", start, target, "canon_adj_close_px > 0")
        levels = _keys(cur, "1", "sc_idx_levels", start, target, "index_code='TECH100' AND level_tr > 0")
        stats = _keys(cur, "1", "sc_idx_stats_daily", start, target, "level_tr > 0")
        members = _keys(cur, "ticker", "sc_idx_constituent_daily", start, target)
        contributions = _keys(cur, "ticker", "sc_idx_contribution_daily", start, target)
        analytics = _keys(cur, "model_code", "sc_idx_portfolio_analytics_daily", start, target)
        positions = _keys(cur, "model_code,ticker", "sc_idx_portfolio_position_daily", start, target)
        required_opt = portfolio.fetch_latest_required_portfolio_opt_inputs_date(target)
        if required_opt:
            opt = _keys(cur, "ticker", "sc_idx_portfolio_opt_inputs", required_opt, required_opt)
            _, tickers = calc.fetch_universe(required_opt)
            if not tickers or opt[required_opt] != {(ticker,) for ticker in tickers}:
                gaps["portfolio_gap"] = required_opt

    port_dates = calc.fetch_port_dates(target)
    baskets = {}
    for day in window:
        port_date = max((date for date in port_dates if date <= day), default=None)
        if port_date not in baskets:
            baskets[port_date] = calc.fetch_universe(day)[1]
        tickers = baskets[port_date]
        if not tickers:
            raise ValueError(f"empty_index_universe:{day}")
        expected = {(ticker,) for ticker in tickers}
        if not expected <= prices[day]:
            gaps["price_gap"] = gaps["price_gap"] or day
        if (not levels[day] or not stats[day] or members[day] != expected
                or (day != BASE_DATE and contributions[day] != expected)):
            gaps["calc_gap"] = gaps["calc_gap"] or day
        if analytics[day] != {(model,) for model in models} or positions[day] != {
            (model, ticker) for model in models for ticker in tickers
        }:
            gaps["portfolio_gap"] = min(gaps["portfolio_gap"] or day, day)
    pending = db.fetch_imputed_rows(max(BASE_DATE, target - dt.timedelta(days=replacement_days)), target)
    impacted = {}
    replacement_pending = False
    for ticker, day in pending:
        if day not in impacted:
            impacted[day] = db.fetch_impacted_tickers_for_trade_date(day)
        if ticker in impacted[day]:
            replacement_pending = True
            break
    return {**maxima, **gaps, "replacement_pending": replacement_pending,
            "expected_target_date": target, "candidate_end_date": target, "ready_end_date": target,
            "calendar_max_date": target, "expected_target_source": "oracle_calendar", "trading_days": days}
