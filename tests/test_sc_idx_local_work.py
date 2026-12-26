import datetime as dt
from collections import defaultdict
from contextlib import nullcontext
from unittest.mock import Mock
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
from index_engine import local_work as work


@pytest.mark.parametrize(("today", "latest", "sessions", "target"), [
    ("2026-12-10", "2026-12-10", ["2026-12-09", "2026-12-10"], "2026-12-09"),
    ("2026-12-07", "2026-12-04", ["2026-12-04"], "2026-12-04"),
    ("2026-11-27", "2026-11-27", ["2026-11-25", "2026-11-27"], "2026-11-25"),
    ("2026-12-26", "2026-12-24", ["2026-12-24"], "2026-12-24"),
    ("2026-12-28", "2026-12-24", ["2026-12-24"], "2026-12-24"),
    ("2026-12-29", "2026-12-24", ["2026-12-24"], None),
    ("2026-12-26", "2026-12-28", ["2026-12-23", "2026-12-28"], None),
    ("2026-04-06", "2026-04-02", ["2026-04-02"], "2026-04-02"),
    ("2027-01-04", "2026-12-31", ["2026-12-31"], "2026-12-31"),
    ("2027-12-27", "2027-12-23", ["2027-12-23"], "2027-12-23"),
    ("2028-01-03", "2027-12-30", ["2027-12-30"], None),
    ("2029-12-26", "2029-12-24", ["2029-12-24"], None),
    ("2026-12-10", "2026-12-08", ["2026-12-08"], None),
])
def test_calendar_requires_coverage_through_eod_cutoff(monkeypatch, today, latest, sessions, target):
    date = dt.date.fromisoformat
    monkeypatch.setattr(work.db, "fetch_latest_trading_day", lambda: date(latest))
    monkeypatch.setattr(work.db, "fetch_trading_days", lambda start, end: [date(s) for s in sessions if date(s) <= end])
    days = work.calendar_window(date(today))
    assert (days[-1].isoformat() if days else None) == target


@pytest.mark.parametrize(("partial", "gap"), [
    ("prices_canon", "price_gap"), ("levels", "calc_gap"), ("stats_daily", "calc_gap"),
    ("contribution_daily", "calc_gap"), ("constituent_daily", "calc_gap"),
    ("portfolio_position_daily", "portfolio_gap"), ("portfolio_analytics_daily", "portfolio_gap"),
    ("portfolio_opt_inputs", "portfolio_gap"), (None, None),
])
def test_partial_dates_with_current_maxima(monkeypatch, partial, gap):
    rebalance, target = dt.date(2026, 12, 8), dt.date(2026, 12, 9)
    for module, names in [
        (work.db, ["fetch_max_canon_trade_date"]),
        (work.calc, ["fetch_max_level_date", "fetch_max_stats_date", "fetch_max_contribution_date"]),
        (work.portfolio, ["fetch_portfolio_analytics_max_date", "fetch_portfolio_position_max_date",
                          "fetch_portfolio_opt_inputs_max_date"]),
    ]:
        for name in names:
            monkeypatch.setattr(module, name, lambda: target)
    monkeypatch.setattr(work.portfolio, "fetch_latest_required_portfolio_opt_inputs_date", lambda day: rebalance)
    monkeypatch.setattr(work.calc, "fetch_universe", lambda day: (rebalance, ["ABC", "DEF"]))
    monkeypatch.setattr(work.calc, "fetch_port_dates", lambda day: [rebalance])
    monkeypatch.setattr(work.db, "fetch_imputed_rows", lambda *args: [("ABC", target)])
    monkeypatch.setattr(work.db, "fetch_impacted_tickers_for_trade_date", lambda day: ["ABC", "DEF"])
    monkeypatch.setattr(work.db, "get_connection", lambda: nullcontext(Mock()))

    def keys(cur, columns, source, start, end, condition=None):
        models = [spec.code for spec in work.DEFAULT_MODEL_SPECS]
        expected = {"1": {(1,)}, "ticker": {("ABC",), ("DEF",)}, "model_code": {(m,) for m in models},
                    "model_code,ticker": {(m, t) for m in models for t in ("ABC", "DEF")}}[columns]
        rows = defaultdict(set, {d: expected.copy() for d in (rebalance, target)})
        if source == f"sc_idx_{partial}":
            rows[rebalance].pop()
        return rows

    monkeypatch.setattr(work, "_keys", keys)
    plan = work.assess([rebalance, target], 30)
    assert plan["replacement_pending"] is True
    assert {key: plan[key] for key in ("calc_gap", "portfolio_gap", "price_gap") if plan[key]} == (
        {gap: rebalance} if gap else {})


def test_insert_only_level_merge_preserves_existing_rows(monkeypatch):
    connection = Mock()
    monkeypatch.setattr(work.calc, "get_connection", lambda: nullcontext(connection))
    rows = [{"trade_date": dt.date(2026, 12, 9), "level_tr": 1234.5}]
    work.calc.upsert_levels(rows, insert_only=True)
    sql, _ = connection.cursor().executemany.call_args.args
    assert "WHEN NOT MATCHED THEN INSERT" in sql
    assert "WHEN MATCHED THEN UPDATE" not in sql
    work.calc.upsert_levels(rows)
    assert "WHEN MATCHED THEN UPDATE" in connection.cursor().executemany.call_args.args[0]
