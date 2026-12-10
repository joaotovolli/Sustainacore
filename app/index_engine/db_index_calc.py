"""Oracle helpers for TECH100 index calculation."""
from __future__ import annotations

import datetime as _dt
import os
from typing import Iterable, Optional

from db_helper import get_connection as _get_connection
from index_engine.db import normalize_ticker
from index_engine.oracle_runtime import configure_reconstruction_connection_if_enabled

INDEX_CODE = "TECH100"
DEFAULT_WRITE_BATCH_SIZE = 250


def get_connection():
    return configure_reconstruction_connection_if_enabled(_get_connection())


def _executemany_batched(cur, sql: str, binds: list[dict]) -> None:
    batch_size = max(1, int(os.getenv("SC_IDX_INDEX_WRITE_BATCH_SIZE", DEFAULT_WRITE_BATCH_SIZE)))
    for offset in range(0, len(binds), batch_size):
        cur.executemany(sql, binds[offset : offset + batch_size])


def _disable_parallel_dml(conn) -> None:
    try:
        cur = conn.cursor()
        cur.execute("ALTER SESSION DISABLE PARALLEL DML")
    except Exception:
        return


def _coerce_date(value: object) -> _dt.date | None:
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        return value.date()
    if isinstance(value, _dt.date):
        return value
    return None


def _fetch_max_trade_date(table_name: str, *, index_code: str | None = None) -> _dt.date | None:
    sql = f"SELECT MAX(trade_date) FROM {table_name}"
    binds: dict[str, object] = {}
    if index_code is not None:
        sql += " WHERE index_code = :index_code"
        binds["index_code"] = index_code
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, binds)
        row = cur.fetchone()
        return _coerce_date(row[0] if row else None)


def _completion_floor(*dates: _dt.date | None) -> _dt.date | None:
    present = [day for day in dates if day is not None]
    return min(present) if present else None


def diagnose_missing_canon_sql(
    start: _dt.date,
    end: _dt.date,
    *,
    max_dates: int = 10,
    max_tickers: int = 10,
    max_samples: int = 25,
) -> dict[str, object]:
    """Return missing canonical coverage diagnostics using SQL aggregation."""

    if start > end:
        raise ValueError("start_after_end")

    base_cte = (
        "WITH trading_days AS ("
        "  SELECT trade_date "
        "  FROM SC_IDX_TRADING_DAYS "
        "  WHERE trade_date BETWEEN :start_date AND :end_date"
        "), port_dates AS ("
        "  SELECT td.trade_date, "
        "         (SELECT MAX(port_date) FROM tech11_ai_gov_eth_index "
        "          WHERE port_date <= td.trade_date) AS port_date "
        "  FROM trading_days td"
        "), ranked AS ("
        "  SELECT pd.trade_date, t.ticker, "
        "         ROW_NUMBER() OVER (PARTITION BY pd.trade_date ORDER BY t.port_weight DESC, t.rank_index) AS rn "
        "  FROM port_dates pd "
        "  JOIN tech11_ai_gov_eth_index t "
        "    ON t.port_date = pd.port_date "
        "  WHERE t.port_weight > 0 AND t.ticker IS NOT NULL"
        "), universe AS ("
        "  SELECT trade_date, ticker "
        "  FROM ranked "
        "  WHERE rn <= 25"
        "), priced AS ("
        "  SELECT u.trade_date, u.ticker, "
        "         c.canon_adj_close_px, c.canon_close_px, c.quality "
        "  FROM universe u "
        "  LEFT JOIN SC_IDX_PRICES_CANON c "
        "    ON c.trade_date = u.trade_date AND c.ticker = u.ticker"
        ") "
    )

    missing_by_date_sql = (
        base_cte
        + "SELECT trade_date, "
        "       SUM(CASE WHEN canon_adj_close_px IS NULL AND canon_close_px IS NULL THEN 1 ELSE 0 END) AS missing_count, "
        "       COUNT(*) AS expected_count, "
        "       SUM(CASE WHEN quality = 'IMPUTED' THEN 1 ELSE 0 END) AS imputed_count "
        "FROM priced "
        "GROUP BY trade_date "
        "ORDER BY missing_count DESC, trade_date "
        "FETCH FIRST :max_dates ROWS ONLY"
    )

    missing_by_ticker_sql = (
        base_cte
        + "SELECT ticker, "
        "       SUM(CASE WHEN canon_adj_close_px IS NULL AND canon_close_px IS NULL THEN 1 ELSE 0 END) AS missing_days "
        "FROM priced "
        "GROUP BY ticker "
        "ORDER BY missing_days DESC, ticker "
        "FETCH FIRST :max_tickers ROWS ONLY"
    )

    sample_missing_sql = (
        base_cte
        + "SELECT trade_date, ticker, "
        "       CASE "
        "         WHEN canon_adj_close_px IS NULL AND canon_close_px IS NULL THEN 'no_canon_price' "
        "         ELSE 'unknown' "
        "       END AS reason "
        "FROM priced "
        "WHERE canon_adj_close_px IS NULL AND canon_close_px IS NULL "
        "ORDER BY trade_date, ticker "
        "FETCH FIRST :max_samples ROWS ONLY"
    )

    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(
            missing_by_date_sql,
            {"start_date": start, "end_date": end, "max_dates": max_dates},
        )
        missing_by_date = [(row[0], int(row[1]), int(row[2]), int(row[3])) for row in cur.fetchall()]

        cur.execute(
            missing_by_ticker_sql,
            {"start_date": start, "end_date": end, "max_tickers": max_tickers},
        )
        missing_by_ticker = [(row[0], int(row[1])) for row in cur.fetchall()]

        cur.execute(
            sample_missing_sql,
            {"start_date": start, "end_date": end, "max_samples": max_samples},
        )
        sample_missing = [(row[0], row[1], row[2]) for row in cur.fetchall()]

    return {
        "missing_by_date": missing_by_date,
        "missing_by_ticker": missing_by_ticker,
        "sample_missing": sample_missing,
    }


def fetch_trading_days(start: _dt.date, end: _dt.date) -> list[_dt.date]:
    sql = (
        "SELECT trade_date "
        "FROM SC_IDX_TRADING_DAYS "
        "WHERE trade_date BETWEEN :start_date AND :end_date "
        "ORDER BY trade_date"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"start_date": start, "end_date": end})
        rows = []
        for (trade_date,) in cur.fetchall():
            if isinstance(trade_date, _dt.datetime):
                trade_date = trade_date.date()
            if isinstance(trade_date, _dt.date):
                rows.append(trade_date)
        return rows


def fetch_max_trading_day() -> Optional[_dt.date]:
    sql = "SELECT MAX(trade_date) FROM SC_IDX_TRADING_DAYS"
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql)
        row = cur.fetchone()
        value = row[0] if row else None
        if value is None:
            return None
        if isinstance(value, _dt.datetime):
            return value.date()
        return value


def fetch_port_dates(end: _dt.date) -> list[_dt.date]:
    sql = "SELECT DISTINCT port_date FROM tech11_ai_gov_eth_index WHERE port_date <= :end_date"
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"end_date": end})
        rows = []
        for (port_date,) in cur.fetchall():
            if isinstance(port_date, _dt.datetime):
                port_date = port_date.date()
            if isinstance(port_date, _dt.date):
                rows.append(port_date)
        return sorted(rows)


def fetch_universe(trade_date: _dt.date) -> tuple[_dt.date | None, list[str]]:
    sql = (
        "SELECT port_date, ticker "
        "FROM tech11_ai_gov_eth_index "
        "WHERE port_date = (SELECT MAX(port_date) FROM tech11_ai_gov_eth_index WHERE port_date <= :trade_date) "
        "AND port_weight > 0 "
        "AND ticker IS NOT NULL "
        "ORDER BY port_weight DESC, rank_index "
        "FETCH FIRST 25 ROWS ONLY"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"trade_date": trade_date})
        rows = cur.fetchall()
        if not rows:
            return None, []
        port_date = rows[0][0]
        if isinstance(port_date, _dt.datetime):
            port_date = port_date.date()
        tickers: list[str] = []
        for _, ticker in rows:
            if ticker is None:
                continue
            cleaned = normalize_ticker(str(ticker))
            if cleaned:
                tickers.append(cleaned)
        return port_date, tickers


def fetch_prices(
    trade_date: _dt.date,
    tickers: Iterable[str],
    *,
    allow_close: bool,
) -> dict[str, dict[str, object]]:
    tickers_list = [t for t in tickers if t]
    if not tickers_list:
        return {}
    placeholders = ",".join(f":t{i}" for i in range(len(tickers_list)))
    sql = (
        "SELECT ticker, canon_adj_close_px, canon_close_px, quality "
        "FROM SC_IDX_PRICES_CANON "
        f"WHERE trade_date = :trade_date AND ticker IN ({placeholders})"
    )
    binds = {"trade_date": trade_date}
    binds.update({f"t{i}": t for i, t in enumerate(tickers_list)})
    result: dict[str, dict[str, object]] = {}
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, binds)
        for ticker, adj_close, close_px, quality in cur.fetchall():
            if ticker is None:
                continue
            price = adj_close if adj_close is not None else (close_px if allow_close else None)
            result[str(ticker).strip().upper()] = {
                "price": price,
                "quality": str(quality or "").upper() if quality else None,
            }
    return result


def fetch_latest_price_before(
    trade_date: _dt.date,
    ticker: str,
    *,
    allow_close: bool,
) -> tuple[_dt.date, float] | None:
    sql = (
        "SELECT trade_date, canon_adj_close_px, canon_close_px "
        "FROM SC_IDX_PRICES_CANON "
        "WHERE ticker = :ticker "
        "AND trade_date < :trade_date "
        "AND (canon_adj_close_px IS NOT NULL OR canon_close_px IS NOT NULL) "
        "ORDER BY trade_date DESC FETCH FIRST 1 ROWS ONLY"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"ticker": ticker, "trade_date": trade_date})
        row = cur.fetchone()
        if not row:
            return None
        prev_date, adj_close, close_px = row
        if isinstance(prev_date, _dt.datetime):
            prev_date = prev_date.date()
        price = adj_close if adj_close is not None else (close_px if allow_close else None)
        if price is None:
            return None
        return prev_date, float(price)


def fetch_existing_levels(start: _dt.date, end: _dt.date) -> dict[_dt.date, float]:
    sql = (
        "SELECT trade_date, level_tr "
        "FROM SC_IDX_LEVELS "
        "WHERE index_code = :index_code "
        "AND trade_date BETWEEN :start_date AND :end_date"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"index_code": INDEX_CODE, "start_date": start, "end_date": end})
        rows = {}
        for trade_date, level in cur.fetchall():
            if isinstance(trade_date, _dt.datetime):
                trade_date = trade_date.date()
            if isinstance(trade_date, _dt.date):
                rows[trade_date] = float(level)
        return rows


def fetch_max_level_date() -> _dt.date | None:
    return _fetch_max_trade_date("SC_IDX_LEVELS", index_code=INDEX_CODE)


def fetch_max_contribution_date() -> _dt.date | None:
    return _fetch_max_trade_date("SC_IDX_CONTRIBUTION_DAILY")


def fetch_max_stats_date() -> _dt.date | None:
    return _fetch_max_trade_date("SC_IDX_STATS_DAILY")


def fetch_calc_completion_max_date() -> _dt.date | None:
    return _completion_floor(
        fetch_max_level_date(),
        fetch_max_contribution_date(),
        fetch_max_stats_date(),
    )


def fetch_constituent_weights(trade_date: _dt.date) -> dict[str, float]:
    sql = (
        "SELECT ticker, weight "
        "FROM SC_IDX_CONSTITUENT_DAILY "
        "WHERE trade_date = :trade_date"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"trade_date": trade_date})
        weights: dict[str, float] = {}
        for ticker, weight in cur.fetchall():
            if ticker is None:
                continue
            try:
                value = float(weight)
            except (TypeError, ValueError):
                continue
            weights[str(ticker).strip().upper()] = value
        return weights


def fetch_last_level_before(date: _dt.date) -> tuple[_dt.date | None, float | None]:
    sql = (
        "SELECT trade_date, level_tr "
        "FROM SC_IDX_LEVELS "
        "WHERE index_code = :index_code "
        "AND trade_date < :trade_date "
        "ORDER BY trade_date DESC FETCH FIRST 1 ROWS ONLY"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"index_code": INDEX_CODE, "trade_date": date})
        row = cur.fetchone()
        if not row:
            return None, None
        trade_date, level = row
        if isinstance(trade_date, _dt.datetime):
            trade_date = trade_date.date()
        return trade_date, float(level)


def fetch_divisor_for_date(date: _dt.date) -> float | None:
    sql = (
        "SELECT divisor "
        "FROM SC_IDX_DIVISOR "
        "WHERE index_code = :index_code "
        "AND effective_date = :effective_date"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"index_code": INDEX_CODE, "effective_date": date})
        row = cur.fetchone()
        if not row or row[0] is None:
            return None
        return float(row[0])


def fetch_level_for_date(date: _dt.date) -> float | None:
    sql = (
        "SELECT level_tr "
        "FROM SC_IDX_LEVELS "
        "WHERE index_code = :index_code "
        "AND trade_date = :trade_date"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"index_code": INDEX_CODE, "trade_date": date})
        row = cur.fetchone()
        if not row or row[0] is None:
            return None
        return float(row[0])


def fetch_latest_rebalance_date(before_date: _dt.date) -> _dt.date | None:
    sql = (
        "SELECT MAX(rebalance_date) "
        "FROM SC_IDX_HOLDINGS "
        "WHERE index_code = :index_code "
        "AND rebalance_date <= :rebalance_date"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"index_code": INDEX_CODE, "rebalance_date": before_date})
        row = cur.fetchone()
        value = row[0] if row else None
        if value is None:
            return None
        if isinstance(value, _dt.datetime):
            return value.date()
        return value


def fetch_holdings_for_rebalance(rebalance_date: _dt.date) -> dict[str, float]:
    sql = (
        "SELECT ticker, shares "
        "FROM SC_IDX_HOLDINGS "
        "WHERE index_code = :index_code "
        "AND rebalance_date = :rebalance_date"
    )
    rows: dict[str, float] = {}
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"index_code": INDEX_CODE, "rebalance_date": rebalance_date})
        for ticker, shares in cur.fetchall():
            if ticker is None or shares is None:
                continue
            cleaned = str(ticker).strip().upper()
            if cleaned:
                rows[cleaned] = float(shares)
    return rows


def fetch_constituent_shares(trade_date: _dt.date) -> dict[str, float]:
    sql = (
        "SELECT ticker, shares "
        "FROM SC_IDX_CONSTITUENT_DAILY "
        "WHERE trade_date = :trade_date "
        "AND shares IS NOT NULL"
    )
    rows: dict[str, float] = {}
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"trade_date": trade_date})
        for ticker, shares in cur.fetchall():
            if ticker is None or shares is None:
                continue
            cleaned = str(ticker).strip().upper()
            if cleaned:
                rows[cleaned] = float(shares)
    return rows


def fetch_trading_days_before(start: _dt.date, limit: int) -> list[_dt.date]:
    sql = (
        "SELECT trade_date FROM ("
        "  SELECT trade_date "
        "  FROM SC_IDX_TRADING_DAYS "
        "  WHERE trade_date < :start_date "
        "  ORDER BY trade_date DESC"
        ") WHERE ROWNUM <= :limit"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"start_date": start, "limit": limit})
        rows = []
        for (trade_date,) in cur.fetchall():
            if isinstance(trade_date, _dt.datetime):
                trade_date = trade_date.date()
            if isinstance(trade_date, _dt.date):
                rows.append(trade_date)
        return list(reversed(rows))


def upsert_holdings(rebalance_date: _dt.date, rows: list[dict], *, insert_only: bool = False) -> None:
    if not rows:
        return
    update = "" if insert_only else (
        "WHEN MATCHED THEN UPDATE SET "
        "  target_weight = :target_weight, "
        "  shares = :shares "
    )
    sql = (
        "MERGE INTO SC_IDX_HOLDINGS dst "
        "USING (SELECT :index_code AS index_code, :rebalance_date AS rebalance_date, :ticker AS ticker FROM dual) src "
        "ON (dst.index_code = src.index_code AND dst.rebalance_date = src.rebalance_date AND dst.ticker = src.ticker) "
        f"{update}"
        "WHEN NOT MATCHED THEN INSERT "
        "  (index_code, rebalance_date, ticker, target_weight, shares) "
        "VALUES (:index_code, :rebalance_date, :ticker, :target_weight, :shares)"
    )
    binds = [
        {
            "index_code": INDEX_CODE,
            "rebalance_date": rebalance_date,
            "ticker": row["ticker"],
            "target_weight": row["target_weight"],
            "shares": row["shares"],
        }
        for row in rows
    ]
    with get_connection() as conn:
        cur = conn.cursor()
        _disable_parallel_dml(conn)
        _executemany_batched(cur, sql, binds)
        conn.commit()


def upsert_divisor(effective_date: _dt.date, divisor: float, reason: str | None = None, *, insert_only: bool = False) -> None:
    update = "" if insert_only else (
        "WHEN MATCHED THEN UPDATE SET "
        "  divisor = :divisor, "
        "  reason = :reason "
    )
    sql = (
        "MERGE INTO SC_IDX_DIVISOR dst "
        "USING (SELECT :index_code AS index_code, :effective_date AS effective_date FROM dual) src "
        "ON (dst.index_code = src.index_code AND dst.effective_date = src.effective_date) "
        f"{update}"
        "WHEN NOT MATCHED THEN INSERT "
        "  (index_code, effective_date, divisor, reason) "
        "VALUES (:index_code, :effective_date, :divisor, :reason)"
    )
    with get_connection() as conn:
        cur = conn.cursor()
        _disable_parallel_dml(conn)
        cur.execute(
            sql,
            {
                "index_code": INDEX_CODE,
                "effective_date": effective_date,
                "divisor": divisor,
                "reason": reason,
            },
        )
        conn.commit()


def upsert_levels(rows: list[dict], *, insert_only: bool = False) -> None:
    if not rows:
        return
    update = "" if insert_only else (
        "WHEN MATCHED THEN UPDATE SET "
        "  level_tr = :level_tr, "
        "  computed_at = SYSTIMESTAMP "
    )
    sql = (
        "MERGE INTO SC_IDX_LEVELS dst "
        "USING (SELECT :index_code AS index_code, :trade_date AS trade_date FROM dual) src "
        "ON (dst.index_code = src.index_code AND dst.trade_date = src.trade_date) "
        f"{update}"
        "WHEN NOT MATCHED THEN INSERT "
        "  (index_code, trade_date, level_tr) "
        "VALUES (:index_code, :trade_date, :level_tr)"
    )
    binds = [
        {
            "index_code": INDEX_CODE,
            "trade_date": row["trade_date"],
            "level_tr": row["level_tr"],
        }
        for row in rows
    ]
    with get_connection() as conn:
        cur = conn.cursor()
        _disable_parallel_dml(conn)
        _executemany_batched(cur, sql, binds)
        conn.commit()


def upsert_constituent_daily(rows: list[dict], *, insert_only: bool = False) -> None:
    if not rows:
        return
    update = "" if insert_only else (
        "WHEN MATCHED THEN UPDATE SET "
        "  rebalance_date = :rebalance_date, "
        "  shares = :shares, "
        "  price_used = :price_used, "
        "  market_value = :market_value, "
        "  weight = :weight, "
        "  price_quality = :price_quality, "
        "  computed_at = SYSTIMESTAMP "
    )
    sql = (
        "MERGE INTO SC_IDX_CONSTITUENT_DAILY dst "
        "USING (SELECT :trade_date AS trade_date, :ticker AS ticker FROM dual) src "
        "ON (dst.trade_date = src.trade_date AND dst.ticker = src.ticker) "
        f"{update}"
        "WHEN NOT MATCHED THEN INSERT "
        "  (trade_date, ticker, rebalance_date, shares, price_used, market_value, weight, price_quality) "
        "VALUES (:trade_date, :ticker, :rebalance_date, :shares, :price_used, :market_value, :weight, :price_quality)"
    )
    binds = [
        {
            "trade_date": row["trade_date"],
            "ticker": row["ticker"],
            "rebalance_date": row["rebalance_date"],
            "shares": row["shares"],
            "price_used": row["price_used"],
            "market_value": row["market_value"],
            "weight": row["weight"],
            "price_quality": row["price_quality"],
        }
        for row in rows
    ]
    with get_connection() as conn:
        cur = conn.cursor()
        _disable_parallel_dml(conn)
        _executemany_batched(cur, sql, binds)
        conn.commit()


def upsert_contribution_daily(rows: list[dict], *, insert_only: bool = False) -> None:
    if not rows:
        return
    update = "" if insert_only else (
        "WHEN MATCHED THEN UPDATE SET "
        "  weight_prev = :weight_prev, "
        "  ret_1d = :ret_1d, "
        "  contribution = :contribution, "
        "  computed_at = SYSTIMESTAMP "
    )
    sql = (
        "MERGE INTO SC_IDX_CONTRIBUTION_DAILY dst "
        "USING (SELECT :trade_date AS trade_date, :ticker AS ticker FROM dual) src "
        "ON (dst.trade_date = src.trade_date AND dst.ticker = src.ticker) "
        f"{update}"
        "WHEN NOT MATCHED THEN INSERT "
        "  (trade_date, ticker, weight_prev, ret_1d, contribution) "
        "VALUES (:trade_date, :ticker, :weight_prev, :ret_1d, :contribution)"
    )
    binds = [
        {
            "trade_date": row["trade_date"],
            "ticker": row["ticker"],
            "weight_prev": row["weight_prev"],
            "ret_1d": row["ret_1d"],
            "contribution": row["contribution"],
        }
        for row in rows
    ]
    with get_connection() as conn:
        cur = conn.cursor()
        _disable_parallel_dml(conn)
        _executemany_batched(cur, sql, binds)
        conn.commit()


def upsert_stats_daily(rows: list[dict], *, insert_only: bool = False) -> None:
    if not rows:
        return
    update = "" if insert_only else (
        "WHEN MATCHED THEN UPDATE SET "
        "  level_tr = :level_tr, "
        "  ret_1d = :ret_1d, "
        "  ret_5d = :ret_5d, "
        "  ret_20d = :ret_20d, "
        "  vol_20d = :vol_20d, "
        "  max_drawdown_252d = :max_drawdown_252d, "
        "  n_constituents = :n_constituents, "
        "  n_imputed = :n_imputed, "
        "  top5_weight = :top5_weight, "
        "  herfindahl = :herfindahl, "
        "  computed_at = SYSTIMESTAMP "
    )
    sql = (
        "MERGE INTO SC_IDX_STATS_DAILY dst "
        "USING (SELECT :trade_date AS trade_date FROM dual) src "
        "ON (dst.trade_date = src.trade_date) "
        f"{update}"
        "WHEN NOT MATCHED THEN INSERT "
        "  (trade_date, level_tr, ret_1d, ret_5d, ret_20d, vol_20d, max_drawdown_252d, "
        "   n_constituents, n_imputed, top5_weight, herfindahl) "
        "VALUES (:trade_date, :level_tr, :ret_1d, :ret_5d, :ret_20d, :vol_20d, :max_drawdown_252d, "
        "   :n_constituents, :n_imputed, :top5_weight, :herfindahl)"
    )
    binds = [
        {
            "trade_date": row["trade_date"],
            "level_tr": row.get("level_tr"),
            "ret_1d": row.get("ret_1d"),
            "ret_5d": row.get("ret_5d"),
            "ret_20d": row.get("ret_20d"),
            "vol_20d": row.get("vol_20d"),
            "max_drawdown_252d": row.get("max_drawdown_252d"),
            "n_constituents": row.get("n_constituents"),
            "n_imputed": row.get("n_imputed"),
            "top5_weight": row.get("top5_weight"),
            "herfindahl": row.get("herfindahl"),
        }
        for row in rows
    ]
    with get_connection() as conn:
        cur = conn.cursor()
        _disable_parallel_dml(conn)
        _executemany_batched(cur, sql, binds)
        conn.commit()


def delete_index_range(start: _dt.date, end: _dt.date) -> None:
    tables = [
        "SC_IDX_LEVELS",
        "SC_IDX_CONSTITUENT_DAILY",
        "SC_IDX_CONTRIBUTION_DAILY",
        "SC_IDX_STATS_DAILY",
    ]
    with get_connection() as conn:
        cur = conn.cursor()
        _disable_parallel_dml(conn)
        for table in tables:
            cur.execute(
                f"DELETE FROM {table} WHERE trade_date BETWEEN :start_date AND :end_date",
                {"start_date": start, "end_date": end},
            )
        conn.commit()


def delete_holdings_divisor(rebalance_dates: Iterable[_dt.date]) -> None:
    dates = list(rebalance_dates)
    if not dates:
        return
    placeholders = ",".join(f":d{i}" for i in range(len(dates)))
    binds = {f"d{i}": d for i, d in enumerate(dates)}
    binds["index_code"] = INDEX_CODE
    with get_connection() as conn:
        cur = conn.cursor()
        _disable_parallel_dml(conn)
        cur.execute(
            f"DELETE FROM SC_IDX_HOLDINGS WHERE index_code = :index_code AND rebalance_date IN ({placeholders})",
            binds,
        )
        cur.execute(
            f"DELETE FROM SC_IDX_DIVISOR WHERE index_code = :index_code AND effective_date IN ({placeholders})",
            binds,
        )
        conn.commit()


__all__ = [
    "INDEX_CODE",
    "fetch_trading_days",
    "fetch_max_trading_day",
    "fetch_port_dates",
    "fetch_universe",
    "fetch_prices",
    "fetch_latest_price_before",
    "fetch_existing_levels",
    "fetch_max_level_date",
    "fetch_max_contribution_date",
    "fetch_max_stats_date",
    "fetch_calc_completion_max_date",
    "fetch_constituent_weights",
    "fetch_last_level_before",
    "fetch_divisor_for_date",
    "fetch_level_for_date",
    "fetch_latest_rebalance_date",
    "fetch_holdings_for_rebalance",
    "fetch_constituent_shares",
    "fetch_trading_days_before",
    "upsert_holdings",
    "upsert_divisor",
    "upsert_levels",
    "upsert_constituent_daily",
    "upsert_contribution_daily",
    "upsert_stats_daily",
    "delete_index_range",
    "delete_holdings_divisor",
]
