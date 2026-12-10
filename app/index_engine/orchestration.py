from __future__ import annotations

import argparse
import datetime as _dt
import fcntl
import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Protocol, TypedDict

from langgraph.graph import END, START, StateGraph

REPO_ROOT = Path(__file__).resolve().parents[2]
APP_ROOT = REPO_ROOT / "app"
for path in (REPO_ROOT, APP_ROOT):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

from db_helper import get_connection
from index_engine import db as engine_db
from index_engine import local_work
from index_engine import db_index_calc
from index_engine import db_portfolio_analytics
from index_engine.alert_state import evaluate_alert_gate, mark_alert_sent
from index_engine.alerts import send_email_result, smtp_configuration_status
from index_engine.run_log import fetch_calls_used_today, finish_run, start_run
from index_engine.run_report import (
    build_pipeline_run_summary,
    format_pipeline_terminal_report,
    write_pipeline_run_artifacts,
)
from tools.index_engine.env_loader import load_default_env
from tools.index_engine.oracle_preflight import (
    collect_wallet_diagnostics,
    format_wallet_diagnostics,
    probe_oracle_user,
)
from tools.index_engine.pipeline_health import collect_health_snapshot, write_health_artifact
from tools.index_engine.pipeline_state import PipelineStateStore

PIPELINE_NAME = "sc_idx_pipeline"
BASE_DATE = _dt.date(2025, 1, 2)
TRANSIENT_ORA_CODES = {"ORA-12545", "ORA-29002"}
DEFAULT_REPORT_DIR = REPO_ROOT / "tools" / "audit" / "output" / "pipeline_runs"
DEFAULT_TELEMETRY_DIR = REPO_ROOT / "tools" / "audit" / "output" / "pipeline_telemetry"
STAGE_SEQUENCE = [
    "preflight_oracle",
    "acquire_lock",
    "determine_target_dates",
    "readiness_probe",
    "ingest_prices",
    "completeness_check",
    "imputation_or_replacement",
    "calc_index",
    "portfolio_analytics",
    "generate_run_report",
    "decide_alerts",
    "emit_telemetry",
    "persist_terminal_status",
    "release_lock",
]
TERMINAL_SHORT_STATUS = {
    "success": "OK",
    "success_with_degradation": "DEGRADED",
    "clean_skip": "SKIP",
    "failed": "ERROR",
    "blocked": "BLOCKED",
}
SHORT_TO_TERMINAL_STATUS = {value: key for key, value in TERMINAL_SHORT_STATUS.items()}
PROVIDER_DAILY_QUOTA_REMEDIATION = "Wait for the verified daily credit allowance to reset, then rerun."
PROVIDER_MINUTE_RATE_REMEDIATION = (
    "Wait for the provider minute-rate window to clear or reduce provider call pacing, then rerun once."
)


class StagePolicy(TypedDict):
    max_attempts: int
    backoff_base_sec: float


class PipelineStageResult(TypedDict, total=False):
    stage: str
    status: Literal["OK", "DEGRADED", "SKIP", "FAILED", "BLOCKED"]
    detail: str | None
    detail_json: dict[str, Any]
    error: str | None
    error_token: str | None
    remediation: str | None
    retryable: bool
    attempts: int
    started_at: str
    ended_at: str
    duration_sec: float
    counts: dict[str, Any]
    warnings: list[str]


class PipelineGraphState(TypedDict, total=False):
    run_id: str
    run_date: str
    started_at: str
    resume: bool
    restart: bool
    smoke: bool
    skip_ingest: bool
    smoke_scenario: str
    terminal_status: Literal[
        "success", "success_with_degradation", "clean_skip", "failed", "blocked"
    ] | None
    status_reason: str | None
    root_cause: str | None
    remediation: str | None
    warnings: list[str]
    stage_results: dict[str, PipelineStageResult]
    context: dict[str, Any]
    report: dict[str, Any]
    alert: dict[str, Any]
    telemetry: dict[str, Any]


class PipelineRuntime(Protocol):
    state_store: PipelineStateStore
    report_dir: Path
    telemetry_dir: Path

    def policy_for_stage(self, stage_name: str) -> StagePolicy:
        ...

    def preflight_oracle(self, state: PipelineGraphState) -> dict[str, Any]:
        ...

    def acquire_lock(self, state: PipelineGraphState) -> dict[str, Any]:
        ...

    def determine_target_dates(self, state: PipelineGraphState) -> dict[str, Any]:
        ...

    def readiness_probe(self, state: PipelineGraphState) -> dict[str, Any]:
        ...

    def ingest_prices(self, state: PipelineGraphState) -> dict[str, Any]:
        ...

    def completeness_check(self, state: PipelineGraphState) -> dict[str, Any]:
        ...

    def imputation_or_replacement(self, state: PipelineGraphState) -> dict[str, Any]:
        ...

    def calc_index(self, state: PipelineGraphState) -> dict[str, Any]:
        ...

    def portfolio_analytics(self, state: PipelineGraphState) -> dict[str, Any]:
        ...

    def release_lock(self, state: PipelineGraphState) -> dict[str, Any]:
        ...


def _utc_now() -> _dt.datetime:
    return _dt.datetime.now(_dt.timezone.utc)


def _iso_now() -> str:
    return _utc_now().isoformat()


def _safe_json_default(value: Any) -> Any:
    if isinstance(value, (_dt.datetime, _dt.date)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    return str(value)


def _json_dumps(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, default=_safe_json_default)


def _json_loads(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        value = json.loads(raw)
    except Exception:
        return {"raw": raw}
    return value if isinstance(value, dict) else {"value": value}


def _git_head() -> str | None:
    try:
        proc = subprocess.run(
            ["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"],
            check=False,
            capture_output=True,
            text=True,
        )
    except Exception:
        return None
    if proc.returncode != 0:
        return None
    value = proc.stdout.strip()
    return value or None


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name, str(default)).strip()
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name, str(default)).strip()
    try:
        return float(raw)
    except ValueError:
        return default


def _append_warning(state: PipelineGraphState, warning: str) -> None:
    warnings = list(state.get("warnings") or [])
    if warning not in warnings:
        warnings.append(warning)
    state["warnings"] = warnings


def _mark_terminal(
    state: PipelineGraphState,
    *,
    terminal_status: Literal[
        "success", "success_with_degradation", "clean_skip", "failed", "blocked"
    ],
    status_reason: str | None = None,
    root_cause: str | None = None,
    remediation: str | None = None,
) -> None:
    state["terminal_status"] = terminal_status
    if status_reason:
        state["status_reason"] = status_reason
    if root_cause:
        state["root_cause"] = root_cause
    if remediation:
        state["remediation"] = remediation


def _normalize_stage_status(raw: str | None) -> Literal["OK", "DEGRADED", "SKIP", "FAILED", "BLOCKED"]:
    value = (raw or "FAILED").strip().upper()
    if value not in {"OK", "DEGRADED", "SKIP", "FAILED", "BLOCKED"}:
        return "FAILED"
    return value  # type: ignore[return-value]


def _is_oracle_transient_error(exc: Exception | str) -> bool:
    message = str(exc)
    return any(code in message for code in TRANSIENT_ORA_CODES)


def _is_oracle_blocker(error_text: str) -> bool:
    blocker_tokens = (
        "ORA-28759",
        "ORA-01017",
        "DPY-4011",
        "DPY-4027",
        "missing oracle credentials",
        "wallet",
        "permission denied",
    )
    lower = error_text.lower()
    return any(token.lower() in lower for token in blocker_tokens)


def _coerce_date(value: Any) -> _dt.date | None:
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        return value.date()
    if isinstance(value, _dt.date):
        return value
    if isinstance(value, str):
        try:
            return _dt.date.fromisoformat(value)
        except ValueError:
            return None
    return None


def _context_trading_days(
    context: dict[str, Any],
    *,
    default_end: _dt.date | None = None,
) -> list[_dt.date]:
    raw_days = context.get("trading_days")
    if isinstance(raw_days, list):
        parsed_days = sorted({_coerce_date(day) for day in raw_days if _coerce_date(day) is not None})
        if parsed_days:
            return parsed_days

    upper_bound = (
        _coerce_date(context.get("calendar_max_date"))
        or _coerce_date(context.get("candidate_end_date"))
        or _coerce_date(context.get("ready_end_date"))
        or _coerce_date(context.get("expected_target_date"))
        or _coerce_date(context.get("calc_end_date"))
        or _coerce_date(context.get("levels_max_after"))
        or default_end
    )
    if upper_bound is None:
        return []
    return engine_db.fetch_trading_days(BASE_DATE, upper_bound)


def _fetch_scalar(sql: str, binds: dict[str, Any] | None = None) -> Any:
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, binds or {})
        row = cur.fetchone()
        return row[0] if row else None


def _fetch_recent_terminal_history(limit: int = 5) -> list[str]:
    sql = (
        "SELECT status FROM ("
        "  SELECT status "
        "  FROM SC_IDX_JOB_RUNS "
        "  WHERE job_name = :job_name "
        "    AND status IS NOT NULL "
        "  ORDER BY started_at DESC"
        ") WHERE ROWNUM <= :limit"
    )
    try:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute(sql, {"job_name": PIPELINE_NAME, "limit": max(1, limit)})
            rows = cur.fetchall() or []
    except Exception:
        return []

    history: list[str] = []
    for row in rows:
        raw = str(row[0] or "").strip().upper()
        mapped = SHORT_TO_TERMINAL_STATUS.get(raw)
        if mapped:
            history.append(mapped)
    return history


def _leading_status_count(history: list[str], status: str) -> int:
    count = 0
    for item in history:
        if item != status:
            break
        count += 1
    return count


def _query_calc_counts(start_date: _dt.date, end_date: _dt.date) -> dict[str, int | None]:
    binds = {"start_date": start_date, "end_date": end_date}
    return {
        "levels_rows": int(
            _fetch_scalar(
                "SELECT COUNT(*) FROM SC_IDX_LEVELS WHERE index_code = 'TECH100' "
                "AND trade_date BETWEEN :start_date AND :end_date",
                binds,
            )
            or 0
        ),
        "constituent_rows": int(
            _fetch_scalar(
                "SELECT COUNT(*) FROM SC_IDX_CONSTITUENT_DAILY "
                "WHERE trade_date BETWEEN :start_date AND :end_date",
                binds,
            )
            or 0
        ),
        "contribution_rows": int(
            _fetch_scalar(
                "SELECT COUNT(*) FROM SC_IDX_CONTRIBUTION_DAILY "
                "WHERE trade_date BETWEEN :start_date AND :end_date",
                binds,
            )
            or 0
        ),
        "stats_rows": int(
            _fetch_scalar(
                "SELECT COUNT(*) FROM SC_IDX_STATS_DAILY "
                "WHERE trade_date BETWEEN :start_date AND :end_date",
                binds,
            )
            or 0
        ),
    }


def _fetch_current_max_stats_date() -> _dt.date | None:
    return _coerce_date(_fetch_scalar("SELECT MAX(trade_date) FROM SC_IDX_STATS_DAILY"))


def _fetch_current_max_portfolio_date() -> _dt.date | None:
    return _coerce_date(_fetch_scalar("SELECT MAX(trade_date) FROM SC_IDX_PORTFOLIO_ANALYTICS_DAILY"))


def _query_portfolio_counts(start_date: _dt.date, end_date: _dt.date) -> dict[str, int | None]:
    binds = {"start_date": start_date, "end_date": end_date}
    return {
        "portfolio_analytics_rows": int(
            _fetch_scalar(
                "SELECT COUNT(*) FROM SC_IDX_PORTFOLIO_ANALYTICS_DAILY "
                "WHERE trade_date BETWEEN :start_date AND :end_date",
                binds,
            )
            or 0
        ),
        "portfolio_position_rows": int(
            _fetch_scalar(
                "SELECT COUNT(*) FROM SC_IDX_PORTFOLIO_POSITION_DAILY "
                "WHERE trade_date BETWEEN :start_date AND :end_date",
                binds,
            )
            or 0
        ),
        "portfolio_optimizer_rows": int(
            _fetch_scalar(
                "SELECT COUNT(*) FROM SC_IDX_PORTFOLIO_OPT_INPUTS "
                "WHERE trade_date BETWEEN :start_date AND :end_date",
                binds,
            )
            or 0
        ),
    }


def _select_next_missing_trading_day(
    trading_days: list[_dt.date],
    max_level_date: _dt.date | None,
) -> _dt.date | None:
    for day in trading_days:
        if max_level_date is None or day > max_level_date:
            return day
    return None


def _eligible_probe_window(
    trading_days: list[_dt.date],
    candidate_end: _dt.date,
    *,
    lookback_days: int,
) -> list[_dt.date]:
    eligible = [day for day in trading_days if day <= candidate_end]
    if lookback_days <= 0:
        return eligible
    return eligible[-lookback_days:]


READINESS_PROBE_SYMBOLS_ENV = "SC_IDX_READINESS_PROBE_SYMBOLS"


def _provider_rate_limit_error(exc: Exception) -> bool:
    text = str(exc).lower()
    return (
        "market_data_http_error:429" in text
        or "rate_limited" in text
        or "rate limit" in text
        or "credit" in text
        or "quota" in text
    )


def _provider_issue(exc: Exception) -> str:
    """Only stable categories cross the provider/report boundary."""
    text = str(exc).lower()
    if "not configured" in text or "unknown url type" in text:
        return "provider_configuration"
    if any(word in text for word in ("401", "403", "api key", "apikey", "unauthorized", "authentication")):
        return "provider_authentication"
    if _provider_rate_limit_error(exc):
        return "provider_rate_limited"
    if isinstance(exc, TimeoutError) or "timed out" in text or "timeout" in text:
        return "provider_timeout"
    if isinstance(exc, (ValueError, TypeError, AttributeError)) or "market_data_invalid" in text:
        return "provider_invalid_response"
    if "url_error" in text or isinstance(exc, ConnectionError):
        return "provider_network_failure"
    if any(f"http_error:{code}" in text for code in (500, 502, 503, 504)):
        return "provider_service_unavailable"
    return "provider_usage_unavailable"


def _provider_no_data_error(exc: Exception) -> bool:
    text = str(exc).lower()
    return "no data" in text or "not ready" in text or "404" in text or "market_data_http_error:400" in text


def _estimate_ingest_provider_calls(
    trading_days: list[_dt.date],
    start_date: _dt.date | None,
    end_date: _dt.date | None,
) -> int:
    if start_date is None or end_date is None or start_date > end_date:
        return 0
    impacted: set[str] = set()
    for day in trading_days:
        if start_date <= day <= end_date:
            impacted.update(engine_db.fetch_impacted_tickers_for_trade_date(day))
    if impacted:
        return len(impacted)
    return len(engine_db.fetch_distinct_tech100_tickers())


def _provider_budget_block_result(
    *,
    reason: str,
    usage_current: Any = None,
    usage_limit: Any = None,
    usage_remaining: Any = None,
    daily_used: Any = None,
    daily_limit: Any = None,
    daily_remaining: Any = None,
    minute_used: Any = None,
    minute_limit: Any = None,
    minute_remaining: Any = None,
    safety_buffer: int,
    max_provider_calls: int,
    configured_daily_limit: int,
    daily_buffer: int,
    remaining_daily: int,
    required_provider_calls: int | None = None,
    context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if daily_used is None:
        daily_used = usage_current
    if daily_limit is None:
        daily_limit = usage_limit
    if daily_remaining is None:
        daily_remaining = usage_remaining
    counts = {
        "provider_usage_current": daily_used,
        "provider_usage_limit": daily_limit,
        "provider_usage_remaining": daily_remaining,
        "provider_daily_used": daily_used,
        "provider_daily_limit": daily_limit,
        "provider_daily_remaining": daily_remaining,
        "provider_credit_safety_buffer": safety_buffer,
        "provider_minute_used": minute_used,
        "provider_minute_limit": minute_limit,
        "provider_minute_remaining": minute_remaining,
        "max_provider_calls": max_provider_calls,
        "daily_limit": configured_daily_limit,
        "daily_buffer": daily_buffer,
        "remaining_daily": remaining_daily,
    }
    if required_provider_calls is not None:
        counts["required_provider_calls"] = required_provider_calls
    result_context = dict(context or {})
    result_context.update(counts)
    issue = result_context.get("provider_usage_error") or reason
    remediation = {
        "provider_rate_limited": PROVIDER_MINUTE_RATE_REMEDIATION,
        "quota_exhausted": PROVIDER_DAILY_QUOTA_REMEDIATION,
        "quota_safety_buffer": "Wait until verified daily credits exceed the reserved buffer.",
        "run_budget_insufficient": "Retry when the configured safe call budget can cover the required work.",
        "provider_timeout": "Retry the usage check after provider connectivity recovers.",
        "provider_network_failure": "Check network connectivity to the usage endpoint and retry.",
        "provider_service_unavailable": "Retry after the provider usage service recovers.",
        "provider_authentication": "Verify the configured provider credentials and usage endpoint permissions.",
        "provider_configuration": "Verify the required endpoint and credential configuration.",
        "provider_invalid_response": "Inspect the usage response format and required daily credit fields.",
    }.get(issue, "Verify connectivity and availability of the provider usage endpoint, then retry.")
    return {
        "status": "BLOCKED",
        "detail": reason,
        "error": reason,
        "error_token": reason,
        "counts": counts,
        "context": result_context,
        "remediation": remediation,
        "retryable": False,
    }


def _readiness_probe_symbols(default_symbol: str) -> list[str]:
    raw_symbols = os.getenv(READINESS_PROBE_SYMBOLS_ENV) or default_symbol
    symbols = [symbol.strip().upper() for symbol in raw_symbols.split(",") if symbol.strip()]
    tickers = [symbol.strip().upper() for symbol in (os.getenv("SC_IDX_TICKERS") or "").split(",") if symbol.strip()]
    ordered: list[str] = []
    for symbol in symbols + tickers[:3]:
        if symbol and symbol not in ordered:
            ordered.append(symbol)
    return ordered or [default_symbol]


def _provider_symbol_readiness_status(provider: Any, probe_symbol: str, day: _dt.date) -> Literal["OK", "NO_DATA"]:
    fetch_single_day_bar = getattr(provider, "fetch_single_day_bar", None)
    if callable(fetch_single_day_bar):
        try:
            rows = fetch_single_day_bar(probe_symbol, day)
        except Exception as exc:
            if _provider_no_data_error(exc):
                rows = []
            else:
                raise
        if rows:
            return "OK"

    has_eod_for_date = getattr(provider, "has_eod_for_date", None)
    if callable(has_eod_for_date):
        try:
            return "OK" if has_eod_for_date(probe_symbol, day) else "NO_DATA"
        except Exception as exc:
            if _provider_no_data_error(exc):
                return "NO_DATA"
            raise

    return "NO_DATA"


def _provider_readiness_status(
    provider: Any,
    probe_symbols: str | list[str],
    day: _dt.date,
) -> Literal["OK", "NO_DATA"]:
    symbols = [probe_symbols] if isinstance(probe_symbols, str) else list(probe_symbols)
    errors: list[Exception] = []
    for symbol in symbols:
        try:
            status = _provider_symbol_readiness_status(provider, symbol, day)
        except Exception as exc:
            if _provider_rate_limit_error(exc):
                raise
            errors.append(exc)
            continue
        if status == "OK":
            return "OK"
    if errors and not symbols:
        raise errors[-1]
    if errors and len(errors) == len(symbols):
        raise errors[-1]
    return "NO_DATA"


def _provider_verified_synthetic_days(
    provider: Any,
    probe_symbols: str | list[str],
    synthetic_days: list[_dt.date],
) -> tuple[list[_dt.date], list[_dt.date]]:
    verified: list[_dt.date] = []
    skipped: list[_dt.date] = []
    for day in synthetic_days:
        if _provider_readiness_status(provider, probe_symbols, day) == "OK":
            verified.append(day)
        else:
            skipped.append(day)
    return verified, skipped


def _report_root_cause(state: PipelineGraphState) -> str | None:
    if state.get("root_cause"):
        return state["root_cause"]
    for stage_name in STAGE_SEQUENCE:
        result = (state.get("stage_results") or {}).get(stage_name)
        if not result:
            continue
        if result.get("status") in {"FAILED", "BLOCKED"}:
            return result.get("error_token") or stage_name
    return None


def _derive_terminal_status(
    state: PipelineGraphState,
) -> Literal["success", "success_with_degradation", "clean_skip", "failed", "blocked"]:
    terminal_status = state.get("terminal_status")
    if terminal_status:
        return terminal_status
    results = state.get("stage_results") or {}
    statuses = {result.get("status") for result in results.values()}
    if "BLOCKED" in statuses:
        return "blocked"
    if "FAILED" in statuses:
        return "failed"
    if "DEGRADED" in statuses or state.get("warnings"):
        return "success_with_degradation"
    if statuses and statuses.issubset({"SKIP"}):
        return "clean_skip"
    return "success"


def _exit_code_for_terminal(
    terminal_status: Literal["success", "success_with_degradation", "clean_skip", "failed", "blocked"],
) -> int:
    if terminal_status in {"success", "success_with_degradation", "clean_skip"}:
        return 0
    if terminal_status == "blocked":
        return 2
    return 1


@dataclass
class PipelineArgs:
    resume: bool = True
    restart: bool = False
    report_dir: Path | None = None
    smoke: bool = False
    smoke_scenario: str = "success"
    skip_ingest: bool = False


class SCIdxPipelineRuntime:
    def __init__(
        self,
        *,
        report_dir: Path | None = None,
        telemetry_dir: Path | None = None,
        lock_path: Path | None = None,
        state_store: PipelineStateStore | None = None,
    ) -> None:
        load_default_env()
        self.state_store = state_store or PipelineStateStore(pipeline_name=PIPELINE_NAME)
        self.report_dir = report_dir or DEFAULT_REPORT_DIR
        self.telemetry_dir = telemetry_dir or DEFAULT_TELEMETRY_DIR
        self.lock_path = lock_path or Path("/tmp/sc_idx_pipeline.lock")
        self._lock_handle: Any = None

    def _load_run_daily_module(self):
        from tools.index_engine import run_daily

        return run_daily

    def _load_ingest_module(self):
        from tools.index_engine import ingest_prices

        return ingest_prices

    def _load_calc_module(self):
        from tools.index_engine import calc_index

        return calc_index

    def _load_portfolio_analytics_module(self):
        from tools.index_engine import build_portfolio_analytics

        return build_portfolio_analytics

    def _load_completeness_module(self):
        from tools.index_engine import check_price_completeness

        return check_price_completeness

    def _load_impute_module(self):
        from tools.index_engine import impute_missing_prices

        return impute_missing_prices

    def policy_for_stage(self, stage_name: str) -> StagePolicy:
        oracle_attempts = max(1, _env_int("SC_IDX_ORACLE_RETRY_ATTEMPTS", 3))
        oracle_backoff = max(0.0, _env_float("SC_IDX_ORACLE_RETRY_BASE_SEC", 1.0))
        stage_specific = {
            "preflight_oracle": {"max_attempts": oracle_attempts, "backoff_base_sec": oracle_backoff},
            "determine_target_dates": {"max_attempts": min(3, oracle_attempts), "backoff_base_sec": oracle_backoff},
            "ingest_prices": {"max_attempts": 2, "backoff_base_sec": 1.0},
            "completeness_check": {"max_attempts": 2, "backoff_base_sec": oracle_backoff},
            "imputation_or_replacement": {"max_attempts": 2, "backoff_base_sec": oracle_backoff},
            "calc_index": {"max_attempts": 2, "backoff_base_sec": oracle_backoff},
            "portfolio_analytics": {"max_attempts": 2, "backoff_base_sec": oracle_backoff},
        }
        return stage_specific.get(stage_name, {"max_attempts": 1, "backoff_base_sec": 0.0})

    def preflight_oracle(self, state: PipelineGraphState) -> dict[str, Any]:
        try:
            oracle_user = probe_oracle_user()
            return {
                "status": "OK",
                "detail": f"oracle_user={oracle_user}",
                "counts": {"oracle_user": oracle_user},
                "context": {"oracle_user": oracle_user},
            }
        except Exception as exc:
            diagnostics = format_wallet_diagnostics(collect_wallet_diagnostics())
            artifact = self.report_dir.parent / f"oracle_preflight_{state['run_id']}.txt"
            artifact.parent.mkdir(parents=True, exist_ok=True)
            artifact.write_text(diagnostics + "\n", encoding="utf-8")
            error_text = str(exc)
            blocked = _is_oracle_blocker(error_text)
            return {
                "status": "BLOCKED" if blocked else "FAILED",
                "detail": "oracle_preflight_failed",
                "error": error_text,
                "error_token": "oracle_preflight_failed",
                "retryable": _is_oracle_transient_error(exc) and not blocked,
                "remediation": "Run `python3 tools/oracle/preflight_oracle.py` on VM1 and fix wallet or DB env access.",
                "counts": {"diagnostic_artifact": str(artifact)},
            }

    def acquire_lock(self, state: PipelineGraphState) -> dict[str, Any]:
        if self._lock_handle is not None:
            return {"status": "OK", "detail": "lock_already_held"}
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        handle = self.lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            handle.close()
            return {
                "status": "BLOCKED",
                "detail": f"lock_busy:{self.lock_path}",
                "error": "another sc_idx_pipeline run is active",
                "error_token": "lock_busy",
                "remediation": "Wait for the active run to conclude, then rerun the pipeline once.",
            }
        self._lock_handle = handle
        return {"status": "OK", "detail": f"lock_path={self.lock_path}"}

    def determine_target_dates(self, state: PipelineGraphState) -> dict[str, Any]:
        today = _utc_now().date()
        days = local_work.calendar_window(today)
        plan = local_work.assess(days, _env_int("SC_IDX_IMPUTED_REPLACEMENT_DAYS", 30)) if days else {}
        optional = bool(plan.get("replacement_pending"))
        db_only = bool(plan) and not plan["price_gap"]
        maintenance_enabled = not state.get("skip_ingest") and _env_int("SC_IDX_IMPUTED_REPLACEMENT_LIMIT", 10) > 0
        if db_only and (not optional or not maintenance_enabled):
            if optional:
                return self._local_result(plan, deferred="replacement_deferred")
            return self._local_result(plan)

        result = self._provider_target_dates(state, today, plan)
        blocked = result["status"] == "BLOCKED"
        if blocked and db_only:
            result = self._local_result(plan, deferred=result["error_token"], budget=result)
        elif blocked:
            # Recover independently priced sessions before a mandatory provider
            # gate. Keep the original block as the final outcome of this run.
            if not plan:
                cached_days = engine_db.fetch_trading_days(BASE_DATE, today - _dt.timedelta(days=1))
                if cached_days:
                    plan = local_work.assess(cached_days, _env_int("SC_IDX_IMPUTED_REPLACEMENT_DAYS", 30))
            gap = plan.get("price_gap")
            prefix = [day for day in plan.get("trading_days", []) if not gap or day < gap]
            if prefix:
                independent = {}
                for key in ("calc_gap", "portfolio_gap"):
                    day = plan.get(key)
                    independent[key] = day if day and day <= prefix[-1] else None
                if any(independent.values()):
                    deferred = {"error_token": result["error_token"], "remediation": result["remediation"]}
                    local = {**plan, **independent, "trading_days": prefix, "recovery_end": prefix[-1],
                             "deferred_provider_block": deferred}
                    result = self._local_result(local, deferred=deferred["error_token"], budget=result)
        context = {**plan, **result.get("context", {}), "provider_access_required": True,
                   "provider_usage_checked": True}
        if days:
            context["expected_target_date"] = days[-1]
        if not days and (blocked or (plan and context["calendar_max_date"] < local_work.calendar_guard(today))):
            context["calendar_unverified"] = True
            if result["status"] == "OK":
                result["status"] = "DEGRADED"
            if result["status"] == "DEGRADED":
                result.setdefault("warnings", []).append("calendar_requires_verification")
        end = context.get("recovery_end") or context.get("ready_end_date")
        if end and "trading_days" in context:
            context["trading_days"] = [day for day in context["trading_days"] if day <= end]
        result["context"] = context
        return result

    @staticmethod
    def _local_result(plan, *, deferred=None, budget=None):
        context = {**(budget or {}).get("context", {}), **plan, "provider_access_required": False,
                   "provider_usage_checked": False, "ingest_required": False,
                   "max_provider_calls": 0, "provider_calls_remaining": 0}
        counts = {"provider_calls_used": 0}
        if deferred:
            detail = "partial_database_recovery" if plan.get("deferred_provider_block") else "replacement_deferred"
            return {"status": "DEGRADED", "detail": detail, "warnings": [deferred],
                    "remediation": (budget or {}).get("remediation"), "context": context, "counts": counts}
        if plan["calc_gap"] or plan["portfolio_gap"] or plan["replacement_pending"]:
            return {"status": "OK", "detail": "local_recovery", "context": context, "counts": counts}
        return {"status": "SKIP", "detail": "up_to_date", "terminal_status": "clean_skip",
                "error_token": "up_to_date", "context": context, "counts": counts}

    def _provider_target_dates(self, state, today_utc, plan):
        run_daily = self._load_run_daily_module()
        provider = run_daily._load_provider_module()
        trading_days_module = run_daily._load_trading_days_module()

        probe_symbol = os.getenv(run_daily.PROBE_SYMBOL_ENV, "AAPL")
        usage_current = None
        usage_limit = None
        provider_usage_remaining = None
        minute_used = None
        minute_limit = None
        minute_remaining = None
        warnings: list[str] = []
        try:
            usage = provider.fetch_api_usage()
        except Exception as exc:
            issue = _provider_issue(exc)
            reason = "provider_rate_limited" if issue == "provider_rate_limited" else "provider_usage_unavailable"
            return _provider_budget_block_result(
                reason=reason,
                safety_buffer=_env_int(
                    getattr(run_daily, "PROVIDER_CREDIT_SAFETY_BUFFER_ENV", "SC_IDX_PROVIDER_CREDIT_SAFETY_BUFFER"),
                    getattr(run_daily, "DEFAULT_PROVIDER_CREDIT_SAFETY_BUFFER", 0),
                ),
                max_provider_calls=0,
                configured_daily_limit=_env_int(run_daily.DAILY_LIMIT_ENV, run_daily.DEFAULT_DAILY_LIMIT),
                daily_buffer=_env_int(
                    run_daily.DAILY_BUFFER_ENV,
                    _env_int(run_daily.BUFFER_ENV, run_daily.DEFAULT_BUFFER),
                ),
                remaining_daily=0,
                context={"provider_usage_error": issue},
            )
        usage = usage if isinstance(usage, dict) else {}
        usage_fields = (
            run_daily.normalize_provider_usage(usage, configured_daily_limit=_env_int(run_daily.DAILY_LIMIT_ENV, run_daily.DEFAULT_DAILY_LIMIT))
            if hasattr(run_daily, "normalize_provider_usage")
            else {
                "daily_used": usage.get("daily_current_usage") or usage.get("daily_used"),
                "daily_limit": usage.get("daily_plan_limit") or usage.get("daily_limit"),
                "daily_remaining": None,
                "minute_used": usage.get("minute_current_usage") or usage.get("minute_used"),
                "minute_limit": usage.get("minute_plan_limit") or usage.get("minute_limit"),
                "minute_remaining": None,
            }
        )
        usage_current = usage_fields.get("daily_used")
        usage_limit = usage_fields.get("daily_limit")
        minute_used = usage_fields.get("minute_used")
        minute_limit = usage_fields.get("minute_limit")
        minute_remaining = usage_fields.get("minute_remaining")

        calls_used_today = fetch_calls_used_today("MARKET_DATA")
        daily_limit = _env_int(run_daily.DAILY_LIMIT_ENV, run_daily.DEFAULT_DAILY_LIMIT)
        daily_buffer = _env_int(
            run_daily.DAILY_BUFFER_ENV,
            _env_int(run_daily.BUFFER_ENV, run_daily.DEFAULT_BUFFER),
        )
        remaining_daily, max_provider_calls = run_daily._compute_daily_budget(
            daily_limit=daily_limit,
            daily_buffer=daily_buffer,
            calls_used_today=calls_used_today,
        )
        safety_buffer = _env_int(
            getattr(run_daily, "PROVIDER_CREDIT_SAFETY_BUFFER_ENV", "SC_IDX_PROVIDER_CREDIT_SAFETY_BUFFER"),
            getattr(run_daily, "DEFAULT_PROVIDER_CREDIT_SAFETY_BUFFER", 0),
        )
        per_run_limit = _env_int(
            getattr(run_daily, "MAX_PROVIDER_CALLS_PER_RUN_ENV", "SC_IDX_MAX_PROVIDER_CALLS_PER_RUN"),
            getattr(run_daily, "DEFAULT_MAX_PROVIDER_CALLS_PER_RUN", 50),
        )
        budget_fn = getattr(run_daily, "provider_usage_budget", None)
        if callable(budget_fn):
            provider_usage_remaining, max_provider_calls, budget_stop_reason = budget_fn(
                daily_used=usage_current,
                daily_limit=usage_limit,
                safety_buffer=safety_buffer,
                per_run_limit=per_run_limit,
                daily_budget=max_provider_calls,
            )
        else:
            if usage_current is None or usage_limit is None:
                provider_usage_remaining, max_provider_calls, budget_stop_reason = (
                    None,
                    0,
                    "provider_usage_unavailable",
                )
            else:
                provider_usage_remaining = int(usage_limit) - int(usage_current)
                safe_remaining = provider_usage_remaining - max(0, safety_buffer)
                if provider_usage_remaining <= 0:
                    max_provider_calls, budget_stop_reason = 0, "quota_exhausted"
                elif safe_remaining <= 0:
                    max_provider_calls, budget_stop_reason = 0, "quota_safety_buffer"
                else:
                    max_provider_calls = max(0, min(safe_remaining, per_run_limit, max_provider_calls))
                    budget_stop_reason = None
        if (usage_current is not None and usage_current < 0) or (usage_limit is not None and usage_limit < 0):
            budget_stop_reason, max_provider_calls = "provider_usage_unavailable", 0
        if not budget_stop_reason and max_provider_calls <= 0:
            budget_stop_reason = "run_budget_insufficient"
        if budget_stop_reason:
            return _provider_budget_block_result(
                reason=budget_stop_reason,
                context={"provider_usage_error": "provider_invalid_response"} if budget_stop_reason == "provider_usage_unavailable" else {},
                daily_used=usage_current,
                daily_limit=usage_limit,
                daily_remaining=provider_usage_remaining,
                minute_used=minute_used,
                minute_limit=minute_limit,
                minute_remaining=minute_remaining,
                safety_buffer=safety_buffer,
                max_provider_calls=max_provider_calls,
                configured_daily_limit=daily_limit,
                daily_buffer=daily_buffer,
                remaining_daily=remaining_daily,
            )

        if plan and not plan["price_gap"]:
            result = self._local_result(plan)
            result["context"].update(provider_calls_remaining=max_provider_calls, max_provider_calls=max_provider_calls,
                                     provider_minute_limit=minute_limit, provider_usage_current=usage_current,
                                     provider_usage_limit=usage_limit, provider_usage_remaining=provider_usage_remaining)
            return result

        if plan:
            trading_days = plan["trading_days"]
            candidate_end = plan["expected_target_date"]
            provider_latest = None
            updated = True
        else:
            refresh_attempts = max(1, _env_int(run_daily.TRADING_DAYS_RETRY_ENV, 3))
            refresh_backoff = max(0.0, _env_float(run_daily.TRADING_DAYS_RETRY_BASE_ENV, 1.0))
            try:
                updated, update_error = trading_days_module.update_trading_days_with_retry(
                    auto_extend=True,
                    max_attempts=refresh_attempts,
                    backoff_base_sec=refresh_backoff,
                    allow_cached_on_403=True,
                    allow_cached_on_timeout=True,
                )
            except Exception as exc:
                updated = False
                update_error = str(exc)
            if not updated and update_error:
                category = next((f"market_data_http_error:{code}" for code in (400, 401, 403, 429, 500, 502, 503, 504)
                                 if f"market_data_http_error:{code}" in update_error), _provider_issue(RuntimeError(update_error)))
                warnings.append(f"trading_days_cached:{category}")

            try:
                provider_latest, trading_days, candidate_end = run_daily._resolve_end_date(provider, probe_symbol, today_utc)
            except Exception as exc:
                if _provider_rate_limit_error(exc):
                    return _provider_budget_block_result(
                        reason="provider_rate_limited",
                        daily_used=usage_current,
                        daily_limit=usage_limit,
                        daily_remaining=provider_usage_remaining,
                        minute_used=minute_used,
                        minute_limit=minute_limit,
                        minute_remaining=minute_remaining,
                        safety_buffer=safety_buffer,
                        max_provider_calls=0,
                        configured_daily_limit=daily_limit,
                        daily_buffer=daily_buffer,
                        remaining_daily=remaining_daily,
                        context={"provider_resolution_error": _provider_issue(exc)},
                    )
                raise RuntimeError(_provider_issue(exc)) from None
        if not trading_days:
            return {
                "status": "BLOCKED",
                "detail": "no_trading_days_in_calendar",
                "error": "SC_IDX_TRADING_DAYS is empty",
                "error_token": "no_trading_days_in_calendar",
                "remediation": "Run `python3 tools/index_engine/update_trading_days.py --start 2025-01-02` on VM1.",
            }

        calendar_max = trading_days[-1]
        if plan:
            expected_target_date = candidate_end
            expected_target_source = "oracle_calendar"
            synthetic_days = []
        else:
            expected_target_date, expected_target_source, fallback_trading_days, synthetic_days = (
                run_daily.derive_expected_target_date(
                    provider_latest=provider_latest,
                    today_utc=today_utc,
                    trading_days=trading_days,
                    allow_weekday_fallback=not updated,
                )
            )
        if synthetic_days:
            fallback_probe_symbol = os.getenv(run_daily.PROBE_SYMBOL_ENV, "SPY")
            fallback_probe_symbols = _readiness_probe_symbols(fallback_probe_symbol)[:1]
            try:
                verified_synthetic_days, skipped_synthetic_days = _provider_verified_synthetic_days(
                    provider,
                    fallback_probe_symbols,
                    synthetic_days,
                )
            except Exception as exc:
                if _provider_rate_limit_error(exc):
                    return _provider_budget_block_result(
                        reason="provider_rate_limited",
                        daily_used=usage_current,
                        daily_limit=usage_limit,
                        daily_remaining=provider_usage_remaining,
                        minute_used=minute_used,
                        minute_limit=minute_limit,
                        minute_remaining=minute_remaining,
                        safety_buffer=safety_buffer,
                        max_provider_calls=0,
                        configured_daily_limit=daily_limit,
                        daily_buffer=daily_buffer,
                        remaining_daily=remaining_daily,
                        context={
                            "calendar_max_date": calendar_max,
                            "provider_latest_date": provider_latest,
                            "candidate_end_date": candidate_end,
                            "expected_target_date": expected_target_date,
                            "expected_target_source": expected_target_source,
                            "provider_resolution_error": _provider_issue(exc),
                        },
                    )
                raise RuntimeError(_provider_issue(exc)) from None
            if skipped_synthetic_days:
                warnings.append(
                    "trading_days_weekday_fallback_skipped_no_bar:"
                    f"start={skipped_synthetic_days[0].isoformat()} "
                    f"end={skipped_synthetic_days[-1].isoformat()} "
                    f"count={len(skipped_synthetic_days)}"
                )
            synthetic_days = verified_synthetic_days
            trading_days = fallback_trading_days
            if synthetic_days:
                cached_days = [day for day in trading_days if day not in set(skipped_synthetic_days)]
                trading_days = sorted(set(cached_days + synthetic_days))
            else:
                trading_days = sorted(day for day in trading_days if day not in set(skipped_synthetic_days))
            calendar_max = trading_days[-1]
            candidate_end = run_daily.compute_eligible_end_date(
                provider_latest=provider_latest,
                today_utc=today_utc,
                trading_days=trading_days,
            )
            expected_target_date = candidate_end
            expected_target_source = "weekday_fallback" if synthetic_days else "calendar"
            if synthetic_days:
                warnings.append(
                    "trading_days_weekday_fallback:"
                    f"start={synthetic_days[0].isoformat()} end={synthetic_days[-1].isoformat()} count={len(synthetic_days)}"
                )
        if calendar_max and provider_latest and calendar_max < provider_latest:
            if not updated:
                warnings.append(
                    "trading_days_behind_provider:"
                    f"calendar_max={calendar_max.isoformat()} provider_latest={provider_latest.isoformat()}"
                )
                if expected_target_source == "provider_guard_estimate" and expected_target_date is not None:
                    warnings.append(
                        "expected_target_estimated:"
                        f"expected_target_date={expected_target_date.isoformat()}"
                    )
            else:
                return {
                    "status": "FAILED",
                    "detail": "trading_days_behind_provider",
                    "error": (
                        "trading_days_behind_provider:"
                        f"latest={provider_latest.isoformat()} max_trading_day={calendar_max.isoformat()}"
                    ),
                    "error_token": "trading_days_behind_provider",
                    "retryable": True,
                    "remediation": "Refresh the trading-day calendar on VM1, then rerun the pipeline.",
                }

        if not plan and candidate_end:
            eligible = [day for day in trading_days if day <= candidate_end]
            if eligible:
                plan.update(local_work.assess(eligible, _env_int("SC_IDX_IMPUTED_REPLACEMENT_DAYS", 30)))
        max_canon_date = engine_db.fetch_max_canon_trade_date()
        max_level_date = db_index_calc.fetch_max_level_date()
        max_contribution_date = db_index_calc.fetch_max_contribution_date()
        max_stats_date = db_index_calc.fetch_max_stats_date()
        max_calc_complete_date = db_index_calc.fetch_calc_completion_max_date()
        max_portfolio_date = db_portfolio_analytics.fetch_portfolio_analytics_max_date()
        max_portfolio_position_date = db_portfolio_analytics.fetch_portfolio_position_max_date()
        max_portfolio_opt_inputs_date = db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date()
        max_portfolio_complete_date = db_portfolio_analytics.fetch_portfolio_completion_max_date()
        next_missing_canon = plan.get("price_gap") or run_daily.select_next_missing_trading_day(trading_days, max_canon_trade_date=max_canon_date)
        next_missing_calc = plan.get("calc_gap") or _select_next_missing_trading_day(trading_days, max_calc_complete_date)
        next_missing_portfolio = plan.get("portfolio_gap") or _select_next_missing_trading_day(trading_days, max_portfolio_complete_date)
        required_provider_calls = 0
        if candidate_end is not None and next_missing_canon is not None and next_missing_canon <= candidate_end:
            required_provider_calls = _estimate_ingest_provider_calls(
                trading_days,
                next_missing_canon,
                candidate_end,
            )
            if required_provider_calls > max_provider_calls:
                return _provider_budget_block_result(
                    reason="run_budget_insufficient",
                    daily_used=usage_current,
                    daily_limit=usage_limit,
                    daily_remaining=provider_usage_remaining,
                    minute_used=minute_used,
                    minute_limit=minute_limit,
                    minute_remaining=minute_remaining,
                    safety_buffer=safety_buffer,
                    max_provider_calls=max_provider_calls,
                    configured_daily_limit=daily_limit,
                    daily_buffer=daily_buffer,
                    remaining_daily=remaining_daily,
                    required_provider_calls=required_provider_calls,
                    context={
                        "today_utc": today_utc,
                        "calendar_max_date": calendar_max,
                        "provider_latest_date": provider_latest,
                        "candidate_end_date": candidate_end,
                        "expected_target_date": expected_target_date,
                        "expected_target_source": expected_target_source,
                        "trading_days": trading_days,
                        "synthetic_trading_days": [day.isoformat() for day in synthetic_days],
                        "next_missing_canon_date": next_missing_canon,
                        "next_missing_calc_date": next_missing_calc,
                        "next_missing_portfolio_date": next_missing_portfolio,
                        "ingest_required": False,
                    },
                )
        if max_provider_calls <= 0:
            return _provider_budget_block_result(
                reason="quota_exhausted",
                daily_used=usage_current,
                daily_limit=usage_limit,
                daily_remaining=provider_usage_remaining,
                minute_used=minute_used,
                minute_limit=minute_limit,
                minute_remaining=minute_remaining,
                safety_buffer=safety_buffer,
                max_provider_calls=0,
                configured_daily_limit=daily_limit,
                daily_buffer=daily_buffer,
                remaining_daily=remaining_daily,
                required_provider_calls=required_provider_calls,
                context={
                    "calendar_max_date": calendar_max,
                    "provider_latest_date": provider_latest,
                    "candidate_end_date": candidate_end,
                    "expected_target_date": expected_target_date,
                    "expected_target_source": expected_target_source,
                    "trading_days": trading_days,
                    "synthetic_trading_days": [day.isoformat() for day in synthetic_days],
                },
            )

        if candidate_end is None and next_missing_calc is None and next_missing_portfolio is None:
            return {
                "status": "SKIP",
                "detail": "up_to_date",
                "terminal_status": "clean_skip",
                "error_token": "up_to_date",
                "counts": {"calendar_max_date": calendar_max.isoformat()},
                "context": {
                    "calendar_max_date": calendar_max,
                    "provider_latest_date": provider_latest,
                    "candidate_end_date": candidate_end,
                    "expected_target_date": expected_target_date,
                    "expected_target_source": expected_target_source,
                    "trading_days": trading_days,
                    "synthetic_trading_days": [day.isoformat() for day in synthetic_days],
                    "max_canon_before": max_canon_date,
                    "max_level_before": max_level_date,
                    "max_contribution_before": max_contribution_date,
                    "max_stats_before": max_stats_date,
                    "max_calc_complete_before": max_calc_complete_date,
                    "max_portfolio_before": max_portfolio_date,
                    "max_portfolio_position_before": max_portfolio_position_date,
                    "max_portfolio_opt_inputs_before": max_portfolio_opt_inputs_date,
                    "max_portfolio_complete_before": max_portfolio_complete_date,
                },
            }

        ready_end = candidate_end
        provider_ready = None
        tried_ready_dates: list[_dt.date] = []
        if candidate_end is not None and next_missing_canon is not None and next_missing_canon <= candidate_end:
            probe_symbol_for_ready = os.getenv(run_daily.PROBE_SYMBOL_ENV, "SPY")
            probe_symbols_for_ready = _readiness_probe_symbols(probe_symbol_for_ready)
            lookback_days = max(
                1,
                _env_int(
                    getattr(run_daily, "PROVIDER_READY_LOOKBACK_DAYS_ENV", "SC_IDX_PROVIDER_READY_LOOKBACK_DAYS"),
                    getattr(run_daily, "DEFAULT_PROVIDER_READY_LOOKBACK_DAYS", 5),
                ),
            )
            probe_days = _eligible_probe_window(
                trading_days,
                candidate_end,
                lookback_days=lookback_days,
            )

            def _probe(day: _dt.date) -> str:
                return _provider_readiness_status(provider, probe_symbols_for_ready, day)

            try:
                ready_end, tried_ready_dates = run_daily._probe_with_fallback(
                    candidate_end,
                    probe_days,
                    probe_fn=_probe,
                )
            except Exception as exc:
                if _provider_rate_limit_error(exc):
                    return _provider_budget_block_result(
                        reason="provider_rate_limited",
                        daily_used=usage_current,
                        daily_limit=usage_limit,
                        daily_remaining=provider_usage_remaining,
                        minute_used=minute_used,
                        minute_limit=minute_limit,
                        minute_remaining=minute_remaining,
                        safety_buffer=safety_buffer,
                        max_provider_calls=0,
                        configured_daily_limit=daily_limit,
                        daily_buffer=daily_buffer,
                        remaining_daily=remaining_daily,
                        context={
                            "today_utc": today_utc,
                            "calendar_max_date": calendar_max,
                            "provider_latest_date": provider_latest,
                            "candidate_end_date": candidate_end,
                            "expected_target_date": expected_target_date,
                            "expected_target_source": expected_target_source,
                            "provider_ready": False,
                            "provider_ready_tried_dates": tried_ready_dates,
                            "trading_days": trading_days,
                            "synthetic_trading_days": [day.isoformat() for day in synthetic_days],
                            "provider_resolution_error": _provider_issue(exc),
                        },
                    )
                return {
                    "status": "FAILED",
                    "detail": "provider_probe_failed",
                    "error": _provider_issue(exc),
                    "error_token": "provider_probe_failed",
                    "retryable": True,
                    "warnings": warnings,
                    "context": {
                        "today_utc": today_utc,
                        "calendar_max_date": calendar_max,
                        "provider_latest_date": provider_latest,
                        "candidate_end_date": candidate_end,
                        "expected_target_date": expected_target_date,
                        "expected_target_source": expected_target_source,
                        "provider_ready": False,
                        "provider_ready_tried_dates": tried_ready_dates,
                        "trading_days": trading_days,
                        "synthetic_trading_days": [day.isoformat() for day in synthetic_days],
                        "max_canon_before": max_canon_date,
                        "max_level_before": max_level_date,
                        "max_contribution_before": max_contribution_date,
                        "max_stats_before": max_stats_date,
                        "max_calc_complete_before": max_calc_complete_date,
                        "max_portfolio_before": max_portfolio_date,
                        "max_portfolio_position_before": max_portfolio_position_date,
                        "max_portfolio_opt_inputs_before": max_portfolio_opt_inputs_date,
                        "max_portfolio_complete_before": max_portfolio_complete_date,
                    },
                    "remediation": (
                        "Retry after the price provider stabilizes or run "
                        "`python3 tools/index_engine/debug_provider_availability.py --debug`."
                    ),
                }

            provider_ready = ready_end is not None and ready_end >= candidate_end
            if ready_end is None or next_missing_canon > ready_end:
                return {
                    "status": "SKIP",
                    "detail": "provider_not_ready",
                    "terminal_status": "clean_skip",
                    "error_token": "provider_not_ready",
                    "counts": {"tried_dates": [day.isoformat() for day in tried_ready_dates]},
                    "warnings": warnings,
                    "context": {
                        "today_utc": today_utc,
                        "calendar_max_date": calendar_max,
                        "provider_latest_date": provider_latest,
                        "candidate_end_date": candidate_end,
                        "ready_end_date": ready_end,
                        "expected_target_date": expected_target_date,
                        "expected_target_source": "provider_not_ready",
                        "provider_ready": False,
                        "provider_ready_tried_dates": tried_ready_dates,
                        "trading_days": trading_days,
                        "synthetic_trading_days": [day.isoformat() for day in synthetic_days],
                        "next_missing_canon_date": next_missing_canon,
                        "next_missing_calc_date": next_missing_calc,
                        "next_missing_portfolio_date": next_missing_portfolio,
                        "ingest_required": False,
                        "max_canon_before": max_canon_date,
                        "max_level_before": max_level_date,
                        "max_contribution_before": max_contribution_date,
                        "max_stats_before": max_stats_date,
                        "max_calc_complete_before": max_calc_complete_date,
                        "max_portfolio_before": max_portfolio_date,
                        "max_portfolio_position_before": max_portfolio_position_date,
                        "max_portfolio_opt_inputs_before": max_portfolio_opt_inputs_date,
                        "max_portfolio_complete_before": max_portfolio_complete_date,
                    },
                    "remediation": "Wait for the market data provider to publish the latest EOD bars, then rerun.",
                }

            expected_target_date = ready_end
            expected_target_source = "readiness_probe"
            if ready_end < candidate_end:
                warnings.append(
                    f"ready_end={ready_end.isoformat()} candidate_end={candidate_end.isoformat()}"
                )

        effective_end = ready_end or candidate_end
        ingest_required = (
            not state.get("skip_ingest")
            and effective_end is not None
            and next_missing_canon is not None
            and next_missing_canon <= effective_end
        )

        terminal_warnings = list(warnings)
        if (
            not ingest_required
            and next_missing_calc is None
            and next_missing_portfolio is None
        ):
            terminal_warnings = []
        status = "DEGRADED" if terminal_warnings else "OK"
        detail = (
            f"candidate_end={candidate_end.isoformat() if candidate_end else None} "
            f"ready_end={effective_end.isoformat() if effective_end else None} "
            f"next_missing_canon={next_missing_canon.isoformat() if next_missing_canon else None} "
            f"next_missing_calc={next_missing_calc.isoformat() if next_missing_calc else None} "
            f"next_missing_portfolio={next_missing_portfolio.isoformat() if next_missing_portfolio else None}"
        )
        context = {
            "today_utc": today_utc,
            "calendar_max_date": calendar_max,
            "provider_latest_date": provider_latest,
            "candidate_end_date": candidate_end,
            "ready_end_date": effective_end,
            "expected_target_date": expected_target_date,
            "expected_target_source": expected_target_source,
            "provider_ready": provider_ready,
            "provider_ready_tried_dates": tried_ready_dates,
            "trading_days": trading_days,
            "synthetic_trading_days": [day.isoformat() for day in synthetic_days],
            "next_missing_canon_date": next_missing_canon,
            "next_missing_calc_date": next_missing_calc,
            "next_missing_portfolio_date": next_missing_portfolio,
            "ingest_start_date": next_missing_canon or candidate_end,
            "ingest_required": ingest_required,
            "max_provider_calls": max_provider_calls,
            "provider_calls_remaining": max_provider_calls,
            "required_provider_calls": required_provider_calls,
            "calls_used_today": calls_used_today,
            "daily_limit": daily_limit,
            "daily_buffer": daily_buffer,
            "provider_credit_safety_buffer": safety_buffer,
            "remaining_daily": remaining_daily,
            "provider_usage_current": usage_current,
            "provider_usage_limit": usage_limit,
            "provider_usage_remaining": provider_usage_remaining,
            "provider_daily_used": usage_current,
            "provider_daily_limit": usage_limit,
            "provider_daily_remaining": provider_usage_remaining,
            "provider_daily_safety_buffer": safety_buffer,
            "provider_minute_used": minute_used,
            "provider_minute_limit": minute_limit,
            "provider_minute_remaining": minute_remaining,
            "max_canon_before": max_canon_date,
            "max_level_before": max_level_date,
            "max_contribution_before": max_contribution_date,
            "max_stats_before": max_stats_date,
            "max_calc_complete_before": max_calc_complete_date,
            "max_portfolio_before": max_portfolio_date,
            "max_portfolio_position_before": max_portfolio_position_date,
            "max_portfolio_opt_inputs_before": max_portfolio_opt_inputs_date,
            "max_portfolio_complete_before": max_portfolio_complete_date,
        }
        return {
            "status": status,
            "detail": detail,
            "warnings": terminal_warnings,
            "counts": {
                "candidate_end_date": candidate_end,
                "ready_end_date": effective_end,
                "max_provider_calls": max_provider_calls,
                "remaining_daily": remaining_daily,
                "calendar_warnings": warnings,
            },
            "context": context,
        }

    def readiness_probe(self, state: PipelineGraphState) -> dict[str, Any]:
        if state.get("skip_ingest"):
            return {"status": "SKIP", "detail": "skip_ingest_requested"}
        context = state.get("context") or {}
        if not context.get("ingest_required"):
            return {"status": "SKIP", "detail": "ingest_not_required"}
        if context.get("provider_ready_tried_dates"):
            return {"status": "OK", "detail": "provider_ready_already_checked"}

        run_daily = self._load_run_daily_module()
        provider = run_daily._load_provider_module()
        probe_symbol = os.getenv(run_daily.PROBE_SYMBOL_ENV, "SPY")
        probe_symbols = _readiness_probe_symbols(probe_symbol)
        candidate_end = _coerce_date(context.get("candidate_end_date"))
        trading_days = _context_trading_days(context, default_end=candidate_end)
        if candidate_end is None or not trading_days:
            return {
                "status": "FAILED",
                "detail": "readiness_missing_inputs",
                "error": "candidate_end_date or trading_days missing",
                "error_token": "readiness_missing_inputs",
            }

        def _probe(day: _dt.date) -> str:
            return _provider_readiness_status(provider, probe_symbols, day)

        try:
            ready_end, tried = run_daily._probe_with_fallback(candidate_end, trading_days, probe_fn=_probe)
        except Exception as exc:
            return {
                "status": "FAILED",
                "detail": "provider_probe_failed",
                "error": _provider_issue(exc),
                "error_token": "provider_probe_failed",
                "retryable": True,
                "remediation": "Retry after the provider stabilizes or run `python3 tools/index_engine/debug_provider_availability.py --debug`.",
            }

        if ready_end is None:
            return {
                "status": "SKIP",
                "detail": "provider_not_ready",
                "terminal_status": "clean_skip",
                "error_token": "provider_not_ready",
                "counts": {"tried_dates": [day.isoformat() for day in tried]},
                "context": {
                    "expected_target_date": None,
                    "expected_target_source": "provider_not_ready",
                },
                "remediation": "Wait for the market-data provider to publish the latest EOD bars, then rerun.",
            }

        status = "DEGRADED" if ready_end < candidate_end else "OK"
        detail = f"ready_end={ready_end.isoformat()} candidate_end={candidate_end.isoformat()}"
        return {
            "status": status,
            "detail": detail,
            "counts": {"tried_dates": [day.isoformat() for day in tried]},
            "context": {
                "ready_end_date": ready_end,
                "expected_target_date": ready_end,
                "expected_target_source": "readiness_probe",
            },
            "warnings": [detail] if status == "DEGRADED" else [],
        }

    def ingest_prices(self, state: PipelineGraphState) -> dict[str, Any]:
        if state.get("skip_ingest"):
            return {"status": "SKIP", "detail": "skip_ingest_requested"}
        context = state.get("context") or {}
        if not context.get("ingest_required"):
            return {"status": "SKIP", "detail": "ingest_not_required"}
        start_date = _coerce_date(context.get("ingest_start_date"))
        end_date = _coerce_date(context.get("ready_end_date") or context.get("candidate_end_date"))
        if start_date is None or end_date is None:
            return {
                "status": "FAILED",
                "detail": "ingest_missing_window",
                "error": "ingest_start_date or ingest_end_date missing",
                "error_token": "ingest_missing_window",
            }
        if start_date > end_date:
            return {"status": "SKIP", "detail": "ingest_up_to_date"}

        ingest_module = self._load_ingest_module()
        tickers_env = os.getenv("SC_IDX_TICKERS")
        max_provider_calls = int(context.get("provider_calls_remaining") or context.get("max_provider_calls") or 0)
        args = argparse.Namespace(
            date=None,
            start=start_date.isoformat(),
            end=end_date.isoformat(),
            backfill=True,
            backfill_missing=False,
            tickers=tickers_env,
            debug=False,
            max_provider_calls=max_provider_calls,
            provider_minute_limit=context.get("provider_minute_limit"),
            provider_calls_per_minute=context.get("provider_calls_per_minute"),
        )

        try:
            if context.get("price_gap") and _coerce_date(context.get("max_canon_before")) and start_date <= _coerce_date(context["max_canon_before"]):
                args.backfill, args.backfill_missing = False, True
                exit_code, summary = ingest_module._run_backfill_missing(args)
            else:
                exit_code, summary = ingest_module._run_backfill(args)
        except Exception as exc:
            return {
                "status": "FAILED",
                "detail": "ingest_exception",
                "error": _provider_issue(exc),
                "error_token": "ingest_exception",
                "retryable": True,
                "remediation": "Retry the pipeline once; if it repeats, inspect provider and Oracle logs.",
            }

        summary = summary if isinstance(summary, dict) else {}
        provider_calls_used = int(summary.get("provider_calls_used") or 0)
        provider_calls_remaining = max(0, max_provider_calls - provider_calls_used)
        max_ok_trade_date = _coerce_date(summary.get("max_ok_trade_date"))
        max_canon_after = engine_db.fetch_max_canon_trade_date()
        missing_tickers = engine_db.fetch_missing_real_for_trade_date(end_date)

        partial_budget_stop = (
            max_provider_calls > 0
            and provider_calls_used >= max_provider_calls
            and max_ok_trade_date is not None
            and max_ok_trade_date < end_date
        )
        if summary.get("provider_rate_limited"):
            return {
                "status": "BLOCKED",
                "detail": "provider_rate_limited",
                "error": "provider_rate_limited",
                "error_token": "provider_rate_limited",
                "retryable": False,
                "counts": summary,
                "context": {
                    "provider_calls_remaining": provider_calls_remaining,
                    "max_canon_after_ingest": max_canon_after,
                    "latest_ingest_end_date": end_date,
                },
                "remediation": PROVIDER_MINUTE_RATE_REMEDIATION,
            }
        if exit_code != 0:
            return {
                "status": "FAILED",
                "detail": "ingest_exit_code",
                "error": f"ingest_exit_code={exit_code}",
                "error_token": "ingest_exit_code",
                "retryable": True,
                "counts": summary,
            }

        if max_ok_trade_date is None and (max_canon_after is None or max_canon_after < end_date):
            return {
                "status": "FAILED",
                "detail": "ingest_missing_ok_prices",
                "error": "ingest_missing_ok_prices",
                "error_token": "ingest_missing_ok_prices",
                "counts": summary,
            }

        if max_ok_trade_date is not None and max_ok_trade_date < end_date and not partial_budget_stop and not args.backfill_missing:
            return {
                "status": "FAILED",
                "detail": "ingest_incomplete",
                "error": f"max_ok_trade_date={max_ok_trade_date.isoformat()} target={end_date.isoformat()}",
                "error_token": "ingest_incomplete",
                "counts": summary,
            }

        warnings: list[str] = []
        status = "OK"
        if partial_budget_stop:
            status = "DEGRADED"
            warnings.append(
                f"daily_budget_partial:max_ok_trade_date={max_ok_trade_date.isoformat() if max_ok_trade_date else None}"
            )
        if missing_tickers:
            status = "DEGRADED"
            warnings.append(
                "missing_prices_for_date:"
                f"date={end_date.isoformat()} missing_count={len(missing_tickers)} sample={','.join(missing_tickers[:10])}"
            )

        return {
            "status": status,
            "detail": f"ingest_window={start_date.isoformat()}..{end_date.isoformat()}",
            "warnings": warnings,
            "counts": {
                **summary,
                "missing_real_count": len(missing_tickers),
                "max_canon_after": max_canon_after,
            },
            "context": {
                "provider_calls_remaining": provider_calls_remaining,
                "max_canon_after_ingest": max_canon_after,
                "latest_ingest_end_date": end_date,
                "missing_real_after_ingest": missing_tickers,
                "partial_budget_stop": partial_budget_stop,
            },
        }

    def completeness_check(self, state: PipelineGraphState) -> dict[str, Any]:
        check_module = self._load_completeness_module()
        ingest_module = self._load_ingest_module()
        context = state.get("context") or {}
        trading_days = _context_trading_days(
            context,
            default_end=_coerce_date(context.get("candidate_end_date")),
        )
        if not trading_days:
            return {
                "status": "FAILED",
                "detail": "no_trading_days",
                "error": "trading_days missing from state",
                "error_token": "no_trading_days",
            }
        max_calc_complete_date = (
            _coerce_date(context.get("max_calc_complete_before"))
            or db_index_calc.fetch_calc_completion_max_date()
        )
        target_day = _coerce_date(context.get("calc_gap")) or _select_next_missing_trading_day(trading_days, max_calc_complete_date)
        if target_day is None:
            return {"status": "SKIP", "detail": "no_missing_trading_day"}

        max_canon_date = engine_db.fetch_max_canon_trade_date()
        if max_canon_date is None or max_canon_date < target_day:
            if context.get("partial_budget_stop"):
                return {
                    "status": "DEGRADED",
                    "detail": "canon_lag_after_budget_stop",
                    "warnings": [
                        "canon_lag:"
                        f"max_canon={max_canon_date} target_day={target_day.isoformat()}"
                    ],
                    "context": {"calc_target_day": target_day, "calc_end_date": max_canon_date},
                }
            return {
                "status": "FAILED",
                "detail": "canon_lag",
                "error": f"max_canon={max_canon_date} target_day={target_day.isoformat()}",
                "error_token": "canon_lag",
            }

        end_day = max(day for day in trading_days if day <= max_canon_date)
        missing = engine_db.fetch_missing_real_for_trade_date(target_day)
        if missing and not state.get("skip_ingest"):
            retry_calls = min(
                int(context.get("provider_calls_remaining") or 0),
                min(10, max(1, len(missing))),
            )
            if retry_calls > 0:
                args = argparse.Namespace(
                    date=None,
                    start=target_day.isoformat(),
                    end=target_day.isoformat(),
                    backfill=False,
                    backfill_missing=True,
                    tickers=",".join(sorted(set(missing))),
                    debug=False,
                    max_provider_calls=retry_calls,
                    provider_minute_limit=context.get("provider_minute_limit"),
                    provider_calls_per_minute=context.get("provider_calls_per_minute"),
                )
                ingest_module._run_backfill_missing(args)
                missing = engine_db.fetch_missing_real_for_trade_date(target_day)
                context["provider_calls_remaining"] = max(
                    0,
                    int(context.get("provider_calls_remaining") or 0) - retry_calls,
                )

        result = check_module.run_check(
            start_date=target_day,
            end_date=end_day,
            min_daily_coverage=1.0,
            max_bad_days=0,
            provider="CANON",
            allow_canon_close=True,
            allow_imputation=True,
            email_on_fail=False,
        )
        status = str(result.get("status") or "FAIL").upper()
        summary_text = str(result.get("summary_text") or "")
        if status == "PASS" and not missing:
            return {
                "status": "OK",
                "detail": f"coverage_ok:{summary_text}",
                "counts": {"target_day": target_day, "end_day": end_day},
                "context": {"calc_target_day": target_day, "calc_end_date": end_day},
            }
        warnings = []
        if missing:
            warnings.append(
                "missing_prices_for_date:"
                f"date={target_day.isoformat()} missing_count={len(missing)} sample={','.join(missing[:10])}"
            )
        if status != "PASS":
            warnings.append(f"canon_incomplete:{summary_text}" if summary_text else "canon_incomplete")
        return {
            "status": "DEGRADED",
            "detail": f"completeness_gap:{summary_text or 'see warnings'}",
            "warnings": warnings,
            "counts": {"target_day": target_day, "end_day": end_day, "missing_real_count": len(missing)},
            "context": {
                "calc_target_day": target_day,
                "calc_end_date": end_day,
                "missing_real_after_completeness": missing,
                "completeness_summary": summary_text,
            },
        }

    def imputation_or_replacement(self, state: PipelineGraphState) -> dict[str, Any]:
        impute_module = self._load_impute_module()
        ingest_module = self._load_ingest_module()
        context = state.get("context") or {}
        target_day = _coerce_date(context.get("calc_target_day"))
        end_day = _coerce_date(context.get("calc_end_date"))
        maintenance_only = target_day is None and context.get("replacement_pending")
        if maintenance_only:
            end_day = target_day = _coerce_date(context.get("expected_target_date"))
        if target_day is None or end_day is None or end_day < target_day:
            return {"status": "SKIP", "detail": "no_impute_window"}

        replacement_days = _env_int("SC_IDX_IMPUTED_REPLACEMENT_DAYS", 30)
        replacement_limit = max(0, _env_int("SC_IDX_IMPUTED_REPLACEMENT_LIMIT", 10))
        replacement_calls = 0
        replacement_tickers: list[str] = []
        if not state.get("skip_ingest") and replacement_limit > 0 and int(context.get("provider_calls_remaining") or 0) > 0:
            replacement_start = max(BASE_DATE, end_day - _dt.timedelta(days=replacement_days))
            impacted_by_date = {
                trade_date: engine_db.fetch_impacted_tickers_for_trade_date(trade_date)
                for trade_date in engine_db.fetch_trading_days(replacement_start, end_day)
            }
            imputed_rows = engine_db.fetch_imputed_rows(replacement_start, end_day)
            replacement_tickers = impute_module.select_replacement_tickers(
                imputed_rows,
                impacted_by_date,
                limit=replacement_limit,
            )
            if replacement_tickers:
                replacement_calls = min(len(replacement_tickers), int(context.get("provider_calls_remaining") or 0))
                if replacement_calls > 0:
                    args = argparse.Namespace(
                        date=None,
                        start=replacement_start.isoformat(),
                        end=end_day.isoformat(),
                        backfill=False,
                        backfill_missing=True,
                        tickers=",".join(replacement_tickers[:replacement_calls]),
                        debug=False,
                        max_provider_calls=replacement_calls,
                        provider_minute_limit=context.get("provider_minute_limit"),
                        provider_calls_per_minute=context.get("provider_calls_per_minute"),
                    )
                    replacement_code, replacement_summary = ingest_module._run_backfill_missing(args)
                    replacement_calls = int(replacement_summary.get("provider_calls_used") or 0)
                    if replacement_code:
                        return {"status": "DEGRADED", "detail": "replacement_deferred",
                                "warnings": ["imputed_replacement_pending"],
                                "counts": {"provider_calls_used": replacement_calls}}
                    context["provider_calls_remaining"] = max(
                        0,
                        int(context.get("provider_calls_remaining") or 0) - replacement_calls,
                    )

        if maintenance_only:
            return {"status": "OK" if replacement_calls else "SKIP", "detail": "replacement_work",
                    "counts": {"replacement_calls_used": replacement_calls, "provider_calls_used": replacement_calls}}
        trading_days = _context_trading_days(context, default_end=end_day)
        window_days = [day for day in trading_days if target_day <= day <= end_day]
        if not window_days and target_day == end_day:
            window_days = [target_day]
        missing_real_by_day = {
            day: engine_db.fetch_missing_real_for_trade_date(day)
            for day in window_days
        }
        missing_real_count = sum(len(tickers) for tickers in missing_real_by_day.values())
        if missing_real_count == 0 and not replacement_tickers:
            summary = {
                "total_imputed": 0,
                "canon_imputed": 0,
                "missing_without_prior": 0,
                "missing_without_prior_rows": [],
                "per_date": [],
                "top_tickers": [],
            }
            return {
                "status": "SKIP",
                "detail": f"no_imputation_required:{target_day.isoformat()}..{end_day.isoformat()}",
                "counts": {
                    **summary,
                    "missing_real_count": 0,
                    "replacement_calls_used": replacement_calls,
                    "provider_calls_used": replacement_calls,
                    "replacement_tickers": replacement_tickers,
                },
                "context": {"imputation_summary": summary},
            }

        max_runtime_sec = _env_float("SC_IDX_IMPUTE_TIMEOUT_SEC", 300.0)
        try:
            summary = impute_module.impute_missing_prices(
                start_date=target_day,
                end_date=end_day,
                allow_canon_close=True,
                email_on_impute=False,
                max_runtime_sec=max_runtime_sec,
            )
        except TimeoutError as exc:
            return {
                "status": "FAILED",
                "detail": "impute_timeout",
                "error": str(exc),
                "error_token": "impute_timeout",
                "retryable": False,
                "remediation": "Lower the impute window or inspect VM1 memory pressure before retrying.",
            }
        except Exception as exc:
            return {
                "status": "FAILED",
                "detail": "impute_failed",
                "error": str(exc),
                "error_token": "impute_failed",
                "retryable": True,
                "remediation": "Inspect SC_IDX_IMPUTATIONS and Oracle logs, then retry once.",
            }

        recheck = self._load_completeness_module().run_check(
            start_date=target_day,
            end_date=end_day,
            min_daily_coverage=1.0,
            max_bad_days=0,
            provider="CANON",
            allow_canon_close=True,
            allow_imputation=True,
            email_on_fail=False,
        )
        warnings: list[str] = []
        if replacement_tickers:
            warnings.append(f"replacement_attempted:{','.join(replacement_tickers[:replacement_calls])}")
        if summary.get("total_imputed"):
            warnings.append(f"total_imputed={summary.get('total_imputed')}")
        if summary.get("missing_without_prior"):
            return {
                "status": "BLOCKED",
                "detail": "missing_without_prior",
                "error": (
                    f"missing_without_prior={summary.get('missing_without_prior')} "
                    f"window={target_day.isoformat()}..{end_day.isoformat()}"
                ),
                "error_token": "missing_without_prior",
                "counts": summary,
                "remediation": "Backfill the earliest missing TECH100 prices before rerunning the pipeline.",
            }
        if str(recheck.get("status") or "").upper() != "PASS":
            return {
                "status": "FAILED",
                "detail": "canon_incomplete_after_impute",
                "error": str(recheck.get("summary_text") or "canon_incomplete_after_impute"),
                "error_token": "canon_incomplete_after_impute",
                "counts": summary,
            }
        status = "DEGRADED" if warnings else "SKIP"
        return {
            "status": status,
            "detail": f"impute_window={target_day.isoformat()}..{end_day.isoformat()}",
            "warnings": warnings,
            "counts": {
                **summary,
                "replacement_calls_used": replacement_calls,
                "provider_calls_used": replacement_calls,
                "replacement_tickers": replacement_tickers,
            },
            "context": {"imputation_summary": summary},
        }

    def calc_index(self, state: PipelineGraphState) -> dict[str, Any]:
        calc_module = self._load_calc_module()
        context = state.get("context") or {}
        target_day = _coerce_date(context.get("calc_target_day"))
        if target_day is None:
            return {"status": "SKIP", "detail": "no_missing_trading_day"}
        max_canon_date = engine_db.fetch_max_canon_trade_date()
        if max_canon_date is None or max_canon_date < target_day:
            if context.get("partial_budget_stop"):
                return {
                    "status": "DEGRADED",
                    "detail": "calc_waiting_for_future_canon",
                    "warnings": [
                        f"calc_waiting_for_canon:max_canon={max_canon_date} target_day={target_day.isoformat()}"
                    ],
                }
            return {
                "status": "FAILED",
                "detail": "calc_canon_lag",
                "error": f"max_canon={max_canon_date} target_day={target_day.isoformat()}",
                "error_token": "calc_canon_lag",
            }

        trading_days = _context_trading_days(context, default_end=max_canon_date)
        end_day = max(day for day in trading_days if day <= max_canon_date)
        try:
            code = calc_module.calculate(
                [
                    "--start",
                    target_day.isoformat(),
                    "--end",
                    end_day.isoformat(),
                    "--strict",
                    "--debug",
                    "--no-preflight-self-heal",
                ], propagate_validation=True, **({"fill_missing": True} if context.get("calc_gap") else {}),
            )
        except calc_module.IndexValidationError as exc:
            return calc_module.price_validation_report(exc)
        except Exception as exc:
            return {
                "status": "FAILED",
                "detail": "calc_exception",
                "error": str(exc),
                "error_token": "calc_exception",
                "retryable": True,
                "remediation": "Inspect calc diagnostics and rerun the pipeline once after fixing the failing date window.",
            }
        if code != 0:
            return {
                "status": "FAILED",
                "detail": "calc_exit_code",
                "error": f"calc_exit_code={code}",
                "error_token": "calc_exit_code",
                "retryable": True,
            }

        max_level_after = db_index_calc.fetch_max_level_date()
        max_contribution_after = db_index_calc.fetch_max_contribution_date()
        max_stats_after = _fetch_current_max_stats_date()
        if max_level_after is None or max_level_after < end_day:
            return {
                "status": "FAILED",
                "detail": "levels_not_advanced",
                "error": f"target_day={target_day.isoformat()} end_day={end_day.isoformat()} max_level={max_level_after}",
                "error_token": "levels_not_advanced",
            }
        if max_contribution_after is None or max_contribution_after < end_day:
            return {
                "status": "FAILED",
                "detail": "contributions_not_advanced",
                "error": (
                    f"target_day={target_day.isoformat()} end_day={end_day.isoformat()} "
                    f"max_contribution={max_contribution_after}"
                ),
                "error_token": "contributions_not_advanced",
            }
        if max_stats_after is None or max_stats_after < end_day:
            return {
                "status": "FAILED",
                "detail": "stats_not_advanced",
                "error": f"target_day={target_day.isoformat()} end_day={end_day.isoformat()} max_stats={max_stats_after}",
                "error_token": "stats_not_advanced",
            }

        counts = _query_calc_counts(target_day, end_day)
        return {
            "status": "OK",
            "detail": f"levels_advanced_to={max_level_after.isoformat()}",
            "counts": counts,
            "context": {
                "calc_start_date": target_day,
                "calc_end_date": end_day,
                "levels_max_after": max_level_after,
                "contribution_max_after": max_contribution_after,
                "stats_max_after": max_stats_after,
            },
        }

    def portfolio_analytics(self, state: PipelineGraphState) -> dict[str, Any]:
        result = self._refresh_portfolio(state)
        context = state.get("context") or {}
        if result["status"] not in {"OK", "SKIP"} or not context.get("expected_target_date") or "calc_gap" not in context:
            return result
        days = _context_trading_days(context)
        end = _coerce_date(context.get("recovery_end") or context["expected_target_date"])
        audit = local_work.assess([day for day in days if day <= end], _env_int("SC_IDX_IMPUTED_REPLACEMENT_DAYS", 30))
        outstanding = {key: audit[key] for key in ("calc_gap", "portfolio_gap", "price_gap")}
        if context.get("deferred_provider_block"):
            return {"status": "BLOCKED", "detail": "local_recovery_completed",
                    "context": {key: outstanding[key] for key in ("calc_gap", "portfolio_gap")
                                if context.get(key)}, **context["deferred_provider_block"]}
        result.setdefault("context", {}).update(outstanding, replacement_pending_after=audit["replacement_pending"])
        if any(outstanding.values()):
            return {"status": "FAILED", "detail": "incomplete_session_coverage",
                    "error_token": "incomplete_session_coverage", "context": outstanding,
                    "remediation": "Inspect the outstanding session and constituent keys before retrying."}
        if audit["replacement_pending"]:
            result.update(status="DEGRADED", warnings=["imputed_replacement_pending"])
        return result

    def _refresh_portfolio(self, state):
        build_module = self._load_portfolio_analytics_module()
        context = state.get("context") or {}
        max_level_date = _coerce_date(context.get("levels_max_after")) or db_index_calc.fetch_max_level_date()
        if context.get("recovery_end") and max_level_date:
            max_level_date = min(max_level_date, _coerce_date(context["recovery_end"]))
        trading_days = _context_trading_days(context, default_end=max_level_date)
        if max_level_date is None:
            return {"status": "SKIP", "detail": "no_levels_available"}

        # Refresh these directly from Oracle at stage time. determine_target_dates
        # runs before calc_index, so context-cached "before" values can miss a
        # rebalance date that calc_index exposes later in the same run.
        portfolio_max_before = db_portfolio_analytics.fetch_portfolio_analytics_max_date()
        portfolio_position_before = db_portfolio_analytics.fetch_portfolio_position_max_date()
        portfolio_opt_inputs_before = db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date()
        portfolio_complete_before = db_portfolio_analytics.fetch_portfolio_completion_max_date()
        portfolio_opt_inputs_required_date = db_portfolio_analytics.fetch_latest_required_portfolio_opt_inputs_date(
            max_level_date
        )
        portfolio_gap = _coerce_date(context.get("portfolio_gap"))
        if not portfolio_gap and portfolio_complete_before is not None and portfolio_complete_before >= max_level_date:
            return {
                "status": "SKIP",
                "detail": f"portfolio_up_to_date={portfolio_complete_before.isoformat()}",
                "context": {
                    "portfolio_max_after": portfolio_max_before,
                    "portfolio_position_max_after": portfolio_position_before,
                    "portfolio_opt_inputs_max_after": portfolio_opt_inputs_before,
                },
            }

        start_day = _select_next_missing_trading_day(trading_days, portfolio_complete_before) if trading_days else None
        if portfolio_gap:
            start_day = min(start_day or portfolio_gap, portfolio_gap)
        if start_day is None:
            start_day = max(BASE_DATE, max_level_date)
        if portfolio_opt_inputs_required_date is not None and (
            portfolio_opt_inputs_before is None
            or portfolio_opt_inputs_before < portfolio_opt_inputs_required_date
        ):
            start_day = min(start_day, portfolio_opt_inputs_required_date)

        try:
            code = build_module.main(
                [
                    "--apply-ddl",
                    "--skip-preflight",
                    "--start",
                    start_day.isoformat(),
                    "--end",
                    max_level_date.isoformat(),
                ]
            )
        except Exception as exc:
            return {
                "status": "FAILED",
                "detail": "portfolio_analytics_exception",
                "error": str(exc),
                "error_token": "portfolio_analytics_exception",
                "retryable": True,
                "remediation": "Inspect portfolio analytics logs and Oracle state, then rerun once.",
            }
        if code != 0:
            return {
                "status": "FAILED",
                "detail": "portfolio_analytics_exit_code",
                "error": f"portfolio_analytics_exit_code={code}",
                "error_token": "portfolio_analytics_exit_code",
                "retryable": True,
                "remediation": "Run `python3 tools/index_engine/build_portfolio_analytics.py --apply-ddl --dry-run` on VM1.",
            }

        portfolio_max_after = db_portfolio_analytics.fetch_portfolio_analytics_max_date()
        portfolio_position_max_after = db_portfolio_analytics.fetch_portfolio_position_max_date()
        portfolio_opt_inputs_max_after = db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date()
        if portfolio_max_after is None or portfolio_max_after < max_level_date:
            return {
                "status": "FAILED",
                "detail": "portfolio_not_advanced",
                "error": (
                    f"start_day={start_day.isoformat()} max_level={max_level_date.isoformat()} "
                    f"max_portfolio={portfolio_max_after}"
                ),
                "error_token": "portfolio_not_advanced",
                "remediation": "Re-run the portfolio refresh for the missing window and verify the additive tables advanced.",
            }
        if portfolio_position_max_after is None or portfolio_position_max_after < max_level_date:
            return {
                "status": "FAILED",
                "detail": "portfolio_positions_not_advanced",
                "error": (
                    f"start_day={start_day.isoformat()} max_level={max_level_date.isoformat()} "
                    f"max_portfolio_positions={portfolio_position_max_after}"
                ),
                "error_token": "portfolio_positions_not_advanced",
                "remediation": "Re-run the portfolio refresh for the missing window and verify the position table advanced.",
            }
        if portfolio_opt_inputs_required_date is not None and (
            portfolio_opt_inputs_max_after is None
            or portfolio_opt_inputs_max_after < portfolio_opt_inputs_required_date
        ):
            return {
                "status": "FAILED",
                "detail": "portfolio_opt_inputs_not_advanced",
                "error": (
                    f"start_day={start_day.isoformat()} max_level={max_level_date.isoformat()} "
                    f"required_opt_inputs_date={portfolio_opt_inputs_required_date.isoformat()} "
                    f"max_portfolio_opt_inputs={portfolio_opt_inputs_max_after}"
                ),
                "error_token": "portfolio_opt_inputs_not_advanced",
                "remediation": (
                    "Re-run the portfolio refresh for the missing rebalance window and verify the optimizer inputs "
                    "advanced through the latest required rebalance date."
                ),
            }

        counts = _query_portfolio_counts(start_day, max_level_date)
        return {
            "status": "OK",
            "detail": f"portfolio_advanced_to={portfolio_max_after.isoformat()}",
            "counts": counts,
            "context": {
                "portfolio_start_date": start_day,
                "portfolio_end_date": max_level_date,
                "portfolio_complete_before": portfolio_complete_before,
                "portfolio_max_after": portfolio_max_after,
                "portfolio_position_max_after": portfolio_position_max_after,
                "portfolio_opt_inputs_max_after": portfolio_opt_inputs_max_after,
                "portfolio_opt_inputs_required_date": portfolio_opt_inputs_required_date,
            },
        }

    def release_lock(self, state: PipelineGraphState) -> dict[str, Any]:
        if self._lock_handle is None:
            return {"status": "SKIP", "detail": "lock_not_held"}
        try:
            fcntl.flock(self._lock_handle.fileno(), fcntl.LOCK_UN)
        finally:
            self._lock_handle.close()
            self._lock_handle = None
        return {"status": "OK", "detail": f"lock_released:{self.lock_path}"}


class SmokePipelineRuntime(SCIdxPipelineRuntime):
    def __init__(self, *, smoke_scenario: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.smoke_scenario = smoke_scenario

    def preflight_oracle(self, state: PipelineGraphState) -> dict[str, Any]:
        if self.smoke_scenario == "blocked":
            return {
                "status": "BLOCKED",
                "detail": "oracle_preflight_failed",
                "error": "smoke_oracle_blocked",
                "error_token": "oracle_preflight_failed",
                "remediation": "Provide Oracle credentials in the VM1 service env.",
            }
        return {"status": "OK", "detail": "oracle_user=SMOKE", "context": {"oracle_user": "SMOKE"}}

    def acquire_lock(self, state: PipelineGraphState) -> dict[str, Any]:
        return {"status": "OK", "detail": "smoke_lock"}

    def determine_target_dates(self, state: PipelineGraphState) -> dict[str, Any]:
        trading_days = [
            _dt.date(2026, 1, 5),
            _dt.date(2026, 1, 6),
            _dt.date(2026, 1, 7),
        ]
        if self.smoke_scenario == "clean_skip":
            return {
                "status": "SKIP",
                "detail": "provider_not_ready",
                "terminal_status": "clean_skip",
                "error_token": "provider_not_ready",
                "context": {"trading_days": trading_days},
            }
        status = "DEGRADED" if self.smoke_scenario == "degraded" else "OK"
        return {
            "status": status,
            "detail": "smoke_targets",
            "warnings": ["smoke_degraded"] if status == "DEGRADED" else [],
            "context": {
                "trading_days": trading_days,
                "candidate_end_date": trading_days[-1],
                "ready_end_date": trading_days[-1],
                "ingest_start_date": trading_days[-1],
                "ingest_required": True,
                "next_missing_level_date": trading_days[-1],
                "calc_target_day": trading_days[-1],
                "calc_end_date": trading_days[-1],
                "max_provider_calls": 3,
                "provider_calls_remaining": 3,
                "provider_usage_current": 1,
                "provider_usage_limit": 8,
                "provider_usage_remaining": 7,
                "calls_used_today": 10,
                "daily_limit": 800,
                "daily_buffer": 25,
            },
        }

    def readiness_probe(self, state: PipelineGraphState) -> dict[str, Any]:
        return {"status": "OK", "detail": "smoke_ready"}

    def ingest_prices(self, state: PipelineGraphState) -> dict[str, Any]:
        if self.smoke_scenario == "failed":
            return {
                "status": "FAILED",
                "detail": "ingest_exit_code",
                "error": "smoke_ingest_failed",
                "error_token": "ingest_exit_code",
            }
        status = "DEGRADED" if self.smoke_scenario == "degraded" else "OK"
        return {
            "status": status,
            "detail": "smoke_ingest",
            "warnings": ["daily_budget_partial"] if status == "DEGRADED" else [],
            "counts": {
                "provider_calls_used": 1,
                "raw_upserts": 25,
                "canon_upserts": 25,
                "raw_ok": 25,
                "raw_missing": 0,
                "raw_error": 0,
            },
            "context": {"max_canon_after_ingest": _dt.date(2026, 1, 7)},
        }

    def completeness_check(self, state: PipelineGraphState) -> dict[str, Any]:
        if self.smoke_scenario == "degraded":
            return {
                "status": "DEGRADED",
                "detail": "smoke_completeness_gap",
                "warnings": ["total_imputed=2"],
            }
        return {"status": "OK", "detail": "smoke_coverage_ok"}

    def imputation_or_replacement(self, state: PipelineGraphState) -> dict[str, Any]:
        if self.smoke_scenario == "degraded":
            return {
                "status": "DEGRADED",
                "detail": "smoke_imputation",
                "counts": {"total_imputed": 2, "canon_imputed": 2, "missing_without_prior": 0},
                "warnings": ["total_imputed=2"],
                "context": {"imputation_summary": {"total_imputed": 2, "canon_imputed": 2}},
            }
        return {"status": "SKIP", "detail": "smoke_no_imputation_needed"}

    def calc_index(self, state: PipelineGraphState) -> dict[str, Any]:
        return {
            "status": "OK",
            "detail": "smoke_levels_advanced",
            "counts": {
                "levels_rows": 1,
                "constituent_rows": 25,
                "contribution_rows": 25,
                "stats_rows": 1,
            },
            "context": {
                "calc_start_date": _dt.date(2026, 1, 7),
                "calc_end_date": _dt.date(2026, 1, 7),
                "levels_max_after": _dt.date(2026, 1, 7),
                "stats_max_after": _dt.date(2026, 1, 7),
            },
        }

    def portfolio_analytics(self, state: PipelineGraphState) -> dict[str, Any]:
        return {
            "status": "OK",
            "detail": "smoke_portfolio_advanced",
            "counts": {
                "portfolio_analytics_rows": 6,
                "portfolio_position_rows": 18,
                "portfolio_optimizer_rows": 18,
            },
            "context": {
                "portfolio_start_date": _dt.date(2026, 1, 7),
                "portfolio_end_date": _dt.date(2026, 1, 7),
                "portfolio_max_after": _dt.date(2026, 1, 7),
                "portfolio_position_max_after": _dt.date(2026, 1, 7),
            },
        }

    def release_lock(self, state: PipelineGraphState) -> dict[str, Any]:
        return {"status": "OK", "detail": "smoke_lock_released"}


def _parse_stage_result_from_store(
    state_store: PipelineStateStore,
    run_id: str,
) -> dict[str, PipelineStageResult]:
    parsed: dict[str, PipelineStageResult] = {}
    for stage_name, record in state_store.fetch_stage_statuses(run_id).items():
        payload = _json_loads(record.details)
        payload["stage"] = stage_name
        payload["status"] = _normalize_stage_status(record.status)
        parsed[stage_name] = payload  # type: ignore[assignment]
    return parsed


def _record_stage_start(
    runtime: PipelineRuntime,
    run_id: str,
    stage_name: str,
    *,
    attempt: int,
    max_attempts: int,
) -> None:
    runtime.state_store.record_stage_start(
        run_id,
        stage_name,
        details=_json_dumps(
            {
                "stage": stage_name,
                "status": "STARTED",
                "attempt": attempt,
                "max_attempts": max_attempts,
                "started_at": _iso_now(),
            }
        ),
    )


def _record_stage_end(
    runtime: PipelineRuntime,
    run_id: str,
    stage_name: str,
    result: PipelineStageResult,
) -> None:
    runtime.state_store.record_stage_end(
        run_id,
        stage_name,
        result["status"],
        details=_json_dumps(result),
    )


def _merge_context(state: PipelineGraphState, updates: dict[str, Any] | None) -> None:
    if not updates:
        return
    context = dict(state.get("context") or {})
    context.update(updates)
    state["context"] = context


def _merge_result(
    state: PipelineGraphState,
    *,
    stage_name: str,
    result: PipelineStageResult,
) -> None:
    stage_results = dict(state.get("stage_results") or {})
    stage_results[stage_name] = result
    state["stage_results"] = stage_results
    for warning in result.get("warnings") or []:
        _append_warning(state, warning)
    _merge_context(state, result.get("detail_json", {}).get("context") if False else None)


def _apply_stage_outcome(
    state: PipelineGraphState,
    stage_name: str,
    result: PipelineStageResult,
) -> None:
    stage_results = dict(state.get("stage_results") or {})
    stage_results[stage_name] = result
    state["stage_results"] = stage_results
    for warning in result.get("warnings") or []:
        _append_warning(state, warning)
    detail_json = result.get("detail_json") or {}
    if detail_json.get("context"):
        _merge_context(state, detail_json["context"])
    current_terminal = state.get("terminal_status")
    if result["status"] == "DEGRADED":
        if current_terminal not in {"failed", "blocked", "clean_skip"}:
            _mark_terminal(
                state,
                terminal_status="success_with_degradation",
                status_reason=result.get("error_token") or stage_name,
                remediation=result.get("remediation"),
            )
    elif result["status"] == "SKIP" and detail_json.get("terminal_status"):
        _mark_terminal(
            state,
            terminal_status=detail_json["terminal_status"],
            status_reason=result.get("error_token") or result.get("detail"),
            remediation=result.get("remediation"),
        )
    elif result["status"] == "FAILED":
        _mark_terminal(
            state,
            terminal_status="failed",
            status_reason=result.get("error_token") or stage_name,
            root_cause=result.get("error_token") or stage_name,
            remediation=result.get("remediation"),
        )
    elif result["status"] == "BLOCKED":
        _mark_terminal(
            state,
            terminal_status="blocked",
            status_reason=result.get("error_token") or stage_name,
            root_cause=result.get("error_token") or stage_name,
            remediation=result.get("remediation"),
        )


def _stage_executor(
    state: PipelineGraphState,
    stage_name: str,
    runtime: PipelineRuntime,
    handler,
) -> PipelineGraphState:
    next_state: PipelineGraphState = dict(state)
    parsed = _parse_stage_result_from_store(runtime.state_store, next_state["run_id"])
    if next_state.get("resume") and stage_name in parsed and parsed[stage_name]["status"] in {"OK", "DEGRADED", "SKIP"}:
        _apply_stage_outcome(next_state, stage_name, parsed[stage_name])
        return next_state

    policy = runtime.policy_for_stage(stage_name)
    last_error_token: str | None = None
    same_error_count = 0
    for attempt in range(1, policy["max_attempts"] + 1):
        _record_stage_start(
            runtime,
            next_state["run_id"],
            stage_name,
            attempt=attempt,
            max_attempts=policy["max_attempts"],
        )
        started = time.monotonic()
        raw_result: dict[str, Any]
        try:
            raw_result = handler(next_state) or {}
        except Exception as exc:
            remediation = None
            if stage_name == "determine_target_dates":
                remediation = "Inspect target-date calendar/provider readiness inputs, then rerun the pipeline."
            raw_result = {
                "status": "FAILED",
                "detail": f"{stage_name}_exception",
                "error": str(exc),
                "error_token": stage_name,
                "retryable": _is_oracle_transient_error(exc),
                "remediation": remediation,
            }

        status = _normalize_stage_status(raw_result.get("status"))
        result: PipelineStageResult = {
            "stage": stage_name,
            "status": status,
            "detail": raw_result.get("detail"),
            "detail_json": {
                "context": raw_result.get("context") or {},
                "counts": raw_result.get("counts") or {},
                "warnings": raw_result.get("warnings") or [],
                "terminal_status": raw_result.get("terminal_status"),
            },
            "error": raw_result.get("error"),
            "error_token": raw_result.get("error_token"),
            "remediation": raw_result.get("remediation"),
            "retryable": bool(raw_result.get("retryable")),
            "attempts": attempt,
            "started_at": _iso_now(),
            "ended_at": _iso_now(),
            "duration_sec": round(time.monotonic() - started, 3),
            "counts": raw_result.get("counts") or {},
            "warnings": raw_result.get("warnings") or [],
        }
        _record_stage_end(runtime, next_state["run_id"], stage_name, result)
        if result["detail_json"].get("context"):
            _merge_context(next_state, result["detail_json"]["context"])
        if status == "OK" and attempt > 1 and next_state.get("status_reason") in {
            stage_name,
            last_error_token,
            result.get("error_token"),
        }:
            next_state["terminal_status"] = None
            next_state["status_reason"] = None
            next_state["root_cause"] = None
            next_state["remediation"] = None
        _apply_stage_outcome(next_state, stage_name, result)

        if status in {"OK", "DEGRADED", "SKIP", "BLOCKED"}:
            return next_state

        error_token = result.get("error_token") or stage_name
        if error_token == last_error_token:
            same_error_count += 1
        else:
            same_error_count = 1
        last_error_token = error_token

        if not result.get("retryable"):
            return next_state
        if same_error_count >= 2:
            _append_warning(next_state, f"repeat_failure:{stage_name}:{error_token}")
            return next_state
        if attempt < policy["max_attempts"]:
            time.sleep(policy["backoff_base_sec"] * (2 ** (attempt - 1)))
    return next_state


def _make_stage_node(stage_name: str, runtime: PipelineRuntime):
    def _node(state: PipelineGraphState) -> PipelineGraphState:
        handler = getattr(runtime, stage_name)
        return _stage_executor(state, stage_name, runtime, handler)

    return _node


def _set_context_default(context: dict[str, Any], key: str, value: Any) -> None:
    if value in {None, ""}:
        return
    existing = context.get(key)
    if existing in {None, ""}:
        context[key] = value


def _hydrate_report_context_with_health_snapshot(
    state: PipelineGraphState,
    context: dict[str, Any],
) -> tuple[dict[str, Any], list[str]]:
    terminal_status = _derive_terminal_status(state)
    preflight_status = ((state.get("stage_results") or {}).get("preflight_oracle") or {}).get("status")
    if terminal_status not in {"failed", "blocked", "clean_skip"} or preflight_status != "OK":
        return context, []

    needs_snapshot = any(
        context.get(key) in {None, ""}
        for key in (
            "calendar_max_date",
            "max_canon_before",
            "max_level_before",
            "max_stats_before",
            "max_portfolio_before",
            "max_portfolio_position_before",
            "portfolio_position_max_after",
        )
    )
    if not needs_snapshot:
        return context, []

    try:
        health = collect_health_snapshot(
            stage_durations={
                stage_name: float((result or {}).get("duration_sec") or 0.0)
                for stage_name, result in (state.get("stage_results") or {}).items()
                if isinstance(result, dict)
            },
            last_error=_report_root_cause(state),
        )
    except Exception as exc:
        return context, [f"report_health_snapshot_failed:{exc}"]

    enriched = dict(context)
    _set_context_default(enriched, "calendar_max_date", health.get("calendar_max_date"))
    _set_context_default(enriched, "expected_target_date", health.get("calendar_max_date"))
    _set_context_default(enriched, "expected_target_source", "calendar_snapshot")
    _set_context_default(enriched, "max_canon_before", health.get("canon_max_date"))
    _set_context_default(enriched, "max_level_before", health.get("levels_max_date"))
    _set_context_default(enriched, "max_stats_before", health.get("stats_max_date"))
    _set_context_default(enriched, "stats_max_after", health.get("stats_max_date"))
    _set_context_default(enriched, "max_portfolio_before", health.get("portfolio_max_date"))
    _set_context_default(enriched, "max_portfolio_position_before", health.get("portfolio_position_max_date"))
    _set_context_default(enriched, "portfolio_position_max_after", health.get("portfolio_position_max_date"))
    _set_context_default(enriched, "repo_root", health.get("repo_root"))
    _set_context_default(enriched, "repo_head", health.get("repo_head"))
    return enriched, []


def _generate_run_report(state: PipelineGraphState, runtime: PipelineRuntime) -> PipelineGraphState:
    next_state = _refresh_pipeline_report(dict(state), runtime)
    report_paths = (next_state.get("context") or {}).get("report_paths") or {}
    result: PipelineStageResult = {
        "stage": "generate_run_report",
        "status": "OK",
        "detail": f"report_json={report_paths.get('json_path')}",
        "detail_json": {"context": {"report_paths": report_paths}},
        "attempts": 1,
        "started_at": _iso_now(),
        "ended_at": _iso_now(),
        "duration_sec": 0.0,
        "counts": report_paths,
        "warnings": [],
    }
    _record_stage_end(runtime, next_state["run_id"], "generate_run_report", result)
    _apply_stage_outcome(next_state, "generate_run_report", result)
    return next_state


def _refresh_pipeline_report(state: PipelineGraphState, runtime: PipelineRuntime) -> PipelineGraphState:
    next_state: PipelineGraphState = dict(state)
    terminal_status = _derive_terminal_status(next_state)
    next_state["terminal_status"] = terminal_status
    report_context, snapshot_warnings = _hydrate_report_context_with_health_snapshot(
        next_state,
        dict(next_state.get("context") or {}),
    )
    report_context.setdefault(
        "telemetry_path",
        str(runtime.telemetry_dir / f"sc_idx_pipeline_{next_state['run_id']}.json"),
    )
    for warning in snapshot_warnings:
        _append_warning(next_state, warning)
    summary = build_pipeline_run_summary(
        run_id=next_state["run_id"],
        terminal_status=terminal_status,
        started_at=next_state["started_at"],
        stage_results=next_state.get("stage_results") or {},
        context=report_context,
        warnings=next_state.get("warnings") or [],
        status_reason=next_state.get("status_reason"),
        root_cause=_report_root_cause(next_state),
        remediation=next_state.get("remediation"),
    )
    report_paths = write_pipeline_run_artifacts(
        run_id=next_state["run_id"],
        summary=summary,
        report_text=format_pipeline_terminal_report(summary),
        report_dir=runtime.report_dir,
    )
    report_context.update({"report_paths": report_paths})
    next_state["context"] = report_context
    summary = build_pipeline_run_summary(
        run_id=next_state["run_id"],
        terminal_status=terminal_status,
        started_at=next_state["started_at"],
        stage_results=next_state.get("stage_results") or {},
        context=report_context,
        warnings=next_state.get("warnings") or [],
        status_reason=next_state.get("status_reason"),
        root_cause=_report_root_cause(next_state),
        remediation=next_state.get("remediation"),
    )
    report_paths = write_pipeline_run_artifacts(
        run_id=next_state["run_id"],
        summary=summary,
        report_text=format_pipeline_terminal_report(summary),
        report_dir=runtime.report_dir,
    )
    next_state["report"] = summary
    return next_state


def _decide_alerts(state: PipelineGraphState, runtime: PipelineRuntime) -> PipelineGraphState:
    next_state: PipelineGraphState = dict(state)
    summary = dict(next_state.get("report") or {})
    if not summary:
        next_state = _refresh_pipeline_report(next_state, runtime)
        summary = dict(next_state.get("report") or {})
    terminal_status = _derive_terminal_status(next_state)
    freshness_health = (
        ((summary.get("freshness") or {}).get("health") or {})
        if isinstance((summary.get("freshness") or {}).get("health"), dict)
        else {}
    )
    degraded_repeat_threshold = max(2, _env_int("SC_IDX_ALERT_DEGRADED_REPEAT_THRESHOLD", 2))
    recent_terminal_history = [terminal_status] + _fetch_recent_terminal_history(limit=max(5, degraded_repeat_threshold + 2))
    degraded_streak = _leading_status_count(recent_terminal_history, "success_with_degradation")
    clean_skip_streak = _leading_status_count(recent_terminal_history, "clean_skip")
    _merge_context(next_state, {"recent_terminal_history": recent_terminal_history})
    summary["recent_terminal_history"] = recent_terminal_history
    subject = None
    alert_name = None
    should_send = False
    trigger_reason = None
    if terminal_status in {"failed", "blocked"}:
        alert_name = f"sc_idx_pipeline_{terminal_status}"
        subject = f"SC_IDX pipeline {terminal_status.upper()} on VM1 (run_id={next_state['run_id']})"
        should_send = True
        trigger_reason = terminal_status
    elif freshness_health.get("verdict") == "stale":
        alert_name = "sc_idx_pipeline_stale"
        subject = f"SC_IDX pipeline STALE on VM1 (run_id={next_state['run_id']})"
        should_send = True
        trigger_reason = str(freshness_health.get("reason") or "stale_freshness")
    elif terminal_status == "success_with_degradation" and degraded_streak >= degraded_repeat_threshold:
        alert_name = "sc_idx_pipeline_repeated_degraded"
        subject = (
            "SC_IDX pipeline REPEATED DEGRADED on VM1 "
            f"(run_id={next_state['run_id']} streak={degraded_streak})"
        )
        should_send = True
        trigger_reason = f"repeated_degraded:{degraded_streak}"
    elif next_state.get("status_reason") == "daily_budget_stop" and os.getenv("SC_IDX_EMAIL_ON_BUDGET_STOP") == "1":
        alert_name = "sc_idx_budget_stop"
        subject = f"SC_IDX pipeline DAILY_BUDGET_STOP on VM1 (run_id={next_state['run_id']})"
        should_send = True
        trigger_reason = "daily_budget_stop"
    elif terminal_status == "success_with_degradation" and os.getenv("SC_IDX_EMAIL_ON_DEGRADED") == "1":
        alert_name = "sc_idx_pipeline_degraded"
        subject = f"SC_IDX pipeline DEGRADED on VM1 (run_id={next_state['run_id']})"
        should_send = True
        trigger_reason = "degraded_opt_in"

    alert_payload = {
        "decision": "skipped",
        "alert_name": alert_name,
        "email_sent": False,
        "deduplicated": False,
        "gate": None,
        "delivery": None,
        "trigger": terminal_status,
        "trigger_reason": trigger_reason,
        "freshness_verdict": freshness_health.get("verdict"),
        "stale_signals": list(freshness_health.get("stale_signals") or []),
        "recent_terminal_history": recent_terminal_history,
        "degraded_streak": degraded_streak,
        "clean_skip_streak": clean_skip_streak,
    }
    if next_state.get("smoke"):
        alert_payload["decision"] = "skipped"
    elif should_send and alert_name and subject:
        body = format_pipeline_terminal_report(summary)
        try:
            gate = evaluate_alert_gate(alert_name, detail=body)
            alert_payload["gate"] = gate
            alert_payload["delivery"] = smtp_configuration_status()
            if gate["should_send"]:
                delivery = send_email_result(subject, body)
                alert_payload["delivery"] = delivery
                alert_payload["email_sent"] = bool(delivery.get("ok"))
                if delivery.get("ok"):
                    mark_alert_sent(
                        alert_name,
                        status=TERMINAL_SHORT_STATUS[terminal_status],
                        detail=body,
                    )
                    alert_payload["decision"] = "sent"
                else:
                    alert_payload["decision"] = "send_failed"
                    _append_warning(
                        next_state,
                        "alert_send_failed:"
                        + str(delivery.get("delivery_state") or delivery.get("error_class") or "unknown"),
                    )
            else:
                alert_payload["decision"] = "suppressed"
                alert_payload["deduplicated"] = True
        except Exception as exc:
            alert_payload["decision"] = "error"
            alert_payload["error"] = str(exc)
            _append_warning(next_state, f"alert_decision_failed:{exc}")

    _merge_context(next_state, {"alert_payload": alert_payload})
    next_state["alert"] = alert_payload
    next_state = _refresh_pipeline_report(next_state, runtime)
    result: PipelineStageResult = {
        "stage": "decide_alerts",
        "status": "DEGRADED" if alert_payload.get("decision") in {"error", "send_failed"} else "OK",
        "detail": f"alert_decision={alert_payload['decision']}",
        "detail_json": {"context": {"alert_payload": alert_payload}},
        "attempts": 1,
        "started_at": _iso_now(),
        "ended_at": _iso_now(),
        "duration_sec": 0.0,
        "counts": alert_payload,
        "warnings": (
            [f"alert_decision_failed:{alert_payload['error']}"] if alert_payload.get("error") else []
        )
        + (
            [
                "alert_send_failed:"
                + str(
                    (alert_payload.get("delivery") or {}).get("delivery_state")
                    or (alert_payload.get("delivery") or {}).get("error_class")
                    or "unknown"
                )
            ]
            if alert_payload.get("decision") == "send_failed"
            else []
        ),
    }
    _record_stage_end(runtime, next_state["run_id"], "decide_alerts", result)
    _apply_stage_outcome(next_state, "decide_alerts", result)
    return next_state


def _emit_telemetry(state: PipelineGraphState, runtime: PipelineRuntime) -> PipelineGraphState:
    next_state: PipelineGraphState = dict(state)
    runtime.telemetry_dir.mkdir(parents=True, exist_ok=True)
    report = dict(next_state.get("report") or {})
    alert = dict(next_state.get("alert") or {})
    telemetry_payload = {
        "run_id": next_state["run_id"],
        "terminal_status": _derive_terminal_status(next_state),
        "status_reason": next_state.get("status_reason"),
        "root_cause": _report_root_cause(next_state),
        "remediation": next_state.get("remediation"),
        "started_at": next_state.get("started_at"),
        "ended_at": (next_state.get("context") or {}).get("ended_at"),
        "duration_sec": (report or {}).get("duration_sec"),
        "report_generated": bool(report),
        "email_sent": bool(alert.get("email_sent")),
        "alert": alert,
        "warnings": next_state.get("warnings") or [],
        "stage_results": next_state.get("stage_results") or {},
        "retry_counts": (report or {}).get("retry_counts"),
        "total_retry_count": (report or {}).get("total_retry_count"),
        "freshness": dict((report or {}).get("freshness") or {}),
        "alignment": (report or {}).get("alignment"),
        "provider_readiness": (report or {}).get("provider_readiness"),
        "artifact_paths": dict((report or {}).get("artifact_paths") or {}),
        "runtime_identity": dict((report or {}).get("runtime_identity") or {}),
        "recent_terminal_history": list((report or {}).get("recent_terminal_history") or []),
    }
    telemetry_path = runtime.telemetry_dir / f"sc_idx_pipeline_{next_state['run_id']}.json"
    latest_path = runtime.telemetry_dir / "sc_idx_pipeline_latest.json"
    telemetry_payload["artifact_paths"]["telemetry_path"] = str(telemetry_path)
    payload_text = _json_dumps(telemetry_payload) + "\n"
    telemetry_path.write_text(payload_text, encoding="utf-8")
    latest_path.write_text(payload_text, encoding="utf-8")
    print(f"sc_idx_pipeline_telemetry {payload_text.strip()}", flush=True)
    _merge_context(next_state, {"telemetry_path": str(telemetry_path)})
    next_state["telemetry"] = telemetry_payload
    next_state = _refresh_pipeline_report(next_state, runtime)

    result: PipelineStageResult = {
        "stage": "emit_telemetry",
        "status": "OK",
        "detail": f"telemetry_path={telemetry_path}",
        "detail_json": {"context": {"telemetry_path": str(telemetry_path)}},
        "attempts": 1,
        "started_at": _iso_now(),
        "ended_at": _iso_now(),
        "duration_sec": 0.0,
        "counts": {"telemetry_path": str(telemetry_path)},
        "warnings": [],
    }
    _record_stage_end(runtime, next_state["run_id"], "emit_telemetry", result)
    _apply_stage_outcome(next_state, "emit_telemetry", result)
    return next_state


def _persist_terminal_status(state: PipelineGraphState, runtime: PipelineRuntime) -> PipelineGraphState:
    next_state: PipelineGraphState = dict(state)
    terminal_status = _derive_terminal_status(next_state)
    short_status = TERMINAL_SHORT_STATUS[terminal_status]
    context = dict(next_state.get("context") or {})
    if not context.get("ended_at"):
        context["ended_at"] = _iso_now()
    next_state["context"] = context
    next_state = _refresh_pipeline_report(next_state, runtime)
    report = dict(next_state.get("report") or {})
    telemetry = dict(next_state.get("telemetry") or {})
    telemetry_path = context.get("telemetry_path")
    if telemetry and telemetry_path:
        telemetry["ended_at"] = context.get("ended_at")
        telemetry["duration_sec"] = report.get("duration_sec")
        telemetry["artifact_paths"] = dict((report or {}).get("artifact_paths") or {})
        telemetry["artifact_paths"]["telemetry_path"] = telemetry_path
        payload_text = _json_dumps(telemetry) + "\n"
        telemetry_file = Path(str(telemetry_path))
        telemetry_file.write_text(payload_text, encoding="utf-8")
        (runtime.telemetry_dir / "sc_idx_pipeline_latest.json").write_text(payload_text, encoding="utf-8")
        next_state["telemetry"] = telemetry
    try:
        if not next_state.get("smoke"):
            health = collect_health_snapshot(
                stage_durations={
                    stage_name: float(result.get("duration_sec") or 0.0)
                    for stage_name, result in (next_state.get("stage_results") or {}).items()
                },
                last_error=_report_root_cause(next_state),
            )
            write_health_artifact(health)
            finish_run(
                next_state["run_id"],
                status=short_status,
                provider_calls_used=(report.get("counts") or {}).get("provider_calls_used"),
                raw_upserts=(report.get("counts") or {}).get("raw_upserts"),
                canon_upserts=(report.get("counts") or {}).get("canon_upserts"),
                raw_ok=(report.get("counts") or {}).get("raw_ok"),
                raw_missing=(report.get("counts") or {}).get("raw_missing"),
                raw_error=(report.get("counts") or {}).get("raw_error"),
                max_provider_calls=context.get("max_provider_calls"),
                usage_current=context.get("provider_usage_current"),
                usage_limit=context.get("provider_usage_limit"),
                usage_remaining=context.get("provider_usage_remaining"),
                oracle_user=context.get("oracle_user"),
                error=format_pipeline_terminal_report(report)[:3900] if report else None,
            )
    except Exception as exc:
        _append_warning(next_state, f"persist_terminal_status_failed:{exc}")
    result: PipelineStageResult = {
        "stage": "persist_terminal_status",
        "status": "DEGRADED" if next_state.get("warnings") else "OK",
        "detail": f"terminal_status={terminal_status}",
        "detail_json": {"context": {"terminal_status": terminal_status}},
        "attempts": 1,
        "started_at": _iso_now(),
        "ended_at": _iso_now(),
        "duration_sec": 0.0,
        "counts": {"terminal_status": terminal_status, "short_status": short_status},
        "warnings": [w for w in (next_state.get("warnings") or []) if w.startswith("persist_terminal_status_failed:")],
    }
    _record_stage_end(runtime, next_state["run_id"], "persist_terminal_status", result)
    _apply_stage_outcome(next_state, "persist_terminal_status", result)
    return next_state


def _route_after_preflight(state: PipelineGraphState) -> str:
    terminal = _derive_terminal_status(state)
    if terminal in {"failed", "blocked"}:
        return "generate_run_report"
    return "acquire_lock"


def _route_after_acquire_lock(state: PipelineGraphState) -> str:
    terminal = _derive_terminal_status(state)
    if terminal in {"failed", "blocked"}:
        return "generate_run_report"
    return "determine_target_dates"


def _route_after_determine(state: PipelineGraphState) -> str:
    terminal = _derive_terminal_status(state)
    if terminal in {"clean_skip", "failed", "blocked"}:
        return "generate_run_report"
    return "readiness_probe"


def _route_after_readiness(state: PipelineGraphState) -> str:
    terminal = _derive_terminal_status(state)
    if terminal in {"clean_skip", "failed", "blocked"}:
        return "generate_run_report"
    return "ingest_prices"


def _route_after_ingest(state: PipelineGraphState) -> str:
    terminal = _derive_terminal_status(state)
    if terminal in {"failed", "blocked"}:
        return "generate_run_report"
    return "completeness_check"


def _route_after_completeness(state: PipelineGraphState) -> str:
    terminal = _derive_terminal_status(state)
    if terminal in {"failed", "blocked"}:
        return "generate_run_report"
    return "imputation_or_replacement"


def _route_after_impute(state: PipelineGraphState) -> str:
    terminal = _derive_terminal_status(state)
    if terminal in {"failed", "blocked"}:
        return "generate_run_report"
    return "calc_index"


def _route_after_calc(state: PipelineGraphState) -> str:
    terminal = _derive_terminal_status(state)
    if terminal in {"failed", "blocked"}:
        return "generate_run_report"
    return "portfolio_analytics"


def _route_after_portfolio(state: PipelineGraphState) -> str:
    terminal = _derive_terminal_status(state)
    if terminal in {"failed", "blocked"}:
        return "generate_run_report"
    return "generate_run_report"


def build_pipeline_graph(runtime: PipelineRuntime):
    graph = StateGraph(PipelineGraphState)
    for stage_name in [
        "preflight_oracle",
        "acquire_lock",
        "determine_target_dates",
        "readiness_probe",
        "ingest_prices",
        "completeness_check",
        "imputation_or_replacement",
        "calc_index",
        "portfolio_analytics",
        "release_lock",
    ]:
        graph.add_node(stage_name, _make_stage_node(stage_name, runtime))
    graph.add_node("generate_run_report", lambda state: _generate_run_report(state, runtime))
    graph.add_node("decide_alerts", lambda state: _decide_alerts(state, runtime))
    graph.add_node("emit_telemetry", lambda state: _emit_telemetry(state, runtime))
    graph.add_node("persist_terminal_status", lambda state: _persist_terminal_status(state, runtime))

    graph.add_edge(START, "preflight_oracle")
    graph.add_conditional_edges("preflight_oracle", _route_after_preflight)
    graph.add_conditional_edges("acquire_lock", _route_after_acquire_lock)
    graph.add_conditional_edges("determine_target_dates", _route_after_determine)
    graph.add_conditional_edges("readiness_probe", _route_after_readiness)
    graph.add_conditional_edges("ingest_prices", _route_after_ingest)
    graph.add_conditional_edges("completeness_check", _route_after_completeness)
    graph.add_conditional_edges("imputation_or_replacement", _route_after_impute)
    graph.add_conditional_edges("calc_index", _route_after_calc)
    graph.add_conditional_edges("portfolio_analytics", _route_after_portfolio)
    graph.add_edge("generate_run_report", "decide_alerts")
    graph.add_edge("decide_alerts", "emit_telemetry")
    graph.add_edge("emit_telemetry", "persist_terminal_status")
    graph.add_edge("persist_terminal_status", "release_lock")
    graph.add_edge("release_lock", END)
    return graph.compile()


def _initial_state(args: PipelineArgs, run_id: str) -> PipelineGraphState:
    return {
        "run_id": run_id,
        "run_date": _utc_now().date().isoformat(),
        "started_at": _iso_now(),
        "resume": args.resume and not args.restart,
        "restart": args.restart,
        "smoke": args.smoke,
        "skip_ingest": args.skip_ingest,
        "smoke_scenario": args.smoke_scenario,
        "warnings": [],
        "stage_results": {},
        "context": {
            "repo_root": str(REPO_ROOT.resolve()),
            "repo_head": _git_head(),
        },
        "report": {},
        "alert": {},
        "telemetry": {},
        "terminal_status": None,
    }


def _select_runtime(args: PipelineArgs) -> PipelineRuntime:
    runtime_cls: type[SCIdxPipelineRuntime] = SmokePipelineRuntime if args.smoke else SCIdxPipelineRuntime
    if args.smoke:
        return runtime_cls(smoke_scenario=args.smoke_scenario, report_dir=args.report_dir)  # type: ignore[arg-type]
    return runtime_cls(report_dir=args.report_dir)


def run_pipeline(args: PipelineArgs) -> tuple[int, PipelineGraphState]:
    runtime = _select_runtime(args)
    run_date = _utc_now().date()
    resume_run_id = runtime.state_store.fetch_resume_run_id(run_date=run_date) if args.resume and not args.restart else None
    run_id = resume_run_id or runtime.state_store.create_run_id()
    state = _initial_state(args, run_id)
    if not args.smoke:
        start_run(
            PIPELINE_NAME,
            end_date=run_date,
            provider="PIPELINE",
            max_provider_calls=0,
            meta={"start_date": BASE_DATE, "run_id": run_id},
        )
    graph = build_pipeline_graph(runtime)
    final_state = graph.invoke(state)
    terminal_status = _derive_terminal_status(final_state)
    final_state["terminal_status"] = terminal_status
    # Preserve the failed terminal row and its alert, but avoid systemd retries
    # while an operator needs to review the same deterministic observation.
    if terminal_status == "failed" and (final_state.get("context") or {}).get("price_validation"):
        return 2, final_state
    return _exit_code_for_terminal(terminal_status), final_state


__all__ = [
    "PipelineArgs",
    "PipelineGraphState",
    "SCIdxPipelineRuntime",
    "SmokePipelineRuntime",
    "TERMINAL_SHORT_STATUS",
    "build_pipeline_graph",
    "run_pipeline",
]
