import datetime as dt
import inspect
import json
from dataclasses import dataclass
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
APP_ROOT = REPO_ROOT / "app"
for path in (REPO_ROOT, APP_ROOT):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

from index_engine.orchestration import (
    PipelineArgs,
    PipelineGraphState,
    SCIdxPipelineRuntime,
    SmokePipelineRuntime,
    _decide_alerts,
    build_pipeline_graph,
    run_pipeline,
)
import index_engine.orchestration as orchestration
import tools.index_engine.run_pipeline as pipeline_cli
from tools.index_engine import run_daily


_real_calendar_window = orchestration.local_work.calendar_window


@pytest.fixture(autouse=True)
def _stub_provider_call_estimate(monkeypatch):
    monkeypatch.setattr(orchestration.local_work, "assess", lambda *args: {})
    monkeypatch.setattr(orchestration.engine_db, "fetch_trading_days", lambda *args: [])
    # Existing provider-path tests model a calendar that requires refresh.
    monkeypatch.setattr(orchestration.local_work, "calendar_window", lambda today: [])
    monkeypatch.setattr(
        orchestration.engine_db,
        "fetch_impacted_tickers_for_trade_date",
        lambda _trade_date: ["AAPL"],
    )
    monkeypatch.setattr(
        orchestration.engine_db,
        "fetch_distinct_tech100_tickers",
        lambda: ["AAPL"],
    )


@dataclass
class _Record:
    status: str
    details: str | None = None
    started_at: dt.datetime | None = None
    ended_at: dt.datetime | None = None


class _FakeStore:
    def __init__(self, stage_records=None):
        self.stage_records = stage_records or {}

    def create_run_id(self):
        return "run-test"

    def fetch_resume_run_id(self, run_date=None):
        return "run-test"

    def fetch_stage_statuses(self, run_id):
        return self.stage_records

    def record_stage_start(self, run_id, stage_name, details=None):
        now = dt.datetime(2026, 1, 7, tzinfo=dt.timezone.utc)
        self.stage_records[stage_name] = _Record(
            status="STARTED",
            details=details,
            started_at=now,
            ended_at=None,
        )

    def record_stage_end(self, run_id, stage_name, status, details=None):
        now = dt.datetime(2026, 1, 7, tzinfo=dt.timezone.utc)
        self.stage_records[stage_name] = _Record(
            status=status,
            details=details,
            started_at=now,
            ended_at=now,
        )


def _state(**overrides) -> PipelineGraphState:
    state: PipelineGraphState = {
        "run_id": "run-test",
        "run_date": "2026-01-07",
        "started_at": "2026-01-07T00:00:00+00:00",
        "resume": False,
        "restart": True,
        "smoke": True,
        "skip_ingest": False,
        "smoke_scenario": "success",
        "warnings": [],
        "stage_results": {},
        "context": {},
        "report": {},
        "alert": {},
        "telemetry": {},
        "terminal_status": None,
    }
    state.update(overrides)
    return state


def test_smoke_success_writes_report_and_terminal_state(tmp_path):
    exit_code, state = run_pipeline(
        PipelineArgs(smoke=True, smoke_scenario="success", report_dir=tmp_path, restart=True)
    )

    report_paths = (state.get("context") or {}).get("report_paths") or {}
    assert exit_code == 0
    assert state["terminal_status"] == "success"
    assert state["report"]["ended_at"] is not None
    assert state["telemetry"]["ended_at"] is not None
    assert state["report"]["duration_sec"] is not None
    assert state["report"]["failed_stage"] is None
    assert Path(report_paths["json_path"]).exists()
    assert Path(report_paths["text_path"]).exists()


def test_smoke_terminal_scenarios(tmp_path):
    scenarios = {
        "clean_skip": (0, "clean_skip"),
        "failed": (1, "failed"),
        "blocked": (2, "blocked"),
        "degraded": (0, "success_with_degradation"),
    }

    for scenario, expected in scenarios.items():
        exit_code, state = run_pipeline(
            PipelineArgs(smoke=True, smoke_scenario=scenario, report_dir=tmp_path / scenario, restart=True)
        )
        assert exit_code == expected[0]
        assert state["terminal_status"] == expected[1]


def test_graph_retries_transient_stage_once_then_recovers(tmp_path):
    class RetryRuntime(SmokePipelineRuntime):
        def __init__(self):
            super().__init__(
                smoke_scenario="success",
                report_dir=tmp_path,
                state_store=_FakeStore(),
            )
            self.completeness_attempts = 0

        def completeness_check(self, state):
            self.completeness_attempts += 1
            if self.completeness_attempts == 1:
                return {
                    "status": "FAILED",
                    "detail": "transient_oracle",
                    "error": "ORA-12545: Connect failed",
                    "error_token": "oracle_transient",
                    "retryable": True,
                }
            return {"status": "OK", "detail": "recovered"}

    runtime = RetryRuntime()
    graph = build_pipeline_graph(runtime)
    final_state = graph.invoke(_state())

    assert runtime.completeness_attempts == 2
    assert final_state["terminal_status"] == "success"
    assert final_state["stage_results"]["completeness_check"]["status"] == "OK"


def test_resume_skips_completed_stage(tmp_path):
    stage_payload = {
        "stage": "preflight_oracle",
        "status": "OK",
        "detail": "oracle_user=RESUMED",
        "detail_json": {"context": {"oracle_user": "RESUMED"}, "counts": {}, "warnings": []},
        "attempts": 1,
        "started_at": "2026-01-07T00:00:00+00:00",
        "ended_at": "2026-01-07T00:00:00+00:00",
        "duration_sec": 0.0,
        "counts": {},
        "warnings": [],
    }
    store = _FakeStore(
        {
            "preflight_oracle": _Record(
                status="OK",
                details=json.dumps(stage_payload),
                started_at=dt.datetime(2026, 1, 7, tzinfo=dt.timezone.utc),
                ended_at=dt.datetime(2026, 1, 7, tzinfo=dt.timezone.utc),
            )
        }
    )

    class ResumeRuntime(SmokePipelineRuntime):
        def __init__(self):
            super().__init__(smoke_scenario="success", report_dir=tmp_path, state_store=store)
            self.preflight_calls = 0

        def preflight_oracle(self, state):
            self.preflight_calls += 1
            return super().preflight_oracle(state)

    runtime = ResumeRuntime()
    graph = build_pipeline_graph(runtime)
    final_state = graph.invoke(_state(resume=True, restart=False))

    assert runtime.preflight_calls == 0
    assert final_state["stage_results"]["preflight_oracle"]["detail"] == "oracle_user=RESUMED"
    assert final_state["terminal_status"] == "success"


def test_blocked_acquire_lock_short_circuits_before_determine(tmp_path):
    class LockBlockedRuntime(SmokePipelineRuntime):
        def __init__(self):
            super().__init__(
                smoke_scenario="success",
                report_dir=tmp_path,
                state_store=_FakeStore(),
            )
            self.determine_calls = 0

        def acquire_lock(self, state):
            return {
                "status": "BLOCKED",
                "detail": "lock_busy:/tmp/sc_idx_pipeline.lock",
                "error": "another sc_idx_pipeline run is active",
                "error_token": "lock_busy",
                "remediation": "Wait for the active run to conclude, then rerun the pipeline once.",
            }

        def determine_target_dates(self, state):
            self.determine_calls += 1
            return super().determine_target_dates(state)

    runtime = LockBlockedRuntime()
    graph = build_pipeline_graph(runtime)
    final_state = graph.invoke(_state())

    assert runtime.determine_calls == 0
    assert final_state["terminal_status"] == "blocked"
    assert final_state["stage_results"]["acquire_lock"]["status"] == "BLOCKED"
    assert "determine_target_dates" not in final_state["stage_results"]


def test_blocked_acquire_lock_uses_health_snapshot_for_freshness(tmp_path, monkeypatch):
    class LockBlockedRuntime(SmokePipelineRuntime):
        def __init__(self):
            super().__init__(
                smoke_scenario="success",
                report_dir=tmp_path,
                state_store=_FakeStore(),
            )

        def acquire_lock(self, state):
            return {
                "status": "BLOCKED",
                "detail": "lock_busy:/tmp/sc_idx_pipeline.lock",
                "error": "another sc_idx_pipeline run is active",
                "error_token": "lock_busy",
                "remediation": "Wait for the active run to conclude, then rerun the pipeline once.",
            }

    monkeypatch.setattr(
        orchestration,
        "collect_health_snapshot",
        lambda **_: {
            "calendar_max_date": "2026-01-08",
            "canon_max_date": "2026-01-05",
            "levels_max_date": "2026-01-05",
            "stats_max_date": "2026-01-05",
            "portfolio_max_date": "2026-01-05",
            "portfolio_position_max_date": "2026-01-05",
            "repo_root": "/repo",
            "repo_head": "abc1234",
        },
    )

    runtime = LockBlockedRuntime()
    graph = build_pipeline_graph(runtime)
    final_state = graph.invoke(_state())

    report = final_state["report"]
    assert report["freshness"]["expected_target_date"] == "2026-01-08"
    assert report["freshness"]["levels_max_date"] == "2026-01-05"
    assert report["freshness"]["health"]["verdict"] == "stale"
    assert report["operational_state"]["lock_contention"] is True
    assert report["runtime_identity"]["repo_head"] == "abc1234"


def test_graph_runs_portfolio_stage_before_report(tmp_path):
    class PortfolioRuntime(SmokePipelineRuntime):
        def __init__(self):
            super().__init__(
                smoke_scenario="success",
                report_dir=tmp_path,
                state_store=_FakeStore(),
            )
            self.portfolio_calls = 0

        def portfolio_analytics(self, state):
            self.portfolio_calls += 1
            return {
                "status": "OK",
                "detail": "portfolio_advanced_to=2026-01-07",
                "counts": {
                    "portfolio_analytics_rows": 6,
                    "portfolio_position_rows": 18,
                    "portfolio_optimizer_rows": 18,
                },
                "context": {"portfolio_max_after": dt.date(2026, 1, 7)},
            }

    runtime = PortfolioRuntime()
    graph = build_pipeline_graph(runtime)
    final_state = graph.invoke(_state())

    assert runtime.portfolio_calls == 1
    assert final_state["stage_results"]["portfolio_analytics"]["status"] == "OK"
    assert final_state["report"]["counts"]["portfolio_analytics_rows"] == 6


def test_cli_honors_skip_ingest_env(monkeypatch):
    captured = {}

    def _fake_run_pipeline(args):
        captured["args"] = args
        return 0, {"terminal_status": "success"}

    monkeypatch.setenv("SC_IDX_PIPELINE_SKIP_INGEST", "1")
    monkeypatch.setattr(pipeline_cli, "run_pipeline", _fake_run_pipeline)

    exit_code = pipeline_cli.main([])

    assert exit_code == 0
    assert captured["args"].skip_ingest is True


def test_determine_target_dates_uses_defaults_for_blank_budget_env(monkeypatch, tmp_path):
    trading_days = [dt.date(2026, 3, 25), dt.date(2026, 3, 26)]
    provider = SimpleNamespace(
        fetch_api_usage=lambda: {"daily_current_usage": 1, "daily_plan_limit": 800, "minute_current_usage": 1, "minute_plan_limit": 8},
        fetch_single_day_bar=lambda _symbol, day: [{"trade_date": day.isoformat(), "close": "1"}],
    )
    trading_days_module = SimpleNamespace(update_trading_days_with_retry=lambda **kwargs: (True, None))
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        TRADING_DAYS_RETRY_ENV="SC_IDX_TRADING_DAYS_RETRY_ATTEMPTS",
        TRADING_DAYS_RETRY_BASE_ENV="SC_IDX_TRADING_DAYS_RETRY_BASE_SEC",
        PROVIDER_READY_LOOKBACK_DAYS_ENV="SC_IDX_PROVIDER_READY_LOOKBACK_DAYS",
        DEFAULT_PROVIDER_READY_LOOKBACK_DAYS=5,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: trading_days_module,
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (
            daily_limit - calls_used_today,
            max(0, daily_limit - calls_used_today - daily_buffer),
        ),
        _resolve_end_date=lambda provider, probe_symbol, today_utc: (
            dt.date(2026, 3, 26),
            trading_days,
            dt.date(2026, 3, 26),
        ),
        derive_expected_target_date=lambda provider_latest, today_utc, trading_days, allow_weekday_fallback: (
            dt.date(2026, 3, 26),
            "provider_guard",
            trading_days,
            [],
        ),
        select_next_missing_trading_day=lambda trading_days, max_canon_trade_date=None: dt.date(2026, 3, 26),
        _probe_with_fallback=run_daily._probe_with_fallback,
        compute_eligible_end_date=lambda provider_latest, today_utc, trading_days: dt.date(2026, 3, 26),
    )
    runtime = SCIdxPipelineRuntime(
        report_dir=tmp_path,
        telemetry_dir=tmp_path / "telemetry",
        state_store=_FakeStore(),
    )

    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr("index_engine.orchestration.engine_db.fetch_max_canon_trade_date", lambda: dt.date(2026, 3, 25))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_level_date", lambda: dt.date(2026, 3, 25))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_contribution_date", lambda: dt.date(2026, 3, 25))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_stats_date", lambda: dt.date(2026, 3, 25))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_calc_completion_max_date", lambda: dt.date(2026, 3, 25))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: dt.date(2026, 3, 25),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: dt.date(2026, 3, 25),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: dt.date(2026, 3, 25),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: dt.date(2026, 3, 25),
    )
    monkeypatch.setenv("SC_IDX_MARKET_DATA_DAILY_LIMIT", "")
    monkeypatch.setenv("SC_IDX_MARKET_DATA_DAILY_BUFFER", "")
    monkeypatch.setenv("SC_IDX_MARKET_DATA_CREDIT_BUFFER", "")
    monkeypatch.setenv("SC_IDX_TRADING_DAYS_RETRY_ATTEMPTS", "")
    monkeypatch.setenv("SC_IDX_TRADING_DAYS_RETRY_BASE_SEC", "")

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "OK"
    assert result["context"]["daily_limit"] == 800
    assert result["context"]["daily_buffer"] == 25
    assert result["context"]["max_provider_calls"] == 50
    assert result["context"]["provider_usage_remaining"] == 799
    assert result["context"]["provider_minute_limit"] == 8


def test_determine_target_dates_blocks_when_provider_quota_exhausted(monkeypatch, tmp_path):
    calls = {"resolve": 0}
    provider = SimpleNamespace(fetch_api_usage=lambda: {"daily_current_usage": 993, "daily_plan_limit": 800, "minute_current_usage": 1, "minute_plan_limit": 8})
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        PROVIDER_CREDIT_SAFETY_BUFFER_ENV="SC_IDX_PROVIDER_CREDIT_SAFETY_BUFFER",
        DEFAULT_PROVIDER_CREDIT_SAFETY_BUFFER=100,
        MAX_PROVIDER_CALLS_PER_RUN_ENV="SC_IDX_MAX_PROVIDER_CALLS_PER_RUN",
        DEFAULT_MAX_PROVIDER_CALLS_PER_RUN=50,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: SimpleNamespace(update_trading_days_with_retry=lambda **kwargs: (True, None)),
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (800, 775),
        provider_usage_budget=run_daily.provider_usage_budget,
    )

    def _resolve(*_args, **_kwargs):
        calls["resolve"] += 1
        raise AssertionError("target resolution should not run after quota stop")

    fake_run_daily._resolve_end_date = _resolve
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry", state_store=_FakeStore())
    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "BLOCKED"
    assert result["error_token"] == "quota_exhausted"
    assert result["counts"]["provider_usage_current"] == 993
    assert result["counts"]["provider_usage_limit"] == 800
    assert calls["resolve"] == 0


def test_determine_target_dates_blocks_when_remaining_below_safety_buffer(monkeypatch, tmp_path):
    provider = SimpleNamespace(fetch_api_usage=lambda: {"daily_current_usage": 725, "daily_plan_limit": 800, "minute_current_usage": 1, "minute_plan_limit": 8})
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        PROVIDER_CREDIT_SAFETY_BUFFER_ENV="SC_IDX_PROVIDER_CREDIT_SAFETY_BUFFER",
        DEFAULT_PROVIDER_CREDIT_SAFETY_BUFFER=100,
        MAX_PROVIDER_CALLS_PER_RUN_ENV="SC_IDX_MAX_PROVIDER_CALLS_PER_RUN",
        DEFAULT_MAX_PROVIDER_CALLS_PER_RUN=50,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: SimpleNamespace(update_trading_days_with_retry=lambda **kwargs: (True, None)),
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (800, 775),
        provider_usage_budget=run_daily.provider_usage_budget,
        _resolve_end_date=lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("no provider calls")),
    )
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry", state_store=_FakeStore())
    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "BLOCKED"
    assert result["error_token"] == "quota_safety_buffer"
    assert result["counts"]["provider_usage_remaining"] == 75
    assert result["counts"]["provider_credit_safety_buffer"] == 100


def test_determine_target_dates_blocks_when_only_minute_usage_available(monkeypatch, tmp_path):
    provider = SimpleNamespace(fetch_api_usage=lambda: {"minute_current_usage": 1, "minute_plan_limit": 8})
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        PROVIDER_CREDIT_SAFETY_BUFFER_ENV="SC_IDX_PROVIDER_CREDIT_SAFETY_BUFFER",
        DEFAULT_PROVIDER_CREDIT_SAFETY_BUFFER=100,
        MAX_PROVIDER_CALLS_PER_RUN_ENV="SC_IDX_MAX_PROVIDER_CALLS_PER_RUN",
        DEFAULT_MAX_PROVIDER_CALLS_PER_RUN=50,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: SimpleNamespace(update_trading_days_with_retry=lambda **kwargs: (True, None)),
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (800, 775),
        provider_usage_budget=run_daily.provider_usage_budget,
        normalize_provider_usage=run_daily.normalize_provider_usage,
        _resolve_end_date=lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("no provider calls")),
    )
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry", state_store=_FakeStore())
    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "BLOCKED"
    assert result["error_token"] == "provider_usage_unavailable"
    assert result["counts"]["provider_minute_used"] == 1
    assert result["counts"]["provider_minute_limit"] == 8
    assert result["counts"]["provider_credit_safety_buffer"] == 100
    assert result["counts"]["provider_daily_limit"] is None


def test_determine_target_dates_blocks_rate_limit_during_provider_resolution(monkeypatch, tmp_path):
    provider = SimpleNamespace(fetch_api_usage=lambda: {"daily_current_usage": 2, "daily_plan_limit": 800})
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        PROVIDER_CREDIT_SAFETY_BUFFER_ENV="SC_IDX_PROVIDER_CREDIT_SAFETY_BUFFER",
        DEFAULT_PROVIDER_CREDIT_SAFETY_BUFFER=100,
        MAX_PROVIDER_CALLS_PER_RUN_ENV="SC_IDX_MAX_PROVIDER_CALLS_PER_RUN",
        DEFAULT_MAX_PROVIDER_CALLS_PER_RUN=50,
        TRADING_DAYS_RETRY_ENV="SC_IDX_TRADING_DAYS_RETRY_ATTEMPTS",
        TRADING_DAYS_RETRY_BASE_ENV="SC_IDX_TRADING_DAYS_RETRY_BASE_SEC",
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: SimpleNamespace(update_trading_days_with_retry=lambda **kwargs: (True, None)),
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (800, 775),
        provider_usage_budget=run_daily.provider_usage_budget,
        normalize_provider_usage=run_daily.normalize_provider_usage,
        _resolve_end_date=lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("market_data_http_error:429")),
    )
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry", state_store=_FakeStore())
    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "BLOCKED"
    assert result["error_token"] == "provider_rate_limited"
    assert result["retryable"] is False
    assert result["counts"]["provider_daily_remaining"] == 798
    assert result["counts"]["max_provider_calls"] == 0
    assert result["remediation"] == (
        "Wait for the provider minute-rate window to clear or reduce provider call pacing, then rerun once."
    )


def test_determine_target_dates_clean_skips_when_provider_not_ready(monkeypatch, tmp_path):
    trading_days = [dt.date(2026, 5, 26), dt.date(2026, 5, 27), dt.date(2026, 5, 28)]
    provider = SimpleNamespace(
        fetch_api_usage=lambda: {"daily_current_usage": 1, "daily_plan_limit": 800, "minute_current_usage": 1, "minute_plan_limit": 8},
        fetch_single_day_bar=lambda _symbol, day: (
            [{"trade_date": day.isoformat(), "close": "1"}] if day == dt.date(2026, 5, 27) else []
        ),
    )
    trading_days_module = SimpleNamespace(update_trading_days_with_retry=lambda **kwargs: (True, None))
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        TRADING_DAYS_RETRY_ENV="SC_IDX_TRADING_DAYS_RETRY_ATTEMPTS",
        TRADING_DAYS_RETRY_BASE_ENV="SC_IDX_TRADING_DAYS_RETRY_BASE_SEC",
        PROVIDER_READY_LOOKBACK_DAYS_ENV="SC_IDX_PROVIDER_READY_LOOKBACK_DAYS",
        DEFAULT_PROVIDER_READY_LOOKBACK_DAYS=5,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: trading_days_module,
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (800, 775),
        _resolve_end_date=lambda provider, probe_symbol, today_utc: (
            dt.date(2026, 5, 28),
            trading_days,
            dt.date(2026, 5, 28),
        ),
        derive_expected_target_date=lambda provider_latest, today_utc, trading_days, allow_weekday_fallback: (
            dt.date(2026, 5, 28),
            "calendar",
            trading_days,
            [],
        ),
        select_next_missing_trading_day=lambda trading_days, max_canon_trade_date=None: dt.date(2026, 5, 28),
        _probe_with_fallback=run_daily._probe_with_fallback,
        compute_eligible_end_date=lambda provider_latest, today_utc, trading_days: dt.date(2026, 5, 28),
    )
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry", state_store=_FakeStore())

    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr("index_engine.orchestration.engine_db.fetch_max_canon_trade_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_level_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_contribution_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_stats_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_calc_completion_max_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: dt.date(2026, 5, 27),
    )

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "SKIP"
    assert result["terminal_status"] == "clean_skip"
    assert result["error_token"] == "provider_not_ready"
    assert result["context"]["provider_ready"] is False
    assert result["context"]["ready_end_date"] == dt.date(2026, 5, 27)
    assert result["context"]["ingest_required"] is False


def test_determine_target_dates_uses_window_probe_when_exact_readiness_http_400(monkeypatch, tmp_path):
    trading_days = [dt.date(2026, 5, 26), dt.date(2026, 5, 27), dt.date(2026, 5, 28)]

    def _raise_no_bar(_symbol, _day):
        raise RuntimeError("market_data_http_error:400")

    provider = SimpleNamespace(
        fetch_api_usage=lambda: {"daily_current_usage": 1, "daily_plan_limit": 800, "minute_current_usage": 1, "minute_plan_limit": 8},
        has_eod_for_date=_raise_no_bar,
        fetch_single_day_bar=lambda _symbol, day: [{"trade_date": day.isoformat(), "close": "1"}],
    )
    trading_days_module = SimpleNamespace(update_trading_days_with_retry=lambda **kwargs: (True, None))
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        TRADING_DAYS_RETRY_ENV="SC_IDX_TRADING_DAYS_RETRY_ATTEMPTS",
        TRADING_DAYS_RETRY_BASE_ENV="SC_IDX_TRADING_DAYS_RETRY_BASE_SEC",
        PROVIDER_READY_LOOKBACK_DAYS_ENV="SC_IDX_PROVIDER_READY_LOOKBACK_DAYS",
        DEFAULT_PROVIDER_READY_LOOKBACK_DAYS=5,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: trading_days_module,
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (800, 775),
        _resolve_end_date=lambda provider, probe_symbol, today_utc: (
            dt.date(2026, 5, 28),
            trading_days,
            dt.date(2026, 5, 28),
        ),
        derive_expected_target_date=lambda provider_latest, today_utc, trading_days, allow_weekday_fallback: (
            dt.date(2026, 5, 28),
            "calendar",
            trading_days,
            [],
        ),
        select_next_missing_trading_day=lambda trading_days, max_canon_trade_date=None: dt.date(2026, 5, 28),
        _probe_with_fallback=run_daily._probe_with_fallback,
        compute_eligible_end_date=lambda provider_latest, today_utc, trading_days: dt.date(2026, 5, 28),
    )
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry", state_store=_FakeStore())

    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr("index_engine.orchestration.engine_db.fetch_max_canon_trade_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_level_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_contribution_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_stats_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_calc_completion_max_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: dt.date(2026, 5, 27),
    )

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "OK"
    assert result["context"]["provider_ready"] is True
    assert result["context"]["ready_end_date"] == dt.date(2026, 5, 28)
    assert result["context"]["ingest_required"] is True


def test_determine_target_dates_uses_alternate_probe_symbol_when_primary_missing(monkeypatch, tmp_path):
    trading_days = [dt.date(2026, 5, 28), dt.date(2026, 5, 29)]

    def _fetch(symbol, day):
        if symbol == "AAPL" and day == dt.date(2026, 5, 29):
            return [{"trade_date": day.isoformat(), "close": "1"}]
        return []

    provider = SimpleNamespace(
        fetch_api_usage=lambda: {"daily_current_usage": 1, "daily_plan_limit": 800, "minute_current_usage": 1, "minute_plan_limit": 8},
        fetch_single_day_bar=_fetch,
        has_eod_for_date=lambda _symbol, _day: False,
    )
    trading_days_module = SimpleNamespace(update_trading_days_with_retry=lambda **kwargs: (True, None))
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        TRADING_DAYS_RETRY_ENV="SC_IDX_TRADING_DAYS_RETRY_ATTEMPTS",
        TRADING_DAYS_RETRY_BASE_ENV="SC_IDX_TRADING_DAYS_RETRY_BASE_SEC",
        PROVIDER_READY_LOOKBACK_DAYS_ENV="SC_IDX_PROVIDER_READY_LOOKBACK_DAYS",
        DEFAULT_PROVIDER_READY_LOOKBACK_DAYS=5,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: trading_days_module,
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (800, 775),
        _resolve_end_date=lambda provider, probe_symbol, today_utc: (
            dt.date(2026, 5, 29),
            trading_days,
            dt.date(2026, 5, 29),
        ),
        derive_expected_target_date=lambda provider_latest, today_utc, trading_days, allow_weekday_fallback: (
            dt.date(2026, 5, 29),
            "calendar",
            trading_days,
            [],
        ),
        select_next_missing_trading_day=lambda trading_days, max_canon_trade_date=None: dt.date(2026, 5, 28),
        _probe_with_fallback=run_daily._probe_with_fallback,
        compute_eligible_end_date=lambda provider_latest, today_utc, trading_days: dt.date(2026, 5, 29),
    )
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry", state_store=_FakeStore())

    monkeypatch.setenv("SC_IDX_READINESS_PROBE_SYMBOLS", "SPY,AAPL")
    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr("index_engine.orchestration.engine_db.fetch_max_canon_trade_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_level_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_contribution_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_stats_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_calc_completion_max_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: dt.date(2026, 5, 27),
    )

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "OK"
    assert result["context"]["ready_end_date"] == dt.date(2026, 5, 29)
    assert result["context"]["ingest_start_date"] == dt.date(2026, 5, 28)
    assert result["context"]["ingest_required"] is True


def test_determine_target_dates_skips_holiday_synthetic_day(monkeypatch, tmp_path):
    trading_days = [dt.date(2026, 6, 18)]

    def _fetch(_symbol, day):
        if day == dt.date(2026, 6, 22):
            return [{"trade_date": day.isoformat(), "close": "1"}]
        return []

    provider = SimpleNamespace(
        fetch_api_usage=lambda: {"daily_current_usage": 1, "daily_plan_limit": 800, "minute_current_usage": 1, "minute_plan_limit": 8},
        fetch_single_day_bar=_fetch,
    )
    trading_days_module = SimpleNamespace(
        update_trading_days_with_retry=lambda **kwargs: (False, "market_data_http_error:400")
    )
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        TRADING_DAYS_RETRY_ENV="SC_IDX_TRADING_DAYS_RETRY_ATTEMPTS",
        TRADING_DAYS_RETRY_BASE_ENV="SC_IDX_TRADING_DAYS_RETRY_BASE_SEC",
        PROVIDER_READY_LOOKBACK_DAYS_ENV="SC_IDX_PROVIDER_READY_LOOKBACK_DAYS",
        DEFAULT_PROVIDER_READY_LOOKBACK_DAYS=5,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: trading_days_module,
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (800, 775),
        _resolve_end_date=lambda provider, probe_symbol, today_utc: (
            dt.date(2026, 6, 22),
            trading_days,
            dt.date(2026, 6, 18),
        ),
        derive_expected_target_date=run_daily.derive_expected_target_date,
        select_next_missing_trading_day=run_daily.select_next_missing_trading_day,
        _probe_with_fallback=run_daily._probe_with_fallback,
        compute_eligible_end_date=run_daily.compute_eligible_end_date,
    )
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry", state_store=_FakeStore())

    monkeypatch.setenv("SC_IDX_READINESS_PROBE_SYMBOLS", "SPY")
    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr("index_engine.orchestration.engine_db.fetch_max_canon_trade_date", lambda: dt.date(2026, 6, 18))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_level_date", lambda: dt.date(2026, 6, 18))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_contribution_date", lambda: dt.date(2026, 6, 18))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_stats_date", lambda: dt.date(2026, 6, 18))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_calc_completion_max_date", lambda: dt.date(2026, 6, 18))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: dt.date(2026, 6, 18),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: dt.date(2026, 6, 18),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: dt.date(2026, 6, 18),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: dt.date(2026, 6, 18),
    )

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "DEGRADED"
    assert result["context"]["ready_end_date"] == dt.date(2026, 6, 22)
    assert result["context"]["next_missing_canon_date"] == dt.date(2026, 6, 22)
    assert result["context"]["next_missing_calc_date"] == dt.date(2026, 6, 22)
    assert result["context"]["next_missing_portfolio_date"] == dt.date(2026, 6, 22)
    assert result["context"]["ingest_start_date"] == dt.date(2026, 6, 22)
    assert result["context"]["synthetic_trading_days"] == ["2026-06-22"]
    assert any("trading_days_weekday_fallback_skipped_no_bar" in item for item in result["warnings"])
    assert result["context"]["ingest_required"] is True


def test_determine_target_dates_uses_cached_calendar_when_refresh_raises(monkeypatch, tmp_path):
    trading_days = [dt.date(2026, 5, 27), dt.date(2026, 5, 28)]
    provider = SimpleNamespace(
        fetch_api_usage=lambda: {"daily_current_usage": 1, "daily_plan_limit": 800, "minute_current_usage": 1, "minute_plan_limit": 8},
        has_eod_for_date=lambda _symbol, day: day == dt.date(2026, 5, 27),
    )

    def _raise_refresh(**_kwargs):
        raise RuntimeError("market_data_http_error:400")

    trading_days_module = SimpleNamespace(update_trading_days_with_retry=_raise_refresh)
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        TRADING_DAYS_RETRY_ENV="SC_IDX_TRADING_DAYS_RETRY_ATTEMPTS",
        TRADING_DAYS_RETRY_BASE_ENV="SC_IDX_TRADING_DAYS_RETRY_BASE_SEC",
        PROVIDER_READY_LOOKBACK_DAYS_ENV="SC_IDX_PROVIDER_READY_LOOKBACK_DAYS",
        DEFAULT_PROVIDER_READY_LOOKBACK_DAYS=5,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: trading_days_module,
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (800, 775),
        _resolve_end_date=lambda provider, probe_symbol, today_utc: (
            dt.date(2026, 5, 28),
            trading_days,
            dt.date(2026, 5, 28),
        ),
        derive_expected_target_date=lambda provider_latest, today_utc, trading_days, allow_weekday_fallback: (
            dt.date(2026, 5, 28),
            "calendar",
            trading_days,
            [],
        ),
        select_next_missing_trading_day=lambda trading_days, max_canon_trade_date=None: dt.date(2026, 5, 28),
        _probe_with_fallback=run_daily._probe_with_fallback,
        compute_eligible_end_date=lambda provider_latest, today_utc, trading_days: dt.date(2026, 5, 28),
    )
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry", state_store=_FakeStore())

    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr("index_engine.orchestration.engine_db.fetch_max_canon_trade_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_level_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_contribution_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_stats_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_calc_completion_max_date", lambda: dt.date(2026, 5, 27))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: dt.date(2026, 5, 27),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: dt.date(2026, 5, 27),
    )

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "SKIP"
    assert result["terminal_status"] == "clean_skip"
    assert result["context"]["ready_end_date"] == dt.date(2026, 5, 27)
    assert any("trading_days_cached:market_data_http_error:400" == warning for warning in result["warnings"])


def test_determine_target_dates_suppresses_calendar_warning_when_up_to_date(monkeypatch, tmp_path):
    trading_days = [dt.date(2026, 5, 28), dt.date(2026, 5, 29)]
    provider = SimpleNamespace(
        fetch_api_usage=lambda: {"daily_current_usage": 1, "daily_plan_limit": 800, "minute_current_usage": 1, "minute_plan_limit": 8},
    )

    def _raise_refresh(**_kwargs):
        raise RuntimeError("market_data_http_error:400")

    trading_days_module = SimpleNamespace(update_trading_days_with_retry=_raise_refresh)
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        TRADING_DAYS_RETRY_ENV="SC_IDX_TRADING_DAYS_RETRY_ATTEMPTS",
        TRADING_DAYS_RETRY_BASE_ENV="SC_IDX_TRADING_DAYS_RETRY_BASE_SEC",
        PROVIDER_READY_LOOKBACK_DAYS_ENV="SC_IDX_PROVIDER_READY_LOOKBACK_DAYS",
        DEFAULT_PROVIDER_READY_LOOKBACK_DAYS=5,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: trading_days_module,
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (800, 775),
        _resolve_end_date=lambda provider, probe_symbol, today_utc: (
            dt.date(2026, 5, 29),
            trading_days,
            dt.date(2026, 5, 29),
        ),
        derive_expected_target_date=lambda provider_latest, today_utc, trading_days, allow_weekday_fallback: (
            dt.date(2026, 5, 29),
            "calendar",
            trading_days,
            [],
        ),
        select_next_missing_trading_day=lambda trading_days, max_canon_trade_date=None: None,
        _probe_with_fallback=run_daily._probe_with_fallback,
        compute_eligible_end_date=lambda provider_latest, today_utc, trading_days: dt.date(2026, 5, 29),
    )
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry", state_store=_FakeStore())

    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr("index_engine.orchestration.engine_db.fetch_max_canon_trade_date", lambda: dt.date(2026, 5, 29))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_level_date", lambda: dt.date(2026, 5, 29))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_contribution_date", lambda: dt.date(2026, 5, 29))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_stats_date", lambda: dt.date(2026, 5, 29))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_calc_completion_max_date", lambda: dt.date(2026, 5, 29))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: dt.date(2026, 5, 29),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: dt.date(2026, 5, 29),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: dt.date(2026, 5, 28),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: dt.date(2026, 5, 29),
    )

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "OK"
    assert result["warnings"] == []
    assert result["counts"]["calendar_warnings"] == ["trading_days_cached:market_data_http_error:400"]


def test_target_date_failure_report_requires_operator_action(tmp_path):
    class BrokenTargetRuntime(SmokePipelineRuntime):
        def __init__(self):
            super().__init__(smoke_scenario="success", report_dir=tmp_path, state_store=_FakeStore())

        def determine_target_dates(self, state):
            raise RuntimeError("calendar snapshot unreadable")

    final_state = build_pipeline_graph(BrokenTargetRuntime()).invoke(_state())
    report = final_state["report"]
    text = Path((final_state["context"]["report_paths"])["text_path"]).read_text(encoding="utf-8")

    assert final_state["terminal_status"] == "failed"
    assert report["failed_stage"] == "determine_target_dates"
    assert report["freshness"]["health"]["verdict"] == "failed"
    assert report["freshness"]["health"]["reason"] == "target_date_determination_failed"
    assert "No operator action required" not in text
    assert "Operator action required" in text or "Inspect target-date" in text


def test_determine_target_dates_keeps_calc_and_portfolio_work_when_downstream_tables_lag(monkeypatch, tmp_path):
    trading_days = [dt.date(2026, 3, 31), dt.date(2026, 4, 1)]
    provider = SimpleNamespace(
        fetch_api_usage=lambda: {"daily_current_usage": 1, "daily_plan_limit": 800, "minute_current_usage": 1, "minute_plan_limit": 8},
        fetch_single_day_bar=lambda _symbol, day: [{"trade_date": day.isoformat(), "close": "1"}],
    )
    trading_days_module = SimpleNamespace(update_trading_days_with_retry=lambda **kwargs: (True, None))
    fake_run_daily = SimpleNamespace(
        PROBE_SYMBOL_ENV="SC_IDX_PROBE_SYMBOL",
        DAILY_LIMIT_ENV="SC_IDX_MARKET_DATA_DAILY_LIMIT",
        DAILY_BUFFER_ENV="SC_IDX_MARKET_DATA_DAILY_BUFFER",
        BUFFER_ENV="SC_IDX_MARKET_DATA_CREDIT_BUFFER",
        DEFAULT_DAILY_LIMIT=800,
        DEFAULT_BUFFER=25,
        TRADING_DAYS_RETRY_ENV="SC_IDX_TRADING_DAYS_RETRY_ATTEMPTS",
        TRADING_DAYS_RETRY_BASE_ENV="SC_IDX_TRADING_DAYS_RETRY_BASE_SEC",
        PROVIDER_READY_LOOKBACK_DAYS_ENV="SC_IDX_PROVIDER_READY_LOOKBACK_DAYS",
        DEFAULT_PROVIDER_READY_LOOKBACK_DAYS=5,
        _load_provider_module=lambda: provider,
        _load_trading_days_module=lambda: trading_days_module,
        _compute_daily_budget=lambda daily_limit, daily_buffer, calls_used_today: (
            daily_limit - calls_used_today,
            max(0, daily_limit - calls_used_today - daily_buffer),
        ),
        _resolve_end_date=lambda provider, probe_symbol, today_utc: (
            dt.date(2026, 4, 1),
            trading_days,
            dt.date(2026, 4, 1),
        ),
        derive_expected_target_date=lambda provider_latest, today_utc, trading_days, allow_weekday_fallback: (
            dt.date(2026, 4, 1),
            "calendar",
            trading_days,
            [],
        ),
        select_next_missing_trading_day=lambda trading_days, max_canon_trade_date=None: None,
        compute_eligible_end_date=lambda provider_latest, today_utc, trading_days: dt.date(2026, 4, 1),
    )
    runtime = SCIdxPipelineRuntime(
        report_dir=tmp_path,
        telemetry_dir=tmp_path / "telemetry",
        state_store=_FakeStore(),
    )

    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: fake_run_daily)
    monkeypatch.setattr("index_engine.orchestration.fetch_calls_used_today", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr("index_engine.orchestration.engine_db.fetch_max_canon_trade_date", lambda: dt.date(2026, 4, 1))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_level_date", lambda: dt.date(2026, 4, 1))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_contribution_date", lambda: dt.date(2026, 4, 1))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_max_stats_date", lambda: dt.date(2026, 3, 31))
    monkeypatch.setattr("index_engine.orchestration.db_index_calc.fetch_calc_completion_max_date", lambda: dt.date(2026, 3, 31))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: dt.date(2026, 4, 1),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: dt.date(2026, 3, 31),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: dt.date(2026, 4, 1),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: dt.date(2026, 3, 31),
    )

    result = runtime.determine_target_dates(_state(smoke=False))

    assert result["status"] == "OK"
    assert result["context"]["next_missing_calc_date"] == dt.date(2026, 4, 1)
    assert result["context"]["next_missing_portfolio_date"] == dt.date(2026, 4, 1)
    assert result["context"]["max_stats_before"] == dt.date(2026, 3, 31)
    assert result["context"]["max_portfolio_position_before"] == dt.date(2026, 3, 31)


def test_portfolio_analytics_reruns_when_positions_lag(monkeypatch, tmp_path):
    captured = {}
    current = {
        "analytics": dt.date(2026, 4, 1),
        "positions": dt.date(2026, 3, 31),
        "opt_inputs": dt.date(2026, 4, 1),
        "complete": dt.date(2026, 3, 31),
    }
    runtime = SCIdxPipelineRuntime(
        report_dir=tmp_path,
        telemetry_dir=tmp_path / "telemetry",
        state_store=_FakeStore(),
    )

    def _fake_main(argv):
        captured["argv"] = argv
        current["positions"] = dt.date(2026, 4, 1)
        current["complete"] = dt.date(2026, 4, 1)
        return 0

    monkeypatch.setattr(runtime, "_load_portfolio_analytics_module", lambda: SimpleNamespace(main=_fake_main))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: current["analytics"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: current["positions"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: current["opt_inputs"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: current["complete"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_latest_required_portfolio_opt_inputs_date",
        lambda end_date: dt.date(2026, 4, 1),
    )
    monkeypatch.setattr(
        "index_engine.orchestration._query_portfolio_counts",
        lambda start_date, end_date: {"portfolio_analytics_rows": 6, "portfolio_position_rows": 18},
    )

    state = _state(
        smoke=False,
        context={
            "trading_days": ["2026-03-31", "2026-04-01"],
            "levels_max_after": dt.date(2026, 4, 1),
            "max_portfolio_before": dt.date(2026, 4, 1),
            "max_portfolio_position_before": dt.date(2026, 3, 31),
            "max_portfolio_opt_inputs_before": dt.date(2026, 4, 1),
            "max_portfolio_complete_before": dt.date(2026, 3, 31),
        },
    )

    result = runtime.portfolio_analytics(state)

    assert result["status"] == "OK"
    assert captured["argv"][captured["argv"].index("--start") + 1] == "2026-04-01"
    assert result["context"]["portfolio_position_max_after"] == dt.date(2026, 4, 1)


def test_imputation_skips_when_real_prices_are_complete(monkeypatch, tmp_path):
    runtime = SCIdxPipelineRuntime(
        report_dir=tmp_path,
        telemetry_dir=tmp_path / "telemetry",
        state_store=_FakeStore(),
    )

    def _unexpected_impute(**_kwargs):
        raise AssertionError("imputer should not run when real prices are complete")

    monkeypatch.setenv("SC_IDX_IMPUTED_REPLACEMENT_LIMIT", "0")
    monkeypatch.setattr(
        runtime,
        "_load_impute_module",
        lambda: SimpleNamespace(
            select_replacement_tickers=lambda *_args, **_kwargs: [],
            impute_missing_prices=_unexpected_impute,
        ),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.engine_db.fetch_missing_real_for_trade_date",
        lambda trade_date: [],
    )

    state = _state(
        smoke=False,
        context={
            "calc_target_day": dt.date(2026, 5, 29),
            "calc_end_date": dt.date(2026, 5, 29),
            "trading_days": ["2026-05-29"],
            "provider_calls_remaining": 0,
        },
    )

    result = runtime.imputation_or_replacement(state)

    assert result["status"] == "SKIP"
    assert result["detail"] == "no_imputation_required:2026-05-29..2026-05-29"
    assert result["counts"]["missing_real_count"] == 0


def test_portfolio_analytics_accepts_rebalance_scoped_optimizer_inputs(monkeypatch, tmp_path):
    captured = {}
    current = {
        "analytics": dt.date(2026, 4, 1),
        "positions": dt.date(2026, 4, 1),
        "opt_inputs": dt.date(2026, 4, 1),
        "complete": dt.date(2026, 4, 1),
    }
    runtime = SCIdxPipelineRuntime(
        report_dir=tmp_path,
        telemetry_dir=tmp_path / "telemetry",
        state_store=_FakeStore(),
    )

    def _fake_main(argv):
        captured["argv"] = argv
        current["analytics"] = dt.date(2026, 4, 2)
        current["positions"] = dt.date(2026, 4, 2)
        current["complete"] = dt.date(2026, 4, 2)
        return 0

    monkeypatch.setattr(runtime, "_load_portfolio_analytics_module", lambda: SimpleNamespace(main=_fake_main))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: current["analytics"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: current["positions"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: current["opt_inputs"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: current["complete"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_latest_required_portfolio_opt_inputs_date",
        lambda end_date: dt.date(2026, 4, 1),
    )
    monkeypatch.setattr(
        "index_engine.orchestration._query_portfolio_counts",
        lambda start_date, end_date: {"portfolio_analytics_rows": 6, "portfolio_position_rows": 18},
    )

    state = _state(
        smoke=False,
        context={
            "trading_days": ["2026-04-01", "2026-04-02"],
            "levels_max_after": dt.date(2026, 4, 2),
            "max_portfolio_before": dt.date(2026, 4, 1),
            "max_portfolio_position_before": dt.date(2026, 4, 1),
            "max_portfolio_opt_inputs_before": dt.date(2026, 4, 1),
            "max_portfolio_complete_before": dt.date(2026, 4, 1),
        },
    )

    result = runtime.portfolio_analytics(state)

    assert result["status"] == "OK"
    assert captured["argv"][captured["argv"].index("--start") + 1] == "2026-04-02"
    assert result["context"]["portfolio_opt_inputs_max_after"] == dt.date(2026, 4, 1)
    assert result["context"]["portfolio_opt_inputs_required_date"] == dt.date(2026, 4, 1)


def test_portfolio_analytics_fails_when_latest_rebalance_inputs_missing(monkeypatch, tmp_path):
    runtime = SCIdxPipelineRuntime(
        report_dir=tmp_path,
        telemetry_dir=tmp_path / "telemetry",
        state_store=_FakeStore(),
    )

    monkeypatch.setattr(runtime, "_load_portfolio_analytics_module", lambda: SimpleNamespace(main=lambda argv: 0))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: dt.date(2026, 4, 2),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: dt.date(2026, 4, 2),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: dt.date(2026, 4, 1),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_latest_required_portfolio_opt_inputs_date",
        lambda end_date: dt.date(2026, 4, 2),
    )

    state = _state(
        smoke=False,
        context={
            "trading_days": ["2026-04-01", "2026-04-02"],
            "levels_max_after": dt.date(2026, 4, 2),
            "max_portfolio_before": dt.date(2026, 4, 1),
            "max_portfolio_position_before": dt.date(2026, 4, 1),
            "max_portfolio_opt_inputs_before": dt.date(2026, 4, 1),
            "max_portfolio_complete_before": dt.date(2026, 4, 1),
        },
    )

    result = runtime.portfolio_analytics(state)

    assert result["status"] == "FAILED"
    assert result["detail"] == "portfolio_opt_inputs_not_advanced"
    assert "required_opt_inputs_date=2026-04-02" in result["error"]


def test_portfolio_analytics_reloads_completion_before_choosing_start_day(monkeypatch, tmp_path):
    captured = {}
    current = {
        "analytics": dt.date(2026, 4, 6),
        "positions": dt.date(2026, 4, 6),
        "opt_inputs": dt.date(2026, 4, 1),
        "complete": dt.date(2026, 4, 1),
    }
    runtime = SCIdxPipelineRuntime(
        report_dir=tmp_path,
        telemetry_dir=tmp_path / "telemetry",
        state_store=_FakeStore(),
    )

    def _fake_main(argv):
        captured["argv"] = argv
        current["opt_inputs"] = dt.date(2026, 4, 2)
        current["complete"] = dt.date(2026, 4, 6)
        return 0

    monkeypatch.setattr(runtime, "_load_portfolio_analytics_module", lambda: SimpleNamespace(main=_fake_main))
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_analytics_max_date",
        lambda: current["analytics"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_position_max_date",
        lambda: current["positions"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_opt_inputs_max_date",
        lambda: current["opt_inputs"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_portfolio_completion_max_date",
        lambda: current["complete"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.db_portfolio_analytics.fetch_latest_required_portfolio_opt_inputs_date",
        lambda end_date: dt.date(2026, 4, 2),
    )
    monkeypatch.setattr(
        "index_engine.orchestration._query_portfolio_counts",
        lambda start_date, end_date: {"portfolio_analytics_rows": 12, "portfolio_position_rows": 300},
    )

    state = _state(
        smoke=False,
        context={
            "trading_days": ["2026-04-02", "2026-04-06"],
            "levels_max_after": dt.date(2026, 4, 6),
            "max_portfolio_before": dt.date(2026, 4, 2),
            "max_portfolio_position_before": dt.date(2026, 4, 2),
            "max_portfolio_opt_inputs_before": dt.date(2026, 4, 1),
            "max_portfolio_complete_before": dt.date(2026, 4, 2),
        },
    )

    result = runtime.portfolio_analytics(state)

    assert result["status"] == "OK"
    assert captured["argv"][captured["argv"].index("--start") + 1] == "2026-04-02"
    assert result["context"]["portfolio_complete_before"] == dt.date(2026, 4, 1)


def test_calc_index_main_accepts_optional_argv():
    from tools.index_engine import calc_index

    params = inspect.signature(calc_index.main).parameters

    assert list(params) == ["argv"]
    assert params["argv"].default is None


def test_failed_alert_send_failure_does_not_mark_gate(monkeypatch, tmp_path):
    calls = {"marked": 0}

    def _fake_gate(*args, **kwargs):
        return {"should_send": True, "reason": "first_send", "state": {}, "detail_hash": "abc"}

    def _fake_mark(*args, **kwargs):
        calls["marked"] += 1

    def _fake_send(*args, **kwargs):
        return {
            "ok": False,
            "attempted": True,
            "ready": False,
            "delivery_state": "missing_env",
            "missing_env": ["MAIL_TO"],
        }

    monkeypatch.setattr("index_engine.orchestration.evaluate_alert_gate", _fake_gate)
    monkeypatch.setattr("index_engine.orchestration.mark_alert_sent", _fake_mark)
    monkeypatch.setattr("index_engine.orchestration.send_email_result", _fake_send)
    monkeypatch.setattr(
        "index_engine.orchestration.smtp_configuration_status",
        lambda: {"ready": False, "missing_env": ["MAIL_TO"], "delivery_state": "missing_env"},
    )

    runtime = SmokePipelineRuntime(smoke_scenario="failed", report_dir=tmp_path, state_store=_FakeStore())
    state = _state(
        smoke=False,
        terminal_status="failed",
        status_reason="calc_index",
        remediation="rerun calc",
        warnings=[],
        context={
            "ended_at": "2026-01-07T00:05:00+00:00",
            "levels_max_after": "2026-01-07",
            "stats_max_after": "2026-01-07",
            "portfolio_max_after": "2026-01-07",
            "candidate_end_date": "2026-01-07",
            "ready_end_date": "2026-01-07",
            "calc_start_date": "2026-01-07",
            "calc_end_date": "2026-01-07",
        },
        stage_results={
            "calc_index": {
                "stage": "calc_index",
                "status": "FAILED",
                "detail": "calc_failed",
                "counts": {},
                "warnings": [],
                "attempts": 1,
                "duration_sec": 1.2,
            }
        },
    )

    final_state = _decide_alerts(state, runtime)

    assert final_state["alert"]["decision"] == "send_failed"
    assert final_state["alert"]["email_sent"] is False
    assert calls["marked"] == 0
    assert final_state["report"]["alert_decision"]["decision"] == "send_failed"


def test_failed_alert_suppressed_when_already_sent(monkeypatch, tmp_path):
    monkeypatch.setattr(
        "index_engine.orchestration.evaluate_alert_gate",
        lambda *args, **kwargs: {
            "should_send": False,
            "reason": "already_sent_today",
            "state": {"last_sent_utc_date": "2026-01-07"},
            "detail_hash": "abc",
        },
    )
    monkeypatch.setattr(
        "index_engine.orchestration.smtp_configuration_status",
        lambda: {"ready": True, "missing_env": [], "delivery_state": "not_attempted"},
    )

    runtime = SmokePipelineRuntime(smoke_scenario="failed", report_dir=tmp_path, state_store=_FakeStore())
    state = _state(
        smoke=False,
        terminal_status="failed",
        status_reason="calc_index",
        context={"ended_at": "2026-01-07T00:05:00+00:00"},
        stage_results={
            "calc_index": {
                "stage": "calc_index",
                "status": "FAILED",
                "detail": "calc_failed",
                "counts": {},
                "warnings": [],
                "attempts": 1,
                "duration_sec": 1.2,
            }
        },
    )

    final_state = _decide_alerts(state, runtime)

    assert final_state["alert"]["decision"] == "suppressed"
    assert final_state["alert"]["deduplicated"] is True
    assert final_state["report"]["alert_decision"]["gate"]["reason"] == "already_sent_today"


def test_blocked_alert_sends_and_marks_gate(monkeypatch, tmp_path):
    calls = {"marked": 0, "sent": 0}

    monkeypatch.setattr(
        "index_engine.orchestration.evaluate_alert_gate",
        lambda *args, **kwargs: {
            "should_send": True,
            "reason": "first_send",
            "state": {},
            "detail_hash": "abc",
        },
    )

    def _fake_mark(*args, **kwargs):
        calls["marked"] += 1

    def _fake_send(*args, **kwargs):
        calls["sent"] += 1
        return {
            "ok": True,
            "attempted": True,
            "ready": True,
            "delivery_state": "sent",
            "message_id": "<msg-123@sustainacore.org>",
            "mail_to_count": 2,
            "missing_env": [],
        }

    monkeypatch.setattr("index_engine.orchestration.mark_alert_sent", _fake_mark)
    monkeypatch.setattr("index_engine.orchestration.send_email_result", _fake_send)
    monkeypatch.setattr(
        "index_engine.orchestration.smtp_configuration_status",
        lambda: {"ready": True, "missing_env": [], "delivery_state": "not_attempted"},
    )

    runtime = SmokePipelineRuntime(smoke_scenario="blocked", report_dir=tmp_path, state_store=_FakeStore())
    state = _state(
        smoke=False,
        terminal_status="blocked",
        status_reason="acquire_lock",
        context={"ended_at": "2026-01-07T00:05:00+00:00"},
        stage_results={
            "acquire_lock": {
                "stage": "acquire_lock",
                "status": "BLOCKED",
                "detail": "lock_busy",
                "counts": {},
                "warnings": [],
                "attempts": 1,
                "duration_sec": 0.2,
            }
        },
    )

    final_state = _decide_alerts(state, runtime)

    assert calls["sent"] == 1
    assert calls["marked"] == 1
    assert final_state["alert"]["decision"] == "sent"
    assert final_state["alert"]["email_sent"] is True
    assert final_state["report"]["alert_decision"]["delivery"]["message_id"] == "<msg-123@sustainacore.org>"


def test_degraded_alert_requires_opt_in(monkeypatch, tmp_path):
    calls = {"sent": 0}

    monkeypatch.delenv("SC_IDX_EMAIL_ON_DEGRADED", raising=False)
    monkeypatch.setattr(
        "index_engine.orchestration.send_email_result",
        lambda *args, **kwargs: calls.__setitem__("sent", calls["sent"] + 1),
    )

    runtime = SmokePipelineRuntime(smoke_scenario="degraded", report_dir=tmp_path, state_store=_FakeStore())
    state = _state(
        smoke=False,
        terminal_status="success_with_degradation",
        status_reason="imputation_or_replacement",
        context={"ended_at": "2026-01-07T00:05:00+00:00"},
        stage_results={
            "imputation_or_replacement": {
                "stage": "imputation_or_replacement",
                "status": "DEGRADED",
                "detail": "imputation_used",
                "counts": {"total_imputed": 2},
                "warnings": ["imputed_rows"],
                "attempts": 1,
                "duration_sec": 0.4,
            }
        },
    )

    final_state = _decide_alerts(state, runtime)

    assert calls["sent"] == 0
    assert final_state["alert"]["decision"] == "skipped"


def test_stale_clean_skip_sends_alert(monkeypatch, tmp_path):
    calls = {"marked": 0, "sent": 0}

    monkeypatch.setattr(
        "index_engine.orchestration.evaluate_alert_gate",
        lambda *args, **kwargs: {
            "should_send": True,
            "reason": "first_send",
            "state": {},
            "detail_hash": "abc",
        },
    )
    monkeypatch.setattr(
        "index_engine.orchestration._fetch_recent_terminal_history",
        lambda limit=5: ["clean_skip"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.mark_alert_sent",
        lambda *args, **kwargs: calls.__setitem__("marked", calls["marked"] + 1),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.send_email_result",
        lambda *args, **kwargs: {
            "ok": True,
            "attempted": True,
            "ready": True,
            "delivery_state": "sent",
            "message_id": "<msg-stale@sustainacore.org>",
            "mail_to_count": 1,
            "missing_env": [],
        },
    )
    monkeypatch.setattr(
        "index_engine.orchestration.smtp_configuration_status",
        lambda: {"ready": True, "missing_env": [], "delivery_state": "not_attempted"},
    )

    runtime = SmokePipelineRuntime(smoke_scenario="clean_skip", report_dir=tmp_path, state_store=_FakeStore())
    state = _state(
        smoke=False,
        terminal_status="clean_skip",
        status_reason="up_to_date",
        context={
            "ended_at": "2026-01-08T00:05:00+00:00",
            "expected_target_date": "2026-01-08",
            "expected_target_source": "provider_guard_estimate",
            "max_level_before": "2026-01-07",
            "stats_max_after": "2026-01-07",
            "portfolio_max_after": "2026-01-07",
            "portfolio_position_max_after": "2026-01-07",
        },
        stage_results={
            "determine_target_dates": {
                "stage": "determine_target_dates",
                "status": "SKIP",
                "detail": "up_to_date",
                "counts": {},
                "warnings": [],
                "attempts": 1,
                "duration_sec": 0.1,
            }
        },
    )

    final_state = _decide_alerts(state, runtime)

    assert calls["marked"] == 1
    assert final_state["alert"]["alert_name"] == "sc_idx_pipeline_stale"
    assert final_state["alert"]["decision"] == "sent"
    assert final_state["alert"]["email_sent"] is True
    assert final_state["report"]["overall_health"] == "Stale"
    assert final_state["report"]["alert_decision"]["trigger_reason"] == "latest_complete_lagging_expected"


def test_repeated_degraded_sends_alert_without_opt_in(monkeypatch, tmp_path):
    calls = {"marked": 0}

    monkeypatch.delenv("SC_IDX_EMAIL_ON_DEGRADED", raising=False)
    monkeypatch.setattr(
        "index_engine.orchestration.evaluate_alert_gate",
        lambda *args, **kwargs: {
            "should_send": True,
            "reason": "first_send",
            "state": {},
            "detail_hash": "abc",
        },
    )
    monkeypatch.setattr(
        "index_engine.orchestration._fetch_recent_terminal_history",
        lambda limit=5: ["success_with_degradation"],
    )
    monkeypatch.setattr(
        "index_engine.orchestration.mark_alert_sent",
        lambda *args, **kwargs: calls.__setitem__("marked", calls["marked"] + 1),
    )
    monkeypatch.setattr(
        "index_engine.orchestration.send_email_result",
        lambda *args, **kwargs: {
            "ok": True,
            "attempted": True,
            "ready": True,
            "delivery_state": "sent",
            "message_id": "<msg-repeat@sustainacore.org>",
            "mail_to_count": 1,
            "missing_env": [],
        },
    )
    monkeypatch.setattr(
        "index_engine.orchestration.smtp_configuration_status",
        lambda: {"ready": True, "missing_env": [], "delivery_state": "not_attempted"},
    )

    runtime = SmokePipelineRuntime(smoke_scenario="degraded", report_dir=tmp_path, state_store=_FakeStore())
    state = _state(
        smoke=False,
        terminal_status="success_with_degradation",
        status_reason="imputation_or_replacement",
        context={
            "ended_at": "2026-01-07T00:05:00+00:00",
            "expected_target_date": "2026-01-07",
            "expected_target_source": "readiness_probe",
            "levels_max_after": "2026-01-07",
            "stats_max_after": "2026-01-07",
            "portfolio_max_after": "2026-01-07",
            "portfolio_position_max_after": "2026-01-07",
        },
        stage_results={
            "imputation_or_replacement": {
                "stage": "imputation_or_replacement",
                "status": "DEGRADED",
                "detail": "imputation_used",
                "counts": {"total_imputed": 2},
                "warnings": ["imputed_rows"],
                "attempts": 1,
                "duration_sec": 0.4,
            }
        },
    )

    final_state = _decide_alerts(state, runtime)

    assert calls["marked"] == 1
    assert final_state["alert"]["alert_name"] == "sc_idx_pipeline_repeated_degraded"
    assert final_state["alert"]["trigger_reason"] == "repeated_degraded:2"
    assert final_state["alert"]["decision"] == "sent"


def test_clean_skip_alerts_are_not_sent(monkeypatch, tmp_path):
    calls = {"sent": 0}

    monkeypatch.setattr(
        "index_engine.orchestration.send_email_result",
        lambda *args, **kwargs: calls.__setitem__("sent", calls["sent"] + 1),
    )

    runtime = SmokePipelineRuntime(smoke_scenario="clean_skip", report_dir=tmp_path, state_store=_FakeStore())
    state = _state(
        smoke=False,
        terminal_status="clean_skip",
        status_reason="provider_not_ready",
        context={"ended_at": "2026-01-07T00:05:00+00:00"},
        stage_results={
            "readiness_probe": {
                "stage": "readiness_probe",
                "status": "SKIP",
                "detail": "provider_not_ready",
                "counts": {},
                "warnings": [],
                "attempts": 1,
                "duration_sec": 0.1,
            }
        },
    )

    final_state = _decide_alerts(state, runtime)

    assert calls["sent"] == 0
    assert final_state["alert"]["decision"] == "skipped"


def test_refresh_pipeline_report_preseeds_telemetry_path(tmp_path):
    runtime = SmokePipelineRuntime(smoke_scenario="failed", report_dir=tmp_path, state_store=_FakeStore())
    state = _state(
        smoke=False,
        terminal_status="failed",
        status_reason="portfolio_analytics",
        context={
            "ended_at": "2026-01-07T00:05:00+00:00",
            "expected_target_date": "2026-01-07",
            "levels_max_after": "2026-01-07",
            "stats_max_after": "2026-01-07",
            "portfolio_max_after": "2026-01-05",
            "portfolio_position_max_after": "2026-01-07",
        },
        stage_results={
            "portfolio_analytics": {
                "stage": "portfolio_analytics",
                "status": "FAILED",
                "detail": "portfolio_opt_inputs_not_advanced",
                "counts": {},
                "warnings": [],
                "attempts": 1,
                "duration_sec": 1.2,
            }
        },
    )

    refreshed = orchestration._refresh_pipeline_report(state, runtime)

    assert refreshed["report"]["artifact_paths"]["telemetry_path"].endswith("sc_idx_pipeline_run-test.json")


def test_calc_stage_propagates_review_failure(monkeypatch):
    from tools.index_engine import calc_index

    day = dt.date(2026, 11, 23)
    def reject(argv, *, propagate_validation):
        assert "--strict" in argv and propagate_validation
        calc_index.validate_price_return_sanity(
            prev_date=dt.date(2026, 11, 20), trade_date=day, tickers=["NVDA"],
            prices_prev={"NVDA": 125.79}, prices_now={"NVDA": 165.050003}, max_abs_return=0.20,
        )

    monkeypatch.setattr(calc_index, "calculate", reject)
    monkeypatch.setattr(orchestration.engine_db, "fetch_max_canon_trade_date", lambda: day)
    result = SCIdxPipelineRuntime().calc_index({"context": {"calc_target_day": day, "trading_days": [day]}})
    assert result["status"] == "FAILED" and result["error_token"] == "calc_exit_code"
    assert result["retryable"] is False
    assert result["context"]["price_validation"]["ticker"] == "NVDA"
    assert "125.790000" in result["error"]


@pytest.fixture
def local_plan(monkeypatch):
    day = dt.date(2026, 12, 24)
    plan = dict.fromkeys(
        ("max_canon_before", "max_level_before", "max_stats_before", "max_portfolio_before",
         "max_portfolio_position_before", "calendar_max_date", "expected_target_date",
         "candidate_end_date", "ready_end_date"), day)
    plan.update(trading_days=[day - dt.timedelta(days=1), day], replacement_pending=False,
                price_gap=None, calc_gap=None, portfolio_gap=None)
    monkeypatch.setattr(orchestration.local_work, "calendar_window", lambda today: plan["trading_days"])
    monkeypatch.setattr(orchestration.local_work, "assess", lambda *args: plan.copy())
    return plan


@pytest.mark.parametrize("usage", [TimeoutError("timed out"), {"daily_used": 800, "daily_limit": 800}])
def test_current_production_graph_avoids_provider(monkeypatch, tmp_path, local_plan, usage):
    from unittest.mock import Mock

    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, telemetry_dir=tmp_path / "telemetry",
                                  lock_path=tmp_path / "lock", state_store=_FakeStore())
    incident = dt.datetime(2026, 12, 26, 9, 30, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(orchestration, "_utc_now", lambda: incident)
    monkeypatch.setattr(orchestration.local_work, "calendar_window", _real_calendar_window)
    monkeypatch.setattr(orchestration.engine_db, "fetch_latest_trading_day",
                        lambda: local_plan["expected_target_date"])
    monkeypatch.setattr(orchestration.engine_db, "fetch_trading_days",
                        lambda start, end: [d for d in local_plan["trading_days"] if d <= end])
    get_usage = Mock(side_effect=usage) if isinstance(usage, Exception) else Mock(return_value=usage)
    monkeypatch.setattr(run_daily, "_load_provider_module", lambda: SimpleNamespace(fetch_api_usage=get_usage))
    monkeypatch.setattr(runtime, "preflight_oracle", lambda state: {"status": "OK"})
    monkeypatch.setattr(orchestration, "collect_health_snapshot", lambda **kwargs: {})
    monkeypatch.setattr(orchestration, "write_health_artifact", lambda health: None)
    monkeypatch.setattr(orchestration, "_fetch_recent_terminal_history", lambda **kwargs: [])
    finish = Mock()
    monkeypatch.setattr(orchestration, "finish_run", finish)
    final = build_pipeline_graph(runtime).invoke(_state(smoke=False))
    get_usage.assert_not_called()
    assert final["terminal_status"] == "clean_skip"
    assert final["report"]["freshness"]["health"]["stale_signals"] == []
    assert final["report"]["provider_readiness"]["usage_checked"] is False
    assert final["alert"]["decision"] == "skipped"
    assert finish.call_args.kwargs["status"] == "SKIP"
    assert finish.call_args.kwargs["provider_calls_used"] == 0
    assert runtime._lock_handle is None
    assert final["stage_results"]["release_lock"]["status"] == "OK"
    assert (tmp_path / "telemetry" / "sc_idx_pipeline_latest.json").is_file()


@pytest.mark.parametrize("gap", ["calc_gap", "portfolio_gap"])
def test_database_work_does_not_load_provider(monkeypatch, tmp_path, local_plan, gap):
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, state_store=_FakeStore())
    local_plan[gap] = local_plan["expected_target_date"]
    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: pytest.fail("unexpected provider path"))
    result = runtime.determine_target_dates(_state(smoke=False))
    assert result["status"] == "OK"
    assert result["context"]["ingest_required"] is False
    assert result["context"]["provider_calls_remaining"] == 0


@pytest.mark.parametrize(("usage", "issue", "action"), [
    (TimeoutError("read operation timed out"), "provider_timeout", "connectivity"),
    (RuntimeError("market_data_http_error:401?apikey=secret"), "provider_authentication", "credentials"),
    (RuntimeError("MARKET_DATA_API_BASE_URL is not configured"), "provider_configuration", "configuration"),
    (RuntimeError("market_data_http_error:503"), "provider_service_unavailable", "service"),
    (RuntimeError("market_data_url_error:network"), "provider_network_failure", "connectivity"),
    (["invalid"], "provider_invalid_response", "format"),
    ({"daily_used": -1, "daily_limit": 800}, "provider_invalid_response", "format"),
])
def test_required_provider_failure_is_closed_and_sanitized(monkeypatch, tmp_path, local_plan, usage, issue, action):
    from unittest.mock import Mock

    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, state_store=_FakeStore())
    local_plan["price_gap"] = local_plan["expected_target_date"]
    fetch = Mock(side_effect=usage) if isinstance(usage, Exception) else Mock(return_value=usage)
    monkeypatch.setattr(run_daily, "_load_provider_module", lambda: SimpleNamespace(fetch_api_usage=fetch))
    monkeypatch.setattr(orchestration, "fetch_calls_used_today", lambda provider: 0)
    result = runtime.determine_target_dates(_state(smoke=False))
    assert result["status"] == "BLOCKED"
    assert result["context"]["max_provider_calls"] == 0
    assert result["context"]["provider_usage_error"] == issue
    assert action in result["remediation"]
    assert "secret" not in str(result)


def test_optional_maintenance_defers_on_outage(monkeypatch, tmp_path, local_plan):
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, state_store=_FakeStore())
    local_plan["replacement_pending"] = True

    def offline():
        raise TimeoutError("timed out")

    monkeypatch.setattr(run_daily, "_load_provider_module", lambda: SimpleNamespace(fetch_api_usage=offline))
    result = runtime.determine_target_dates(_state(smoke=False))
    assert result["status"] == "DEGRADED"
    assert result["detail"] == "replacement_deferred"
    assert result["context"]["provider_calls_remaining"] == 0


def test_budget_block_preserves_independent_earlier_calc(monkeypatch, tmp_path, local_plan):
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, state_store=_FakeStore())
    first, target = local_plan["trading_days"]
    local_plan.update(calc_gap=first, price_gap=target)
    monkeypatch.setattr(orchestration, "fetch_calls_used_today", lambda provider: 0)
    monkeypatch.setattr(run_daily, "_load_provider_module", lambda: SimpleNamespace(
        fetch_api_usage=lambda: {"daily_limit": 800, "daily_used": 800}))
    result = runtime.determine_target_dates(_state(smoke=False))
    assert result["context"]["trading_days"] == [first]
    assert result["context"]["deferred_provider_block"]["error_token"] == "quota_exhausted"
    assert result["context"]["expected_target_date"] == target
    assert result["context"]["ingest_required"] is False


def test_database_only_partial_output_recovery(monkeypatch, tmp_path, local_plan):
    from unittest.mock import Mock

    day = local_plan["expected_target_date"]
    local_plan.update(calc_gap=day, portfolio_gap=day)
    runtime = SCIdxPipelineRuntime(report_dir=tmp_path, state_store=_FakeStore())
    monkeypatch.setattr(runtime, "_load_run_daily_module", lambda: pytest.fail("provider accessed"))
    for module, names in [
        (orchestration.engine_db, ["fetch_max_canon_trade_date"]),
        (orchestration.db_index_calc, ["fetch_calc_completion_max_date", "fetch_max_level_date",
                                       "fetch_max_contribution_date"]),
        (orchestration, ["_fetch_current_max_stats_date"]),
        (orchestration.db_portfolio_analytics, ["fetch_portfolio_analytics_max_date",
         "fetch_portfolio_position_max_date", "fetch_portfolio_opt_inputs_max_date",
         "fetch_portfolio_completion_max_date", "fetch_latest_required_portfolio_opt_inputs_date"]),
    ]:
        for name in names:
            monkeypatch.setattr(module, name, lambda *args: day)
    monkeypatch.setattr(orchestration.engine_db, "fetch_missing_real_for_trade_date", lambda day: [])
    monkeypatch.setattr(orchestration, "_query_calc_counts", lambda *args: {})
    monkeypatch.setattr(orchestration, "_query_portfolio_counts", lambda *args: {})
    monkeypatch.setattr(runtime, "_load_completeness_module", lambda: SimpleNamespace(run_check=lambda **kwargs: {"status": "PASS"}))
    calculate = Mock(return_value=0)
    monkeypatch.setattr(runtime, "_load_calc_module", lambda: SimpleNamespace(calculate=calculate))

    def refresh(args):
        assert args[args.index("--start") + 1] == day.isoformat()
        local_plan.update(calc_gap=None, portfolio_gap=None)
        return 0

    monkeypatch.setattr(runtime, "_load_portfolio_analytics_module", lambda: SimpleNamespace(main=refresh))
    state = _state(smoke=False)
    for stage in ("determine_target_dates", "readiness_probe", "ingest_prices", "completeness_check",
                  "imputation_or_replacement", "calc_index", "portfolio_analytics"):
        outcome = getattr(runtime, stage)(state)
        assert outcome["status"] in {"OK", "SKIP"}
        state["context"].update(outcome.get("context", {}))
    assert calculate.call_args.kwargs == {"propagate_validation": True, "fill_missing": True}
    assert "--no-preflight-self-heal" in calculate.call_args.args[0]
    assert state["context"]["calc_gap"] is None
    assert state["context"]["portfolio_gap"] is None
    assert runtime.determine_target_dates(state)["terminal_status"] == "clean_skip"
