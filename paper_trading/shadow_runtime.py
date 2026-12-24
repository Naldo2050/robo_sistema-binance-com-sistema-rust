# paper_trading/shadow_runtime.py
"""
Hermetic Shadow Paper Trading Runtime (Gate C3-C-B1).

Coordinates SignalDecisionAdapter, RiskAdapter, and ExecutionSink in-process.
Zero network access, zero AI coupling, zero real order capability, fail-closed boundaries.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, date, timezone, timedelta
import logging
import threading
import time
from typing import Any, Callable, Dict, Literal, Optional

logger = logging.getLogger(__name__)

from paper_trading.config import ShadowPaperConfig, ShadowProviderType
from paper_trading.cost_model import CostModel
from paper_trading.decision_providers import (
    DecisionProvider,
    FixedDecisionProvider,
    RandomDecisionProvider,
)
from paper_trading.adapters.signal_adapter import SignalDecisionAdapter
from paper_trading.adapters.risk_adapter import RiskAdapter
from paper_trading.execution_sink import ExecutionSink
from paper_trading.executor import ExecutorConfig, PaperExecutor
from paper_trading.prediction import PredictionTrackerConfig
from paper_trading.prediction_tracker import PredictionTracker
from risk_management.risk_manager import RiskConfig, RiskManager

SignalResultStatus = Literal[
    "INACTIVE",
    "SKIPPED",
    "RISK_REJECTED",
    "ORDER_SUBMITTED",
    "ORDER_REJECTED",
    "ERROR",
]

TradeResultStatus = Literal[
    "INACTIVE",
    "PROCESSED",
    "ERROR",
]


@dataclass(frozen=True)
class ShadowSignalResult:
    """Explicit structured result of processing an incoming market signal in shadow mode."""

    status: SignalResultStatus
    skip_reason: Optional[str] = None
    rejection_reason: Optional[str] = None
    order_id: Optional[str] = None
    error: Optional[str] = None


@dataclass(frozen=True)
class ShadowTradeResult:
    """Explicit structured result of processing a market tick trade in shadow mode."""

    status: TradeResultStatus
    accepted: bool = False
    fills_count: int = 0
    closed_trades_count: int = 0
    rejections_count: int = 0
    error: Optional[str] = None


def create_decision_provider(
    provider_type: Optional[ShadowProviderType],
    random_seed: Optional[int] = None,
) -> DecisionProvider:
    """
    Hermetic provider factory using an explicit static allowlist.

    Prohibits dynamic imports, eval, or runtime code loading.
    """
    if provider_type == "fixed_long":
        return FixedDecisionProvider("LONG")
    if provider_type == "fixed_short":
        return FixedDecisionProvider("SHORT")
    if provider_type == "seeded_random":
        if random_seed is None or isinstance(random_seed, bool):
            raise ValueError(f"seeded_random provider requires an explicit integer seed, got: {random_seed!r}")
        return RandomDecisionProvider(random_seed)
    raise ValueError(f"Unsupported provider type: {provider_type!r}. Must be one of 'fixed_long', 'fixed_short', 'seeded_random'")


class ShadowPaperRuntime:
    """
    Self-contained, in-process runtime for shadow paper trading.

    Encapsulates:
      Signal Event
           ↓
      SignalDecisionAdapter
           ↓
      RiskAdapter (RiskManager)
           ↓
      ExecutionSink (PaperExecutor)
           ↓
      In-Memory State & Metrics & Optional Auditable PaperLedger
    """

    def __init__(
        self,
        config: ShadowPaperConfig,
        clock_ms: Optional[Callable[[], int]] = None,
        risk_manager: Optional[RiskManager] = None,
        risk_adapter: Optional[RiskAdapter] = None,
        execution_sink: Optional[ExecutionSink] = None,
        signal_adapter: Optional[SignalDecisionAdapter] = None,
        prediction_tracker: Optional[PredictionTracker] = None,
        ledger: Optional[Any] = None,
        git_sha: Optional[str] = None,
        ledger_is_owner: bool = False,
    ) -> None:
        self.config = config
        self.clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self.ledger = ledger
        self._git_sha = git_sha or "HEAD"
        self._ledger_is_owner = ledger_is_owner
        self._lock = threading.RLock()

        # Lifecycle flags (initially closed before explicit verified start)
        self._active: bool = bool(config.enabled)
        self._accept_new_exposure: bool = False
        self._persistence_failed: bool = False
        self._risk_block_reason: Optional[str] = "STARTUP_PENDING"
        self._recovery_level: str = "SESSION_SAFE"

        # In-memory operational counters
        self._counters: Dict[str, int] = {
            "signals_seen": 0,
            "directional_decisions": 0,
            "nondirectional_skips": 0,
            "invalid_signals": 0,
            "risk_approved": 0,
            "risk_rejected": 0,
            "orders_submitted": 0,
            "order_rejected": 0,
            "ticks_seen": 0,
            "fills": 0,
            "closed_trades": 0,
            "runtime_errors": 0,
            "persistence_blocks": 0,
            "persistence_errors": 0,
            "observations_enqueued": 0,
            "decisions_enqueued": 0,
            "risk_evaluations_enqueued": 0,
            "orders_enqueued": 0,
            "fills_enqueued": 0,
            "positions_enqueued": 0,
            "closed_trades_enqueued": 0,
            "predictions_registered": 0,
            "predictions_resolved": 0,
            "predictions_unresolved": 0,
            "prediction_outcomes_enqueued": 0,
            "skipped_warmup": 0,
            "skipped_partial": 0,
            "skipped_gap": 0,
            "skipped_unknown": 0,
        }

        # Build / wire components if enabled
        if config.enabled:
            # 1. Decision Provider
            if config.mode == "FOLLOW_SIGNAL":
                self.provider = None
            else:
                self.provider = create_decision_provider(config.provider, config.random_seed)

            # 2. Signal Decision Adapter
            if signal_adapter is not None:
                self.signal_adapter = signal_adapter
            else:
                self.signal_adapter = SignalDecisionAdapter(
                    cohort_id=config.cohort_id or "CH_SHADOW_DEFAULT",
                    strategy_version=config.strategy_version,
                    mode=config.mode,  # type: ignore[arg-type]
                    provider=self.provider,
                    timeframe=config.timeframe,
                    default_notional_usdt=config.notional_usdt or 1000.0,
                    default_horizon_s=config.horizon_s or 300,
                    clock_ms=self.clock_ms,
                )

            # 3. Risk Adapter
            if risk_adapter is not None:
                self.risk_adapter = risk_adapter
            else:
                rm = risk_manager or RiskManager(RiskConfig())
                self.risk_adapter = RiskAdapter(
                    risk_manager=rm,
                    order_ttl_ms=config.order_ttl_ms or 5000,
                )

            # Resolve effective max open positions from RiskConfig
            effective_max_positions = (
                self.risk_adapter.risk_manager.config.max_open_positions
                if hasattr(self.risk_adapter, "risk_manager")
                and hasattr(self.risk_adapter.risk_manager, "config")
                else None
            )

            # 4. Execution Sink
            if execution_sink is not None:
                self.execution_sink = execution_sink
                # Fail-fast on capacity policy mismatch between RiskConfig and injected ExecutionSink
                injected_cfg = getattr(getattr(self.execution_sink, "executor", None), "config", None)
                injected_max = getattr(injected_cfg, "max_open_positions", None) if injected_cfg else None
                if injected_max is not None and effective_max_positions is not None and injected_max != effective_max_positions:
                    raise ValueError(
                        f"Capacity limit mismatch: RiskConfig has {effective_max_positions} "
                        f"but injected ExecutionSink executor has {injected_max}."
                    )
            else:
                cost_model = CostModel(config.to_cost_config())
                executor = PaperExecutor(
                    cost_model=cost_model,
                    config=ExecutorConfig(
                        order_ttl_ms=config.order_ttl_ms or 5000,
                        max_open_positions=effective_max_positions,
                    ),
                )
                self.execution_sink = ExecutionSink(
                    symbol=config.symbol,
                    executor=executor,
                )

            # 5. Prediction Tracker
            if prediction_tracker is not None:
                self.prediction_tracker = prediction_tracker
            else:
                self.prediction_tracker = PredictionTracker(
                    config=PredictionTrackerConfig(
                        resolution_tolerance_ms=30_000,
                        flat_tolerance_bps=1.0,
                        policy_version="v1",
                    ),
                    clock_ms=self.clock_ms,
                )
        else:
            # Inactive stubs when disabled
            self.provider = None
            self.signal_adapter = None  # type: ignore[assignment]
            self.risk_adapter = None  # type: ignore[assignment]
            self.execution_sink = None  # type: ignore[assignment]
            self.prediction_tracker = None  # type: ignore[assignment]

    @property
    def is_active(self) -> bool:
        """Indicate whether the shadow runtime is actively processing events."""
        with self._lock:
            return self._active and self.config.enabled

    @property
    def risk_daily_loss_enforced(self) -> bool:
        rm = getattr(self.risk_adapter, "risk_manager", None)
        if rm is None:
            return False
        return bool(getattr(rm, "risk_daily_loss_enforced", False))

    @property
    def risk_pnl_complete(self) -> bool:
        rm = getattr(self.risk_adapter, "risk_manager", None)
        if rm is None:
            return True
        return bool(getattr(rm, "risk_pnl_complete", True))

    @property
    def is_risk_daily_loss_active(self) -> bool:
        """
        Indicate whether daily-loss enforcement has verified recovery for this startup.
        Active ONLY when recovery level is CLEAN_RESTART_SAFE.
        """
        with self._lock:
            return self._recovery_level == "CLEAN_RESTART_SAFE"

    @property
    def risk_daily_loss_recovery_level(self) -> str:
        with self._lock:
            return self._recovery_level

    @property
    def new_exposure_blocked(self) -> bool:
        with self._lock:
            return not self._accept_new_exposure

    @property
    def risk_block_reason(self) -> Optional[str]:
        with self._lock:
            return self._risk_block_reason

    @property
    def is_risk_position_limit_active(self) -> bool:
        """
        Indicate whether the position limit is actively enforced by the underlying executor.

        Factually derived from the actual execution_sink in use.
        """
        if not self.config.enabled:
            return False
        if self.execution_sink is None or not hasattr(self.execution_sink, "executor"):
            return False
        executor = getattr(self.execution_sink, "executor", None)
        if executor is None or not hasattr(executor, "config"):
            return False
        limit = getattr(executor.config, "max_open_positions", None)
        return isinstance(limit, int) and limit > 0

    @property
    def accepts_new_exposure(self) -> bool:
        """Indicate whether the shadow runtime accepts new signals and risk evaluations."""
        with self._lock:
            return self._active and self._accept_new_exposure and self.config.enabled

    @staticmethod
    def get_utc_day_range_ms(ref_date: date) -> tuple[int, int]:
        """Compute [start_ms, end_ms) for the given UTC calendar date."""
        dt_start = datetime(ref_date.year, ref_date.month, ref_date.day, 0, 0, 0, tzinfo=timezone.utc)
        next_date = ref_date + timedelta(days=1)
        dt_end = datetime(next_date.year, next_date.month, next_date.day, 0, 0, 0, tzinfo=timezone.utc)
        return int(dt_start.timestamp() * 1000), int(dt_end.timestamp() * 1000)

    def _perform_startup_recovery(self) -> tuple[bool, str, Optional[str]]:
        """
        Audit existing database state for the current UTC day before cohort creation.
        Returns (success: bool, recovery_level: str, block_reason: Optional[str]).
        Fail-closed on any reading error, orphan positions, missing graceful shutdown,
        persistence failure, crash event, or incomplete trade data.
        """
        current_utc = datetime.fromtimestamp(self.clock_ms() / 1000.0, tz=timezone.utc).date()
        start_ms, end_ms = self.get_utc_day_range_ms(current_utc)

        try:
            # a. Check open positions (orphan positions from previous sessions across all cohorts)
            open_pos_count = self.ledger.get_open_positions_count()
            if open_pos_count > 0:
                return False, "UNVERIFIED_AFTER_RESTART", "ORPHAN_POSITIONS_DETECTED"

            # b. Audit all existing cohorts and their lifecycle events across entire history
            cohort_lifecycles = self.ledger.get_all_cohort_lifecycles()

            for cohort_info in cohort_lifecycles:
                cid = cohort_info["cohort_id"]
                evts = cohort_info.get("events", [])

                # Fail-closed if cohort exists but has no lifecycle events
                if not evts:
                    return False, "UNVERIFIED_AFTER_RESTART", "COHORT_WITHOUT_LIFECYCLE_EVENTS"

                # Fail-closed on explicit crash or persistence failure
                if any(e.get("event_type") == "CRASH_DETECTED" for e in evts):
                    return False, "UNVERIFIED_AFTER_RESTART", "CRASH_DETECTED"

                if any(e.get("event_type") == "PERSISTENCE_FAILURE" for e in evts):
                    return False, "UNVERIFIED_AFTER_RESTART", "PERSISTENCE_FAILURE"

                # Check event sequence integrity
                started_events = [e for e in evts if e.get("event_type") == "STARTED"]
                graceful_events = [e for e in evts if e.get("event_type") == "GRACEFUL_SHUTDOWN"]

                # Must have at least one STARTED and start with STARTED
                if not started_events or evts[0].get("event_type") != "STARTED":
                    return False, "UNVERIFIED_AFTER_RESTART", "MALFORMED_COHORT_LIFECYCLE"

                # Multiple STARTED in the same cohort is malformed
                if len(started_events) > 1:
                    return False, "UNVERIFIED_AFTER_RESTART", "MALFORMED_COHORT_LIFECYCLE"

                # If no graceful shutdown, unexpected previous shutdown
                if not graceful_events:
                    return False, "UNVERIFIED_AFTER_RESTART", "UNEXPECTED_PREVIOUS_SHUTDOWN"

                # Multiple GRACEFUL_SHUTDOWN in the same cohort is malformed
                if len(graceful_events) > 1:
                    return False, "UNVERIFIED_AFTER_RESTART", "MALFORMED_COHORT_LIFECYCLE"

                # GRACEFUL_SHUTDOWN must be the terminal event of the cohort
                if evts[-1].get("event_type") != "GRACEFUL_SHUTDOWN":
                    return False, "UNVERIFIED_AFTER_RESTART", "UNEXPECTED_PREVIOUS_SHUTDOWN"

                # Validate graceful shutdown metadata
                meta = graceful_events[0].get("metadata") or {}
                open_c = meta.get("open_positions_count", 0)
                pending_c = meta.get("pending_orders_count", 0)
                if open_c > 0 or pending_c > 0:
                    return False, "UNVERIFIED_AFTER_RESTART", "SHUTDOWN_WITH_OPEN_POSITIONS"

            # c. Retrieve all closed trades in the UTC day
            trades = self.ledger.get_closed_trades_by_timerange(start_ms, end_ms)

            # d. Restore closed trades in RiskManager
            rm = getattr(self.risk_adapter, "risk_manager", None)
            if rm is not None and hasattr(rm, "restore_daily_closed_trades"):
                restore_res = rm.restore_daily_closed_trades(trades, current_utc)
                if restore_res.status != "APPLIED" or not restore_res.pnl_complete:
                    block_reason = restore_res.status if restore_res.status in ("PNL_INCOMPLETE", "INVALID_TRADE") else (restore_res.reason or "PERSISTED_TRADE_INCOMPLETE")
                    return False, "UNVERIFIED_AFTER_RESTART", block_reason

                if rm.is_daily_loss_exceeded:
                    return True, "CLEAN_RESTART_SAFE", "DAILY_LOSS_LIMIT_REACHED"

            return True, "CLEAN_RESTART_SAFE", None

        except Exception as exc:
            logger.error("🚨 Erro durante startup recovery do ledger: %s", exc, exc_info=True)
            return False, "UNVERIFIED_AFTER_RESTART", "PERSISTENCE_RECOVERY_ERROR"

    def start(self) -> bool:
        """
        Explicit lifecycle start for shadow runtime.

        When ledger is configured:
          1. Verify persistence health.
          2. Audit and recover daily risk state from ledger across all cohorts (C3.5.3).
          3. Attempt strict cohort creation (fail-closed on duplicates).
          4. Record STARTED cohort event and ensure durable flush.
          5. Enable runtime operations for new exposures if clean and limits allow.
        """
        with self._lock:
            if not self.config.enabled:
                self._active = False
                self._accept_new_exposure = False
                return False

            if self.ledger is not None:
                # 1. Check health
                health = self.ledger.health_snapshot()
                if not health["healthy"]:
                    self._counters["persistence_blocks"] += 1
                    self._persistence_failed = True
                    self._accept_new_exposure = False
                    self._active = False
                    self._risk_block_reason = "PERSISTENCE_HEALTH_CHECK_FAILED"
                    return False

                # 2. Audit and recover daily risk state
                recovery_ok, recovery_level, recovery_block_reason = self._perform_startup_recovery()
                self._recovery_level = recovery_level
                if not recovery_ok:
                    self._active = False
                    self._accept_new_exposure = False
                    self._risk_block_reason = recovery_block_reason
                    rm = getattr(self.risk_adapter, "risk_manager", None)
                    if rm is not None:
                        rm.risk_pnl_complete = False
                    return False

                # 3. Strict cohort creation
                meta = {
                    "git_sha": self._git_sha,
                    "strategy_version": self.config.strategy_version,
                    "provider": self.config.provider,
                    "random_seed": self.config.random_seed,
                    "symbol": self.config.symbol,
                    "timeframe": self.config.timeframe,
                    "notional_usdt": self.config.notional_usdt,
                    "horizon_s": self.config.horizon_s,
                    "order_ttl_ms": self.config.order_ttl_ms,
                    "fees": self.config.taker_fee_bps,
                    "slippage": self.config.entry_slippage_bps,
                    "entry_slippage_bps": self.config.entry_slippage_bps,
                    "exit_slippage_bps": self.config.exit_slippage_bps,
                    "cost_source": self.config.cost_source,
                    "cost_effective_at": self.config.cost_effective_at,
                    "risk_config": {
                        "max_position_size": (
                            self.risk_adapter.risk_manager.config.max_position_size
                            if hasattr(self.risk_adapter, "risk_manager")
                            else None
                        )
                    },
                    "risk_position_limit_active": self.is_risk_position_limit_active,
                    "risk_daily_loss_active": False,
                    "risk_daily_loss_enforced": self.risk_daily_loss_enforced,
                    "risk_pnl_complete": self.risk_pnl_complete,
                    "risk_daily_loss_recovery_level": self.risk_daily_loss_recovery_level,
                }
                cohort_created = self.ledger.create_cohort(
                    cohort_id=self.config.cohort_id or "CH_SHADOW_DEFAULT",
                    created_at_ms=self.clock_ms(),
                    description="Shadow paper trading session",
                    metadata=meta,
                )
                if not cohort_created:
                    # Duplicate or failed cohort creation: fail closed
                    self._active = False
                    self._accept_new_exposure = False
                    self._risk_block_reason = "COHORT_CREATION_FAILED"
                    return False

                # 4. Record STARTED cohort event and ensure durable flush
                self.ledger.record_cohort_event(
                    cohort_id=self.config.cohort_id or "CH_SHADOW_DEFAULT",
                    event_type="STARTED",
                    timestamp_ms=self.clock_ms(),
                    reason="Runtime started",
                    metadata={"git_sha": self._git_sha},
                )
                flush_res = self.ledger.flush_status(timeout=10.0)
                if flush_res != "SUCCESS":
                    self._persistence_failed = True
                    self._accept_new_exposure = False
                    self._active = False
                    self._risk_block_reason = f"LEDGER_FLUSH_{flush_res}"
                    self._recovery_level = "UNVERIFIED_AFTER_RESTART"
                    return False
            else:
                self._recovery_level = "SESSION_SAFE"

            # 5. Evaluate final readiness for new exposure
            self._active = True
            rm = getattr(self.risk_adapter, "risk_manager", None)
            if rm is not None and rm.is_daily_loss_exceeded:
                self._accept_new_exposure = False
                self._risk_block_reason = "DAILY_LOSS_LIMIT_REACHED"
            elif self._recovery_level == "UNVERIFIED_AFTER_RESTART":
                self._accept_new_exposure = False
            elif self._risk_block_reason and self._risk_block_reason != "STARTUP_PENDING":
                self._accept_new_exposure = False
            else:
                self._accept_new_exposure = True
                self._risk_block_reason = None

            return True

    def on_signal(self, event: Dict[str, Any]) -> ShadowSignalResult:
        """
        Process a runtime market signal event into paper order execution.

        Fail-closed boundary: exceptions are trapped, incrementing runtime_errors
        without escaping into the orchestrator or EventBus.
        """
        with self._lock:
            if not self._active or not self.config.enabled:
                return ShadowSignalResult(status="INACTIVE")
            if not self._accept_new_exposure:
                return ShadowSignalResult(
                    status="INACTIVE",
                    error=f"New exposure blocked: {self._risk_block_reason or 'exposure disabled'}",
                )

            try:
                # 0. Health gate check
                if self.ledger is not None:
                    health = self.ledger.health_snapshot()
                    if not health["healthy"]:
                        self._counters["persistence_blocks"] += 1
                        self._persistence_failed = True
                        self._accept_new_exposure = False
                        return ShadowSignalResult(status="ERROR", error="Persistence health gate failure")

                self._counters["signals_seen"] += 1

                # Gate de continuidade/qualidade: redundante com a publicação,
                # mas necessário para assinantes legados. Fail-closed quando o
                # objeto ``continuity`` está ausente. Se ``event`` não é um
                # mapping, deixa o adapter contabilizar ``invalid_signals``.
                _continuity = None
                if isinstance(event, dict):
                    from common.continuity_quality import ContinuityQuality

                    _continuity = ContinuityQuality.from_dict(event.get("continuity"))
                    _ob_fresh = (
                        event.get("orderbook_freshness")
                        if isinstance(event.get("orderbook_freshness"), dict)
                        else None
                    )
                    _ob_stale = _ob_fresh is not None and not bool(
                        _ob_fresh.get("fresh_for_decision", False)
                    )
                    _explicit_ineligible = (
                        event.get("decision_eligible") is False
                        or event.get("publish_disposition") == "AUDIT_ONLY"
                        or _ob_stale
                    )
                    if not _continuity.decision_eligible or _explicit_ineligible:
                        reasons = set(_continuity.quality_reasons)
                        if not _continuity.decision_eligible:
                            if reasons & {"WARMUP_INICIAL", "WARMUP_RECONNECT"}:
                                obs_status = "SKIPPED_WARMUP"
                                self._counters["skipped_warmup"] += 1
                            elif "STREAM_GAP" in reasons:
                                obs_status = "SKIPPED_CONTAMINATED"
                                self._counters["skipped_gap"] += 1
                            elif _continuity.quality_known:
                                obs_status = "SKIPPED_CONTAMINATED"
                                self._counters["skipped_partial"] += 1
                            else:
                                obs_status = "SKIPPED_QUALITY_UNKNOWN"
                                self._counters["skipped_unknown"] += 1
                            skip_reason = ",".join(_continuity.quality_reasons) or "QUALITY_UNKNOWN"
                        else:
                            obs_status = "SKIPPED_CONTAMINATED"
                            self._counters["skipped_partial"] += 1
                            if _ob_stale:
                                skip_reason = f"ORDERBOOK_STALE:{_ob_fresh.get('stale_reason') or 'ORDERBOOK_NOT_FRESH'}"
                            else:
                                skip_reason = str(event.get("gate_reason") or "DECISION_INELIGIBLE")
                        self._counters["nondirectional_skips"] += 1
                        if self.ledger is not None:
                            try:
                                from common.signal_direction import infer_signal_side

                                _inferred_side = infer_signal_side(
                                    event_type=str(event.get("tipo_evento") or event.get("event_type") or ""),
                                    battle_result=str(event.get("resultado_da_batalha") or ""),
                                    explicit_side=event.get("side") or event.get("direction"),
                                )
                                if _inferred_side not in {"LONG", "SHORT", "NEUTRAL", "UNKNOWN"}:
                                    _inferred_side = "UNKNOWN"
                                ok_skip = self.ledger.record_signal_observation(
                                    cohort_id=self.config.cohort_id or "CH_SHADOW_DEFAULT",
                                    symbol=self.config.symbol,
                                    source_window_id=str(
                                        _continuity.window_uid
                                        or event.get("window_uid")
                                        or event.get("features_window_id")
                                        or event.get("epoch_ms", 0)
                                    ),
                                    source_event_key=str(
                                        event.get("event_type", event.get("tipo_evento", "default"))
                                    ),
                                    signal_timestamp=int(
                                        event.get(
                                            "epoch_ms",
                                            event.get("timestamp", self.clock_ms()),
                                        )
                                    ),
                                    source_side=_inferred_side,
                                    status=obs_status,
                                    reason=skip_reason,
                                    context={
                                        "quality_status": _continuity.status,
                                        "quality_reasons": list(_continuity.quality_reasons),
                                        "decision_eligible": False,
                                        "window_uid": _continuity.window_uid,
                                        "connection_epoch": _continuity.connection_epoch,
                                        "segment_id": _continuity.segment_id,
                                    },
                                    created_at_ms=self.clock_ms(),
                                )
                                if ok_skip:
                                    self._counters["observations_enqueued"] += 1
                            except Exception:
                                pass
                        return ShadowSignalResult(
                            status="SKIPPED",
                            skip_reason=f"{obs_status}: {skip_reason}",
                        )

                # 1. Adapt signal to canonical decision
                adapter_res = self.signal_adapter.process_signal(event)

                # Determine observation status & skip reason
                if adapter_res.status == "SKIPPED_INVALID_EVENT":
                    self._counters["invalid_signals"] += 1
                    obs_status = "INVALID_SIGNAL"
                    skip_reason = adapter_res.reason or "Invalid signal payload"
                elif adapter_res.status == "SKIPPED_NON_DIRECTIONAL":
                    self._counters["nondirectional_skips"] += 1
                    obs_status = "SKIPPED_NON_DIRECTIONAL"
                    skip_reason = adapter_res.reason or "Non-directional signal"
                elif adapter_res.decision is not None:
                    obs_status = "DECISION_CREATED"
                    skip_reason = None
                else:
                    self._counters["invalid_signals"] += 1
                    obs_status = "INVALID_SIGNAL"
                    skip_reason = adapter_res.reason or "No decision generated"

                # Persist signal observation
                if self.ledger is not None:
                    obs_ctx: Dict[str, Any] = {"event_type": str(event.get("event_type", "unknown"))}
                    if _continuity is not None:
                        obs_ctx.update(
                            {
                                "quality_status": _continuity.status,
                                "quality_reasons": list(_continuity.quality_reasons),
                                "decision_eligible": bool(_continuity.decision_eligible),
                                "window_uid": _continuity.window_uid,
                                "connection_epoch": _continuity.connection_epoch,
                                "segment_id": _continuity.segment_id,
                            }
                        )
                    ok_obs = self.ledger.record_signal_observation(
                        cohort_id=self.config.cohort_id or "CH_SHADOW_DEFAULT",
                        symbol=self.config.symbol,
                        source_window_id=adapter_res.source_window_id or str(event.get("epoch_ms", 0)),
                        source_event_key=adapter_res.source_event_key or str(event.get("event_type", "default")),
                        signal_timestamp=int(event.get("epoch_ms", event.get("timestamp", self.clock_ms()))),
                        source_side=adapter_res.source_side or "UNKNOWN",
                        status=obs_status,
                        reason=skip_reason,
                        context=obs_ctx,
                        created_at_ms=self.clock_ms(),
                    )
                    if ok_obs:
                        self._counters["observations_enqueued"] += 1
                    else:
                        self._counters["persistence_errors"] += 1
                        self._counters["persistence_blocks"] += 1
                        self._persistence_failed = True
                        self._accept_new_exposure = False
                        return ShadowSignalResult(status="ERROR", error="Failed to enqueue signal observation")

                if obs_status != "DECISION_CREATED":
                    return ShadowSignalResult(status="SKIPPED", skip_reason=skip_reason)

                decision = adapter_res.decision
                if decision is None:
                    return ShadowSignalResult(status="SKIPPED", skip_reason="No decision generated")

                self._counters["directional_decisions"] += 1

                # Persist decision BEFORE risk evaluation
                if self.ledger is not None:
                    ok_dec = self.ledger.record_decision(decision)
                    if ok_dec:
                        self._counters["decisions_enqueued"] += 1
                    else:
                        self._counters["persistence_errors"] += 1
                        self._counters["persistence_blocks"] += 1
                        self._persistence_failed = True
                        self._accept_new_exposure = False
                        return ShadowSignalResult(status="ERROR", error="Failed to enqueue decision")

                # Register decision with PredictionTracker BEFORE risk evaluation
                if self.prediction_tracker is not None:
                    pred_id = self.prediction_tracker.register(decision)
                    if pred_id:
                        self._counters["predictions_registered"] += 1

                # 2. Risk check
                risk_res = self.risk_adapter.evaluate(decision)
                risk_status = "APPROVED" if risk_res.status == "APPROVED" else ("REJECTED" if risk_res.status == "REJECTED_BY_RISK" else "ERROR")

                # Persist risk evaluation BEFORE order submission
                if self.ledger is not None:
                    ok_risk = self.ledger.record_risk_evaluation(
                        cohort_id=self.config.cohort_id or "CH_SHADOW_DEFAULT",
                        decision_id=decision.decision_id,
                        status=risk_status,
                        risk_confidence=float(risk_res.risk_confidence if risk_res.risk_confidence is not None else 0.0),
                        risk_reason=risk_res.risk_reason,
                        max_size=risk_res.max_size,
                        source_confidence=risk_res.source_confidence,
                        context=risk_res.context,
                        evaluated_at_ms=self.clock_ms(),
                    )
                    if ok_risk:
                        self._counters["risk_evaluations_enqueued"] += 1
                    else:
                        self._counters["persistence_errors"] += 1
                        self._counters["persistence_blocks"] += 1
                        self._persistence_failed = True
                        self._accept_new_exposure = False
                        return ShadowSignalResult(status="ERROR", error="Failed to enqueue risk evaluation")

                if risk_res.status != "APPROVED" or risk_res.paper_order is None:
                    self._counters["risk_rejected"] += 1
                    return ShadowSignalResult(
                        status="RISK_REJECTED",
                        rejection_reason=risk_res.risk_reason or "Rejected by risk manager",
                    )

                self._counters["risk_approved"] += 1

                paper_order = risk_res.paper_order
                if _continuity is not None:
                    from dataclasses import replace as _dc_replace

                    _ord_ctx = dict(paper_order.context) if isinstance(paper_order.context, dict) else {}
                    if _continuity.window_uid:
                        _ord_ctx.setdefault("window_uid", _continuity.window_uid)
                    paper_order = _dc_replace(
                        paper_order,
                        window_uid=_continuity.window_uid,
                        connection_epoch=_continuity.connection_epoch,
                        segment_id=_continuity.segment_id,
                        quality=_continuity.to_dict(),
                        decision_eligible=bool(_continuity.decision_eligible),
                        context=_ord_ctx,
                    )

                # Persist order BEFORE submitting to sink
                if self.ledger is not None:
                    ok_ord = self.ledger.record_order(paper_order)
                    if ok_ord:
                        self._counters["orders_enqueued"] += 1
                    else:
                        self._counters["persistence_errors"] += 1
                        self._counters["persistence_blocks"] += 1
                        self._persistence_failed = True
                        self._accept_new_exposure = False
                        return ShadowSignalResult(status="ERROR", error="Failed to enqueue order")

                # 3. Order submission to causal sink
                sink_res = self.execution_sink.submit_order(paper_order)
                if sink_res.status == "ACCEPTED":
                    self._counters["orders_submitted"] += 1
                    return ShadowSignalResult(
                        status="ORDER_SUBMITTED",
                        order_id=paper_order.order_id,
                    )
                else:
                    self._counters["order_rejected"] += 1
                    rejection_reason = (
                        sink_res.rejection.reason
                        if sink_res.rejection is not None
                        else sink_res.error_message or str(sink_res.status)
                    )
                    if self.ledger is not None and sink_res.rejection is not None:
                        self.ledger.record_rejection(sink_res.rejection)

                    return ShadowSignalResult(
                        status="ORDER_REJECTED",
                        rejection_reason=rejection_reason,
                    )

            except Exception as exc:
                self._counters["runtime_errors"] += 1
                return ShadowSignalResult(status="ERROR", error=str(exc))

    def on_market_trade(self, norm: Dict[str, Any]) -> ShadowTradeResult:
        """
        Process a normalized market trade tick through the causal ExecutionSink.

        Continues delegating to sink as long as runtime is active, even if
        ledger is unhealthy or new exposures are blocked, to avoid freezing
        existing positions.
        """
        with self._lock:
            if not self._active or not self.config.enabled:
                return ShadowTradeResult(status="INACTIVE")

            try:
                self._counters["ticks_seen"] += 1

                sink_res = self.execution_sink.on_market_trade(norm)
                accepted = (sink_res.status == "ACCEPTED")
                fills_count = 0
                closed_count = 0
                rejections_count = 0

                if sink_res.events:
                    fills_count = len(sink_res.events.fills)
                    closed_count = len(sink_res.events.closed_trades)
                    rejections_count = len(sink_res.events.rejections)

                    # Update RiskManager synchronously under runtime lock
                    if self.risk_adapter is not None and hasattr(self.risk_adapter, "on_closed_trade"):
                        for trade in sink_res.events.closed_trades:
                            try:
                                risk_res = self.risk_adapter.on_closed_trade(trade)
                            except Exception as exc:
                                logger.error(
                                    "🚨 Erro inesperado no accounting de ClosedTrade %s: %s",
                                    getattr(trade, "trade_id", "<unknown>"),
                                    exc,
                                    exc_info=True,
                                )
                                self._accept_new_exposure = False
                                self._risk_block_reason = "ACCOUNTING_ERROR"
                                rm = getattr(self.risk_adapter, "risk_manager", None)
                                if rm is not None and hasattr(rm, "risk_pnl_complete"):
                                    rm.risk_pnl_complete = False
                                continue

                            if risk_res is not None:
                                if risk_res.status == "INVALID_TRADE":
                                    self._accept_new_exposure = False
                                    self._risk_block_reason = "INVALID_CLOSED_TRADE"
                                elif risk_res.status == "PNL_INCOMPLETE":
                                    self._accept_new_exposure = False
                                    self._risk_block_reason = "PNL_INCOMPLETE"
                                elif risk_res.status == "FUTURE_TRADE_DATE":
                                    self._accept_new_exposure = False
                                    self._risk_block_reason = "FUTURE_TRADE_DATE"
                                elif risk_res.limit_exceeded:
                                    self._accept_new_exposure = False
                                    self._risk_block_reason = "DAILY_LOSS_LIMIT_REACHED"

                    # Persist discrete events to ledger if configured
                    if self.ledger is not None:
                        for rej in sink_res.events.rejections:
                            self.ledger.record_rejection(rej)

                        for fill in sink_res.events.fills:
                            ok_f = self.ledger.record_fill(fill)
                            if ok_f:
                                self._counters["fills_enqueued"] += 1
                            else:
                                self._counters["persistence_errors"] += 1
                                self._persistence_failed = True
                                self._accept_new_exposure = False

                        for pos in sink_res.events.opened_positions:
                            ok_p = self.ledger.record_position(pos)
                            if ok_p:
                                self._counters["positions_enqueued"] += 1
                            else:
                                self._counters["persistence_errors"] += 1
                                self._persistence_failed = True
                                self._accept_new_exposure = False

                        for trade in sink_res.events.closed_trades:
                            ok_c = self.ledger.record_closed_trade(trade)
                            if ok_c:
                                self._counters["closed_trades_enqueued"] += 1
                            else:
                                self._counters["persistence_errors"] += 1
                                self._persistence_failed = True
                                self._accept_new_exposure = False

                self._counters["fills"] += fills_count
                self._counters["closed_trades"] += closed_count

                # Feed PredictionTracker on the same causal timeline
                if self.prediction_tracker is not None:
                    resolved_preds = self.prediction_tracker.on_tick(norm)
                    for pred_out in resolved_preds:
                        self._counters["predictions_resolved"] += 1
                        if self.ledger is not None:
                            ok_pred = self.ledger.record_prediction_outcome(pred_out)
                            if ok_pred:
                                self._counters["prediction_outcomes_enqueued"] += 1
                            else:
                                self._counters["persistence_errors"] += 1
                                self._counters["persistence_blocks"] += 1
                                self._persistence_failed = True
                                self._accept_new_exposure = False

                return ShadowTradeResult(
                    status="PROCESSED",
                    accepted=accepted,
                    fills_count=fills_count,
                    closed_trades_count=closed_count,
                    rejections_count=rejections_count,
                )

            except Exception as exc:
                self._counters["runtime_errors"] += 1
                return ShadowTradeResult(status="ERROR", error=str(exc))

    def shutdown(self) -> None:
        """
        Gracefully disable the runtime.

        Disallows new signals, new orders, and tick evaluations immediately.
        Records GRACEFUL_SHUTDOWN cohort event with open position counts.
        Flushes ledger and closes it only if runtime owns it.
        Does NOT synthesize artificial position liquidations.
        """
        with self._lock:
            self._active = False
            self._accept_new_exposure = False

            if self.prediction_tracker is not None:
                unresolved_preds = self.prediction_tracker.flush_unresolved(
                    reason="PROCESS_SHUTDOWN",
                    observed_at_ms=self.clock_ms(),
                )
                for pred_out in unresolved_preds:
                    self._counters["predictions_unresolved"] += 1
                    if self.ledger is not None:
                        ok_pred = self.ledger.record_prediction_outcome(pred_out)
                        if ok_pred:
                            self._counters["prediction_outcomes_enqueued"] += 1
                        else:
                            self._counters["persistence_errors"] += 1
                            self._counters["persistence_blocks"] += 1
                            self._persistence_failed = True
                            self._accept_new_exposure = False

            if self.ledger is not None:
                open_pos_count = 0
                pending_orders_count = 0
                if self.execution_sink is not None and hasattr(self.execution_sink, "get_capacity_snapshot"):
                    snap = self.execution_sink.get_capacity_snapshot()
                    open_pos_count = snap["open_positions"]
                    pending_orders_count = snap["pending_orders"]
                elif self.execution_sink is not None and hasattr(self.execution_sink, "executor"):
                    open_pos_count = len(self.execution_sink.executor.position_manager.open_positions)
                    pending_orders_count = len(self.execution_sink.executor.pending_orders)

                meta = {
                    "open_positions_count": open_pos_count,
                    "pending_orders_count": pending_orders_count,
                }
                self.ledger.record_cohort_event(
                    cohort_id=self.config.cohort_id or "CH_SHADOW_DEFAULT",
                    event_type="GRACEFUL_SHUTDOWN",
                    timestamp_ms=self.clock_ms(),
                    reason="Runtime shutdown",
                    metadata=meta,
                )
                self.ledger.flush_status()
                if self._ledger_is_owner:
                    self.ledger.close()

    def get_counters(self) -> Dict[str, int]:
        """Return a read-only snapshot copy of in-memory telemetry counters."""
        with self._lock:
            return dict(self._counters)

    def get_status(self) -> Dict[str, Any]:
        """
        Return runtime status metadata, explicitly documenting operational limitations.
        """
        with self._lock:
            rm = getattr(self.risk_adapter, "risk_manager", None)
            return {
                "active": self._active,
                "enabled": self.config.enabled,
                "accept_new_exposure": self._accept_new_exposure,
                "persistence_failed": self._persistence_failed,
                "cohort_id": self.config.cohort_id,
                "provider": self.config.provider,
                "symbol": self.config.symbol,
                "timeframe": self.config.timeframe,
                "risk_position_limit_active": self.is_risk_position_limit_active,
                "risk_daily_loss_active": self.is_risk_daily_loss_active,
                "risk_daily_loss_enforced": self.risk_daily_loss_enforced,
                "risk_pnl_complete": self.risk_pnl_complete,
                "risk_daily_loss_recovery_level": self.risk_daily_loss_recovery_level,
                "daily_pnl": getattr(rm, "daily_pnl", 0.0) if rm else 0.0,
                "daily_loss_limit_usdt": getattr(rm, "daily_loss_limit_usdt", 0.0) if rm else 0.0,
                "new_exposure_blocked": not self._accept_new_exposure,
                "risk_block_reason": self._risk_block_reason,
                "counters": self.get_counters(),
            }
