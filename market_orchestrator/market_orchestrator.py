# market_orchestrator/market_orchestrator.py
# Otimização de eventos (auto-adicionado)
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).parent.parent))

# -*- coding: utf-8 -*-
"""
Orquestrador de mercado (WebSocket + janelas + DataPipeline + IA) v2.3.2

Versão refatorada em módulos, preservando o comportamento do arquivo
original market_orchestrator.py. Toda a lógica continua igual, apenas
algumas partes foram extraídas para submódulos.
"""

import json
import time
import logging
import threading

import pandas as pd
from datetime import datetime, timezone

from collections import deque
import inspect  # noqa: E402  # sys.path.insert no topo
import signal
import atexit
import asyncio
from typing import TYPE_CHECKING, Any, Dict, Mapping, Optional, List, Sequence, Union  # noqa: E402  # sys.path.insert no topo
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError

import config
from trading.trade_buffer import (  # noqa: E402  # sys.path.insert no topo
    AsyncTradeBuffer,
    AsyncTradeBuffer as _RealAsyncTradeBuffer,
    BufferStatus,
)
from .trade_dedup import (  # noqa: E402  # sys.path.insert no topo
    DEFAULT_MAX_IDS_PER_STREAM,
    TradeDeduplicator,
)

# ====== Contador Prometheus: trades com timestamp corrigido (clamp T<last_T) ======
# Exposto no endpoint /metrics (porta 8000) via REGISTRY padrão do prometheus_client
# (monitoring/pipeline_health.py usa generate_latest(REGISTRY)).
try:
    from prometheus_client import Counter as _PromCounter
    TRADES_CORRECTED_TOTAL = _PromCounter(
        "orchestrator_trades_timestamp_corrected_total",
        "Total de trades com timestamp corrigido (clamp T<last_T) no on_message",
    )
    PROMETHEUS_OK = True
except Exception:
    TRADES_CORRECTED_TOTAL = None
    PROMETHEUS_OK = False

# ====== Clock Sync (opcional) ======
# REMOVIDO: ClockSync duplicado - TimeManager já faz sincronização robusta com Binance
# Isso evita conflitos entre dois sistemas de sincronização de tempo

# ====== Utilitários de formatação ======
from common.format_utils import (
    format_price,
    format_quantity,
    format_percent,
    format_large_number,
    format_delta,
    format_time_seconds,
    format_scientific,
)

from common.identity_contract import (
    IDENTITY_VERSION_ZONE,
    IdentityContractError,
    is_deterministic_event_id,
    resolve_zone_window_key,
    zone_v2_event_id,
)

# ====== Módulos internos originais ======
from data_processing.data_handler import (
    NY_TZ,
)
from events.event_memory import (
    obter_memoria_eventos,
    adicionar_memoria_evento,
    calcular_probabilidade_historica,
    avaliar_outcomes_pendentes,
)

# Similarity search para eventos passados (memória longa)
try:
    from events.event_similarity import EventSimilaritySearch
    _similarity_search = EventSimilaritySearch()
    _SIMILARITY_OK = True
except ImportError:
    _similarity_search = None
    _SIMILARITY_OK = False

# Outcome tracker para confiança estatística
try:
    #     # from trading.outcome_tracker import OutcomeTracker  # Not used
    _OUTCOME_OK = True
except ImportError:
    _OUTCOME_OK = False
from orderbook_analyzer import OrderBookAnalyzer
from events.event_saver import EventSaver
from fetchers.context_collector import ContextCollector
from fetchers.onchain_updater import OnchainUpdater
from market_analysis.cross_asset_updater import CrossAssetUpdater

# ====== CFTC COT Updater (P6 — opcional, flag-gated, fora do hot path) ======
try:
    from fetchers.cftc_cot_updater import CftcCotUpdater
except Exception:
    CftcCotUpdater = None
from flow_analyzer import FlowAnalyzer
from market_analysis.levels_registry import LevelRegistry
from data_processing.data_validator import validator

from monitoring.time_manager import TimeManager
from monitoring.health_monitor import HealthMonitor
from events.event_bus import EventBus
from data_pipeline import DataPipeline
from data_processing.feature_store import FeatureStore

# ====== Structured Logging & Tracing ======
from orderbook_core.structured_logging import StructuredLogger
from orderbook_core.tracing_utils import TracerWrapper

# ====== Alert engine (opcional) ======
try:
    from trading.alert_engine import generate_alerts
except Exception:
    generate_alerts = None

try:
    import support_resistance as _sr
    detect_support_resistance = getattr(_sr, "detect_support_resistance", None)
    defense_zones = getattr(_sr, "defense_zones", None)
except Exception:
    detect_support_resistance = None
    defense_zones = None

recognize_patterns = None  # Removed empty try block

# ====== Enriquecedor institucional (Onda 1 + 2) ======
try:
    from institutional.enricher import enrich_signal as _institutional_enrich
    _INSTITUTIONAL_ENRICHER_OK = True
except Exception as _ie_err:
    _institutional_enrich = None
    _INSTITUTIONAL_ENRICHER_OK = False
    logging.warning(f"institutional_enricher indisponível: {_ie_err}")

# ====== Submódulos refatorados ======
from .utils.logging_utils import configure_dedup_logs
from .connection.robust_connection import RobustConnectionManager, RateLimiter
from .flow.trade_flow_analyzer import TradeFlowAnalyzer
from .windows import WindowProcessor, process_window_snapshot  # noqa: E402  # sys.path.insert no topo
from .signals.signal_processor import process_signals
from .continuity import (  # noqa: E402  # sys.path.insert no topo
    ContinuityTracker,
    WindowEnvelope,
    FLUSH_RECONNECT,
    FLUSH_SHUTDOWN,
)
from common.continuity_quality import (  # noqa: E402  # sys.path.insert no topo
    REASON_CVD_RESET,
    REASON_FLOW_INTEGRITY_PARTIAL,
    STATUS_FULL,
    STATUS_PARTIAL,
    STATUS_UNKNOWN,
    ContinuityQuality,
    flow_integrity_all_full,
)

if TYPE_CHECKING:
    from common.ai_protocols import (
        AIAnalyzerProtocol,
        FeatureCalculatorProtocol,
        PredictorProtocol,
    )
    from .ai.ai_runner import AIRunner

# ====== Institutional Analytics Engine ======
try:
    from .analysis.institutional_analytics import InstitutionalAnalyticsEngine
except Exception:
    InstitutionalAnalyticsEngine = None

# Ativa filtro anti-eco global
configure_dedup_logs()

from common.signal_direction import (
    infer_signal_side,
    get_directional_confidence,
    BULLISH_RESULTS,
)


def parse_trade_message(msg: Any) -> Optional[Dict[str, Any]]:
    """
    Parser normalizador de mensagens trade / aggTrade da Binance WebSocket.
    Suporta aggTrade (Futures) e trade (Spot legado).
    Retorna dict com (price, qty, ts_ms, is_buyer_maker, source, trade_id)
    ou None se a mensagem for inválida.
    """
    if isinstance(msg, str):
        try:
            msg = json.loads(msg)
        except Exception:
            return None
    if not isinstance(msg, dict):
        return None

    raw_trade = msg.get("data", msg)
    if not isinstance(raw_trade, dict):
        return None

    if raw_trade.get("e") == "aggTrade" or "f" in raw_trade:
        trade_id = raw_trade.get("a")        # agg trade id (futures)
        source = "fut_agg"
    else:
        trade_id = raw_trade.get("t")        # trade id (spot legado)
        source = "spot_trade"

    p = raw_trade.get("p") or raw_trade.get("P") or raw_trade.get("price")
    q = raw_trade.get("q") or raw_trade.get("Q") or raw_trade.get("quantity")
    T = raw_trade.get("T")
    m = raw_trade.get("m")

    # Fallback para mensagens de kline
    if (p is None or q is None or T is None) and isinstance(raw_trade.get("k"), dict):
        k = raw_trade["k"]
        if p is None:
            p = k.get("c")
        if q is None:
            q = k.get("v")
        if T is None:
            T = k.get("T")

    if p is None or q is None or T is None:
        return None

    try:
        price = float(p)
        qty = float(q)
        ts_ms = int(T)
    except (TypeError, ValueError):
        return None

    if price <= 0 or qty <= 0 or ts_ms <= 0:
        return None

    if trade_id is not None:
        try:
            trade_id = int(trade_id)
        except (TypeError, ValueError):
            pass

    is_buyer_maker = bool(m) if m is not None else None

    return {
        "price": price,
        "qty": qty,
        "ts_ms": ts_ms,
        "is_buyer_maker": is_buyer_maker,
        "source": source,
        "trade_id": trade_id,
        "p": price,
        "q": qty,
        "T": ts_ms,
        "m": is_buyer_maker if is_buyer_maker is not None else False,
    }


class EnhancedMarketBot:
    """Bot de análise de mercado com IA integrada (v2.3.2)."""

    def __init__(
        self,
        stream_url: str,
        symbol: str,
        window_size_minutes: int,
        vol_factor_exh: float,
        history_size: int,
        delta_std_dev_factor: float,
        context_sma_period: int,
        liquidity_flow_alert_percentage: float,
        wall_std_dev_factor: float,
        dump_raw_trades: Optional[Union[str, bool, Path]] = None,
        shadow_runtime: Optional[Any] = None,
    ) -> None:
        self.symbol = symbol
        self.window_size_minutes = window_size_minutes
        self.window_ms = window_size_minutes * 60 * 1000
        self.ny_tz = NY_TZ
        self.should_stop = False
        self.is_cleaning_up = False

        # Persistência opcional de trades brutos (dump JSONL para Item 8 / validação p99 whale)
        self.dump_raw_trades_path: Optional[Path] = None
        self._raw_trades_file = None
        self._raw_trades_lock = threading.Lock()
        if dump_raw_trades:
            if isinstance(dump_raw_trades, (str, Path)):
                self.dump_raw_trades_path = Path(dump_raw_trades)
            else:
                self.dump_raw_trades_path = Path("dados/trades_collect_2h.jsonl")
            try:
                self.dump_raw_trades_path.parent.mkdir(parents=True, exist_ok=True)
                self._raw_trades_file = open(self.dump_raw_trades_path, "a", encoding="utf-8", buffering=1)
                logging.info(f"💾 Persistência de trades brutos habilitada: {self.dump_raw_trades_path}")
            except Exception as e:
                logging.error(f"❌ Falha ao abrir arquivo de dump de trades: {e}")
                self._raw_trades_file = None

        # Locks e sinalização de shutdown/cleanup
        self._cleanup_lock = threading.Lock()
        self._cleanup_started = threading.Event()
        self._ai_init_lock = threading.Lock()
        self._is_shutdown = False
        self._shutdown_async_lock: Optional[asyncio.Lock] = None
        self._shutdown_completed_event: Optional[asyncio.Event] = None

        self.warming_up = False
        self._warmup_lock = threading.Lock()
        self.warmup_windows_remaining = 0
        self.warmup_windows_required = getattr(config, "WARMUP_WINDOWS", 3)

        # Buffer assíncrono de trades com backpressure
        self.trades_buffer = AsyncTradeBuffer(
            max_size=getattr(config, "TRADES_BUFFER_SIZE", 5000),
            backpressure_threshold=getattr(
                config, "TRADES_BUFFER_BACKPRESSURE", 0.6
            ),
            processing_batch_size=getattr(
                config, "TRADES_BUFFER_BATCH_SIZE", 200
            ),
            processing_interval_ms=getattr(
                config, "TRADES_BUFFER_PROCESSING_INTERVAL_MS", 5
            ),
            max_processing_time_ms=getattr(
                config, "TRADES_BUFFER_MAX_PROCESSING_MS", 500.0
            ),
            drain_timeout_ms=getattr(
                config, "TRADES_BUFFER_DRAIN_TIMEOUT_MS", 2000.0
            ),
            warning_callback=self._on_buffer_warning,
            heartbeat_callback=lambda module: (
                self.health_monitor.heartbeat(module)
                if getattr(self, "health_monitor", None) is not None
                else None
            )
        )
        self.min_trades_for_pipeline = getattr(
            config, "MIN_TRADES_FOR_PIPELINE", 10
        )

        # FASE B: bot possui exatamente 1 OnchainUpdater. O refresh onchain
        # roda fora do hot path; a janela só lê snapshot (DI explícita).
        self.onchain_updater = OnchainUpdater()

        # E3-B: bot possui exatamente 1 CrossAssetUpdater (mesmo padrão).
        self.cross_asset_updater = CrossAssetUpdater()

        # P6: CftcCotUpdater existe apenas com ENABLE_CFTC_COT_CONTEXT=1.
        # Ausência CFTC nunca afeta Binance positioning (fontes independentes).
        self.cftc_cot_updater = None
        try:
            if CftcCotUpdater is not None and bool(
                getattr(config, "ENABLE_CFTC_COT_CONTEXT", False)
            ):
                self.cftc_cot_updater = CftcCotUpdater(symbols=[self.symbol])
                logging.info("✅ CftcCotUpdater inicializado (flag P6 ativa)")
        except Exception as e:
            logging.warning(f"⚠️ CftcCotUpdater indisponível (não-crítico): {e}")
            self.cftc_cot_updater = None

        self._loop = None
        self._initialized = False

        # REMOVIDO: ClockSync duplicado - TimeManager é suficiente

        self.time_manager = TimeManager()

        self.health_monitor = HealthMonitor()
        self.event_bus = EventBus()
        self.event_bus.subscribe("signal", self._handle_signal_event)
        self.event_bus.subscribe("zone_touch", self._handle_zone_touch_event)
        self.feature_store = FeatureStore(base_dir="features")
        self.levels = LevelRegistry(self.symbol)

        # ====== Institutional Analytics Engine ======
        self.institutional_analytics = None
        if InstitutionalAnalyticsEngine is not None:
            try:
                self.institutional_analytics = InstitutionalAnalyticsEngine(
                    symbol=self.symbol
                )
                logging.info("✅ InstitutionalAnalyticsEngine inicializado")
            except Exception as e:
                logging.warning(f"⚠️ InstitutionalAnalyticsEngine falhou: {e}")

        self.health_monitor.heartbeat("main")

        self.trade_flow_analyzer = TradeFlowAnalyzer(
            vol_factor_exh, tz_output=self.ny_tz
        )

        self.orderbook_analyzer = OrderBookAnalyzer(
            symbol=self.symbol,
            liquidity_flow_alert_percentage=liquidity_flow_alert_percentage,
            wall_std_dev_factor=wall_std_dev_factor,
            time_manager=self.time_manager,
            cache_ttl_seconds=getattr(config, "ORDERBOOK_CACHE_TTL", 30.0),
            max_stale_seconds=getattr(config, "ORDERBOOK_MAX_STALE", 300.0),
            rate_limit_threshold=getattr(
                config, "ORDERBOOK_MAX_REQUESTS_PER_MIN", 5
            ),
        )

        # Estado do orderbook
        self.last_valid_orderbook: Optional[Dict[str, Any]] = None
        self.last_valid_orderbook_time: float = 0.0
        self.orderbook_fetch_failures = 0
        self.orderbook_emergency_mode = getattr(
            config, "ORDERBOOK_EMERGENCY_MODE", True
        )

        self._orderbook_refresh_lock = threading.Lock()
        self._orderbook_refresh_thread: Optional[threading.Thread] = None
        self._orderbook_background_refresh = getattr(
            config, "ORDERBOOK_BACKGROUND_REFRESH", True
        )
        self._orderbook_bg_min_interval = float(
            getattr(config, "ORDERBOOK_BG_MIN_INTERVAL", 5.0)
        )
        self._last_async_ob_refresh = 0.0

        # Executor para tarefas assíncronas auxiliares
        self._async_executor = ThreadPoolExecutor(
            max_workers=2,
            thread_name_prefix="orderbook_",
        )

        # Loop asyncio dedicado para o OrderBookAnalyzer
        self._async_loop = asyncio.new_event_loop()
        self._async_loop_thread = threading.Thread(
            target=self._run_async_loop,
            name="orderbook_async_loop",
            daemon=True,
        )
        self._async_loop_thread.start()

        # Serviço L2 contínuo (opt-in via config.ENABLE_CONTINUOUS_L2; default False
        # para preservar contratos fail-closed até validação live).
        self.l2_service: Optional[Any] = None
        self._l2_task: Optional[asyncio.Task] = None
        self._window_l2_cache_lock = threading.RLock()
        self._l2_commit_lock = threading.RLock()
        self._window_l2_snapshot_cache: Dict[Any, Dict[str, Any]] = {}
        self._window_l2_cache_epoch: Optional[int] = None
        self._window_l2_cache_rev: Optional[int] = None
        self._invalidated_l2_window_keys: Dict[Any, Dict[str, Any]] = {}
        self._committed_l2_windows: Dict[Any, Dict[str, Any]] = {}
        self._l2_late_invalidation_count: int = 0
        if getattr(config, "ENABLE_CONTINUOUS_L2", False):
            try:
                from orderbook_core.l2_runtime import L2MicrostructureService
                self.l2_service = L2MicrostructureService(
                    symbol=self.symbol,
                    max_depth=int(getattr(config, "L2_MAX_DEPTH", 1000)),
                    update_speed=str(getattr(config, "L2_UPDATE_SPEED", "100ms")),
                )
                self.l2_service.register_cache_invalidator(self.clear_window_l2_snapshot_cache)
                logging.info(f"📘 L2MicrostructureService inicializado (opt-in) para {self.symbol}")
            except Exception as _l2_err:
                self.l2_service = None
                logging.warning(f"⚠️ Falha ao inicializar L2MicrostructureService: {_l2_err}")

        self.last_valid_vp: Optional[Dict[str, Any]] = None
        self.last_valid_vp_time: float = 0.0

        # FASE E3-A: áudio opt-in via SOUND_ALERT (default OFF em server).
        self.event_saver = EventSaver(
            sound_alert=None, health_monitor=self.health_monitor
        )
        self.pattern_ohlc_history = deque(maxlen=200)
        self.context_collector = ContextCollector(symbol=self.symbol)
        self.flow_analyzer = FlowAnalyzer(time_manager=self.time_manager)

        # ===== IA =====
        self.ai_analyzer: Optional["AIAnalyzerProtocol"] = None
        self.ai_runner: Optional["AIRunner"] = None
        self.ai_initialization_attempted = False
        self.ai_test_passed = False
        self.ml_engine: Optional["PredictorProtocol"] = None
        self.feature_calc: Optional["FeatureCalculatorProtocol"] = None
        self.ai_thread_pool: List[threading.Thread] = []
        self.max_ai_threads = 3
        self.ai_semaphore = threading.Semaphore(3)
        self._ai_pool_lock = threading.Lock()
        self.ai_rate_limiter = RateLimiter(max_calls=10, period_seconds=60)

        # Inicializa IA em background (mesma lógica do original)
        self._initialize_ai_async()
        
        # Guardar referência da task do buffer
        self._buffer_task = None

        # ====== WindowProcessor ======
        self.window_processor = None
        self._window_task = None
        self._window_watchdog_task = None
        self._trade_count = 0

        # ====== Estado de Trades e Janelas ======
        self._last_trade_ts_ms = None  # ?ltimo timestamp de trade (monotonicity check)
        self._last_price = None  # ?ltimo pre?o (refer?ncia para agressor)
        self.window_count = 0  # Contador de janelas processadas
        self.window_data = []  # Trades na janela atual
        self.window_end_ms = None  # Timestamp de fechamento da janela

        # ====== Trades fora de ordem (clamp T<last_T) ======
        self._ooo_trades_count = 0
        self._last_ooo_log_ts = 0.0
        self._ooo_log_interval_sec = float(
            getattr(config, "OOO_LOG_INTERVAL_SEC", 60)
        )

        # ====== Contadores de ingestão (on_message) ======
        self._invalid_json_count: int = 0
        self._invalid_json_log_step: int = int(
            getattr(config, "INVALID_JSON_LOG_STEP", 100) or 100
        )
        self._missing_field_counts: dict = {"p": 0, "q": 0, "T": 0}
        self._missing_field_log_step: int = int(
            getattr(config, "MISSING_FIELD_LOG_STEP", 100) or 100
        )
        self._invalid_trade_count: int = 0
        self._invalid_trade_log_step: int = int(
            getattr(config, "INVALID_TRADE_LOG_STEP", 100) or 100
        )

        # ====== Deduplicação analítica de trades ======
        # Ponto único, antes do fan-out para FlowAnalyzer/CVD/volume/heatmap,
        # janelas e shadow runtime. Identidade: (symbol, source, trade_id).
        try:
            _dedup_max_ids = int(
                getattr(
                    config,
                    "TRADE_DEDUP_MAX_IDS_PER_STREAM",
                    DEFAULT_MAX_IDS_PER_STREAM,
                )
            )
        except (TypeError, ValueError):
            _dedup_max_ids = DEFAULT_MAX_IDS_PER_STREAM
        if _dedup_max_ids <= 0:
            _dedup_max_ids = DEFAULT_MAX_IDS_PER_STREAM
        self.trade_deduplicator = TradeDeduplicator(
            max_ids_per_stream=_dedup_max_ids
        )
        self._last_trade_dedup_stats_log_ts = 0.0
        self._last_trade_dedup_stats_snapshot: Optional[Dict[str, int]] = None

        # ====== Continuidade/qualidade (contrato aditivo) ======
        # O tracker mantém época/segmento, warmup, high-water de IDs e lacunas.
        # É separado do TradeDeduplicator (que não é resetado em reconexão).
        self.continuity_tracker = ContinuityTracker(
            symbol=self.symbol,
            source="fut_agg",
            window_ms=self.window_ms,
            warmup_required=self.warmup_windows_required,
            warmup_initial_windows=int(
                getattr(config, "WARMUP_INITIAL_WINDOWS", self.warmup_windows_required)
            ),
            warmup_reconnect_windows=int(
                getattr(config, "WARMUP_WINDOWS", self.warmup_windows_required)
            ),
            gap_reorder_grace_ms=int(
                getattr(config, "GAP_REORDER_GRACE_MS", 5_000)
            ),
        )
        self._enqueue_seq = 0
        self._enqueue_lock = threading.Lock()
        self.accepting_new_signals = True
        self._open_count = 0
        self.reconnect_scheduled_at_ms: Optional[int] = None
        self._shutdown_summary: Dict[str, Any] = {}
        self._final_partial_submitted = False
        self._last_window_quality: Optional[ContinuityQuality] = None
        self._window_qualities: List[Dict[str, Any]] = []
        self._window_drops: List[Dict[str, Any]] = []
        self._persisted_window_uids: set = set()
        self._persisted_drop_keys: set = set()
        self._pending_boundary_fence: Optional[Any] = None
        self._async_close_queue: deque = deque()
        self._async_close_task: Optional[asyncio.Task] = None
        self._scheduled_flow_segment_id: Optional[str] = None


        # ====== Hist?ricos de Volume e Delta ======
        self.delta_history = deque(maxlen=100)  # Hist?rico de deltas
        self.volume_history = deque(maxlen=100)  # Hist?rico de volumes
        self.close_price_history = deque(maxlen=100)  # Hist?rico de pre?os de fechamento
        self.volatility_history = deque(maxlen=100)  # Hist?rico de volatilidade
        self._history_lock = threading.Lock()  # Lock para acesso thread-safe aos hist?ricos
        self.delta_std_dev_factor = delta_std_dev_factor

        self._last_ai_analysis_ts = 0.0
        self._ai_min_interval_sec = getattr(
            config, "AI_MIN_INTERVAL_SEC", 60
        )

        self._sent_triggers = set()
        self._last_alert_ts = {}

        try:
            self._alert_cooldown_sec = getattr(
                config, "ALERT_COOLDOWN_SEC", 30
            )
        except Exception:
            self._alert_cooldown_sec = 30

        self._register_cleanup_handlers()

        # Logging estruturado e tracing para o bot
        self.slog = StructuredLogger("enhanced_market_bot", self.symbol)
        # ====== RobustConnectionManager ======
        self.connection_manager = RobustConnectionManager(
            stream_url=stream_url,
            symbol=symbol,
            max_reconnect_attempts=getattr(config, 'WS_MAX_RECONNECT_ATTEMPTS', 15),
            initial_delay=getattr(config, 'WS_INITIAL_RECONNECT_DELAY', 1.0),
            max_delay=getattr(config, 'WS_MAX_RECONNECT_DELAY', 60.0),
            backoff_factor=getattr(config, 'WS_BACKOFF_FACTOR', 1.5),
        )
        # Configure callbacks (methods exist in the class)
        self.connection_manager.set_callbacks(
            on_message=self.on_message,
            on_open=self.on_open,
            on_close=self.on_close,
            on_error=self.on_error,
            on_reconnect=self._on_reconnect,
        )
        # PRODUÇÃO: conectar o callback de recebimento de WS (hook já existia,
        # nunca conectado) ao HealthMonitor — sinal "ws" do health check do container.
        self.connection_manager.set_heartbeat_cb(
            lambda: self.health_monitor.heartbeat("ws")
        )

        self.tracer = TracerWrapper(
            service_name="enhanced_market_bot",
            component="orchestrator",
            symbol=self.symbol,
        )

        # ====== Binance Liquidation Stream Telemetry (P2-D2 / C1) ======
        self.liquidation_listener: Optional[Any] = None
        self.liquidation_stream_enabled: bool = getattr(
            config, "BINANCE_LIQUIDATION_STREAM_ENABLED", False
        )

        # ====== Paper Trading Shadow Runtime (Gate C3-C-B3-B) ======
        self.shadow_runtime: Optional[Any] = shadow_runtime
        self.paper_shadow_status: str = "DISABLED"
        self.paper_shadow_error: Optional[str] = None
        self.paper_shadow_hook_errors: int = 0
        self._shadow_subscribed: bool = False
        self._shadow_init_attempted: bool = False

        if shadow_runtime is not None:
            self.paper_shadow_status = "RUNNING"
        else:
            self._init_shadow_runtime()

    def _init_shadow_runtime(self) -> None:
        """Inicializa o ShadowPaperRuntime via factory hermética se habilitado."""
        if self._shadow_init_attempted:
            return
        self._shadow_init_attempted = True
        try:
            from paper_trading.factory import create_shadow_runtime

            res = create_shadow_runtime()
            self.paper_shadow_status = res.status
            self.paper_shadow_error = res.reason
            self.shadow_runtime = res.runtime
            if res.status == "RUNNING":
                logging.info("✅ ShadowPaperRuntime inicializado com sucesso (status=RUNNING)")
            elif res.status == "FAILED":
                logging.error(f"❌ Falha ao inicializar ShadowPaperRuntime: {res.reason}")
        except Exception as exc:
            self.paper_shadow_status = "FAILED"
            self.paper_shadow_error = str(exc)
            self.shadow_runtime = None
            logging.error(f"❌ Exceção inesperada na inicialização do ShadowPaperRuntime: {exc}")

    def _handle_shadow_runtime_error(self, exc: Exception) -> None:
        """Trata falha externa no hook de tick do shadow runtime sem stack trace por tick."""
        self.paper_shadow_hook_errors += 1
        if self.paper_shadow_status != "FAILED":
            self.paper_shadow_status = "FAILED"
            self.paper_shadow_error = str(exc)
            logging.error(f"❌ ShadowPaperRuntime hook error: {exc}")

    # ========================================
    # HANDLER DE RECONEXÃO
    # ========================================
    def _on_reconnect(self) -> None:
        logging.warning(
            "🔄 RECONEXÃO DETECTADA - Iniciando período de aquecimento..."
        )

        # Se _on_reconnect foi chamado sem on_close prévio ter drenado a janela
        # corrente, persiste a parcial com a época atual antes de armar warmup.
        if self.window_data and not self.should_stop:
            try:
                self._process_window(flush_kind=FLUSH_RECONNECT)
            except Exception as flush_exc:
                logging.warning(
                    "Falha ao persistir parcial em _on_reconnect: %s", flush_exc
                )
        with self._warmup_lock:
            self.warming_up = True
            self.warmup_windows_remaining = self.warmup_windows_required
            # A janela corrente é persistida em on_close (ou acima). Nunca limpar
            # sem antes transformá-la em envelope auditável.
            self._sent_triggers.clear()
            try:
                _now_ms = int(time.time() * 1000)
                self.reconnect_scheduled_at_ms = _now_ms
                self.continuity_tracker.on_reconnect_scheduled(at_ms=_now_ms)
            except Exception as exc:
                logging.warning("Falha ao armar warmup de reconexão: %s", exc)
            # NOTA: trade_deduplicator NÃO é resetado aqui. Após reconexão a
            # Binance pode reenviar um lote sobreposto; o estado em memória é
            # exatamente o que detecta essa duplicação. Só um novo processo
            # (novo objeto) reinicia a janela de deduplicação.

        if getattr(self, "health_monitor", None) is not None:
            try:
                self.health_monitor.set_recovering(True, reason="ws_reconnect")
            except Exception as e:
                logging.debug(f"Erro ao ativar recovering no HealthMonitor: {e}")

        logging.info(
            f"⏳ Aguardando {self.warmup_windows_required} janelas "
            f"para estabilizar dados..."
        )

    # ========================================
    # CALLBACK DO BUFFER DE TRADES
    # ========================================
    def _on_buffer_warning(self, status: BufferStatus, buffer_size: int) -> None:
        """Callback para alertas do buffer de trades."""
        if status == BufferStatus.CRITICAL:
            logging.warning(
                f"🚨 Buffer de trades CRÍTICO: {buffer_size} trades no buffer"
            )
            self.health_monitor.heartbeat("buffer_critical")
        elif status == BufferStatus.OVERFLOW:
            logging.error(
                f"💀 Buffer de trades em OVERFLOW: {buffer_size} trades"
            )
            self.health_monitor.heartbeat("buffer_overflow")
        elif status == BufferStatus.WARNING:
            logging.info(
                f"⚠️ Buffer de trades.warning: {buffer_size} trades"
            )
    
    # ========================================
    # GERENCIAMENTO DE THREADS DE IA
    # ========================================
    def _wait_for_ai_threads(self, timeout_per_thread: float = 2.0) -> None:
        """Aguarda as threads de IA terminarem, com timeout por thread."""
        with self._ai_pool_lock:
            threads = list(self.ai_thread_pool)

        for t in threads:
            try:
                t.join(timeout=timeout_per_thread)
            except Exception:
                pass

    # ========================================
    # CLEANUP
    # ========================================
    def _cleanup_handler(self, signum=None, frame=None) -> None:
        with self._cleanup_lock:
            if self._cleanup_started.is_set():
                logging.debug("Cleanup já em andamento, ignorando chamada duplicada")
                return
            self._cleanup_started.set()
            self.is_cleaning_up = True

        logging.info("🧹 Iniciando limpeza dos recursos...")
        self.should_stop = True

        # Se o loop principal do bot estiver ativo, agenda o shutdown assíncrono
        # (evita warnings de corotina não aguardada e 'Event loop is closed' no exit).
        try:
            if self._loop is not None and not self._loop.is_closed():
                asyncio.run_coroutine_threadsafe(self.shutdown(), self._loop)
                return
        except Exception:
            pass

        # Aguarda término das threads de IA
        try:
            self._wait_for_ai_threads(timeout_per_thread=2.0)
        except Exception as e:
            logging.debug(f"Falha ao aguardar threads de IA no cleanup: {e}")

        # Demais componentes
        try:
            if self.context_collector:
                self.context_collector.stop()
                logging.info("✅ Context Collector parado.")
        except Exception as e:
            logging.error(f"❌ Erro ao parar Context Collector: {e}")

        try:
            if self.ai_analyzer and hasattr(self.ai_analyzer, "close"):
                self.ai_analyzer.close()
                logging.info("✅ AI Analyzer fechado.")
        except Exception as e:
            logging.error(f"❌ Erro ao fechar AI Analyzer: {e}")

        try:
            if self.connection_manager:
                # A conexão WebSocket já deve ter sido encerrada em run().
                # Aqui garantimos apenas que qualquer loop interno pare.
                try:
                    self.connection_manager.should_stop = True
                except Exception as e:
                    logging.warning(f"Erro ignorado: {e}")
                logging.info("✅ Connection Manager sinalizada para parada.")
        except Exception as e:
            logging.error(f"❌ Erro ao sinalizar parada da Connection Manager: {e}")

        try:
            if hasattr(self, "event_bus"):
                self.event_bus.shutdown()
                logging.info("✅ Event Bus encerrado.")
        except Exception as e:
            logging.error(f"❌ Erro ao encerrar Event Bus: {e}")

        try:
            if hasattr(self, "health_monitor"):
                self.health_monitor.stop()
                logging.info("✅ Health Monitor parado.")
        except Exception as e:
            logging.error(f"❌ Erro ao parar Health Monitor: {e}")

        # REMOVIDO: ClockSync não é mais usado

        try:
            if hasattr(self, "_async_executor"):
                self._async_executor.shutdown(wait=True, cancel_futures=True)
                logging.info("✅ Async Executor encerrado.")
        except Exception as e:
            logging.error(f"❌ Erro ao encerrar Async Executor: {e}")

        # Encerrar loop asyncio dedicado do OrderBookAnalyzer
        try:
            if hasattr(self, "_async_loop"):
                try:
                    if (
                        hasattr(self, "orderbook_analyzer")
                        and self.orderbook_analyzer
                        and hasattr(self.orderbook_analyzer, "close")
                    ):
                        fut = asyncio.run_coroutine_threadsafe(
                            self.orderbook_analyzer.close(),
                            self._async_loop,
                        )
                        try:
                            fut.result(timeout=2.0)
                        except FutureTimeoutError:
                            logging.debug(
                                "Timeout ao fechar OrderBookAnalyzer; cancelando tarefa"
                            )
                            fut.cancel()
                        except Exception:
                            pass
                except Exception as e:
                    logging.debug(f"Falha ao fechar OrderBookAnalyzer: {e}")

                try:
                    self._async_loop.call_soon_threadsafe(self._async_loop.stop)
                except Exception:
                    pass
                try:
                    if hasattr(self, "_async_loop_thread"):
                        self._async_loop_thread.join(timeout=2.0)
                except Exception:
                    pass

                logging.info("✅ Loop assíncrono do OrderBookAnalyzer encerrado.")
        except Exception as e:
            logging.error(f"❌ Erro ao encerrar loop assíncrono: {e}")

        try:
            if hasattr(self, "feature_store") and self.feature_store is not None:
                self.feature_store.close()
        except Exception as e:
            logging.warning(f"Falha ao fechar FeatureStore: {e}")
        
        # WindowProcessor e trades_buffer devem ser finalizados via shutdown() (async).

        logging.info("✅ Bot encerrado com segurança.")

    def _register_cleanup_handlers(self) -> None:
        # Nota: main.py gerencia os sinais do event loop assíncrono cooperativamente (SIGTERM/SIGINT).
        # Mantemos apenas atexit como salvaguarda síncrona final para processos não orquestrados pelo main.py.
        try:
            atexit.register(self._cleanup_handler)
        except Exception:
            pass

    # ========================================
    # LOOP ASSÍNCRONO DEDICADO
    # ========================================
    def _run_async_loop(self) -> None:
        asyncio.set_event_loop(self._async_loop)
        try:
            self._async_loop.run_forever()
        finally:
            try:
                try:
                    pending = asyncio.all_tasks(loop=self._async_loop)
                except (TypeError, AttributeError):
                    pending = asyncio.all_tasks()
            except Exception:
                pending = []

            for task in pending:
                try:
                    task.cancel()
                except Exception:
                    pass

            if pending:
                try:
                    group = asyncio.gather(*pending, return_exceptions=True)
                    self._async_loop.run_until_complete(
                        asyncio.wait_for(group, timeout=2.0)
                    )
                except Exception:
                    pass

            try:
                shutdown_coro = self._async_loop.shutdown_asyncgens()
                self._async_loop.run_until_complete(
                    asyncio.wait_for(shutdown_coro, timeout=1.0)
                )
            except Exception:
                pass

            try:
                self._async_loop.close()
            except Exception:
                pass

    # ========================================
    # JANELA DE TEMPO
    # ========================================
    def _next_boundary_ms(self, ts_ms: int) -> int:
        return ((ts_ms // self.window_ms) + 1) * self.window_ms

    # ========================================
    # AUDITORIA E MÉTRICAS DE DEDUPLICAÇÃO
    # ========================================
    def _audit_raw_trade(
        self,
        *,
        trade_id: Any,
        p: float,
        q: float,
        T: int,
        m: Any,
        source: str,
        agg_id: Any = None,
        first_trade_id: Any = None,
        last_trade_id: Any = None,
    ) -> None:
        """Grava o trade recebido no dump bruto, inclusive duplicados.

        A auditoria registra a recepção; a deduplicação apenas decide o que
        segue para os consumidores analíticos. Erros de I/O não interrompem
        a ingestão (o evento ainda foi contabilizado pelos contadores).
        """
        if self._raw_trades_file is None:
            return
        try:
            with self._raw_trades_lock:
                trade_line = json.dumps({
                    "trade_id": trade_id,
                    "timestamp": T,
                    "price": p,
                    "quantity": q,
                    "is_buyer_maker": bool(m) if m is not None else None,
                    "source": source,
                    "a": agg_id,
                    "f": first_trade_id,
                    "l": last_trade_id,
                    "p": p,
                    "q": q,
                    "T": T,
                })
                self._raw_trades_file.write(trade_line + "\n")
        except Exception as e_dump:
            logging.debug(f"Erro ao escrever trade no dump JSONL: {e_dump}")

    def _maybe_log_trade_dedup_stats(self, force: bool = False) -> None:
        """Emite um resumo agregado rate-limited, nunca um log por trade."""
        try:
            now = time.monotonic()
            if not force and (now - self._last_trade_dedup_stats_log_ts) < 60.0:
                return

            snapshot = self.trade_deduplicator.stats()
            if not force and snapshot == self._last_trade_dedup_stats_snapshot:
                return

            self._last_trade_dedup_stats_log_ts = now
            self._last_trade_dedup_stats_snapshot = snapshot
            logging.info(
                "event=trade_dedup_stats accepted=%d accepted_with_id=%d "
                "accepted_out_of_order=%d duplicates=%d "
                "rejected_out_of_window=%d missing_id=%d invalid_id=%d "
                "streams=%d retained_ids=%d max_ids_per_stream=%d",
                snapshot["accepted"],
                snapshot["accepted_with_id"],
                snapshot["accepted_out_of_order"],
                snapshot["duplicates"],
                snapshot["rejected_out_of_window"],
                snapshot["missing_id"],
                snapshot["invalid_id"],
                snapshot["streams"],
                snapshot["retained_ids"],
                snapshot["max_ids_per_stream"],
            )
        except Exception as e_stats:
            logging.debug("Falha ao logar métricas de dedup de trades: %s", e_stats)

    # ========================================
    # PROCESSAMENTO DE MENSAGENS
    # ========================================
    def on_message(self, ws: Any, message: str) -> None:
        if self.should_stop:
            return

        # 1) Decodificação de JSON
        try:
            raw = json.loads(message)
            # FORENSIC-AUDIT (observacional, sem efeito na lógica): captura RAW Binance
            # antes de normalização/clamp/drop. Ativo só se FORENSIC_CAPTURE=1.
            try:
                from audit_live.hooks import on_raw_message as _forensic_raw

                _forensic_raw(message, raw)
            except Exception as _fe:
                logging.warning("FORENSIC hook on_raw_message falhou: %s", _fe, exc_info=True)
        except json.JSONDecodeError as e:
            self._invalid_json_count += 1
            step = self._invalid_json_log_step or 100
            if step > 0 and self._invalid_json_count % step == 0:
                logging.error(
                    "Erro ao decodificar mensagem JSON (amostra %d, total=%d): %s",
                    step,
                    self._invalid_json_count,
                    e,
                )
            return
        except Exception as e:
            logging.error(
                f"Erro inesperado ao decodificar mensagem JSON: {e}",
                exc_info=True,
            )
            return

        # 2) Extração e normalização de campos
        try:
            trade = raw.get("data", raw)

            if trade.get("e") == "aggTrade" or "f" in trade:
                trade_id = trade.get("a")        # agg trade id (futures)
                source = "fut_agg"
            else:
                trade_id = trade.get("t")        # trade id (spot legado)
                source = "spot_trade"

            if trade_id is not None:
                try:
                    trade_id = int(trade_id)
                except (TypeError, ValueError):
                    pass

            p = trade.get("p") or trade.get("P") or trade.get("price")
            q = trade.get("q") or trade.get("Q") or trade.get("quantity")
            T = trade.get("T")
            m = trade.get("m")
            agg_id = trade.get("a")
            first_trade_seq = trade.get("f")
            last_trade_seq = trade.get("l")
            for _name, _value in (
                ("agg_id", agg_id),
                ("first_trade_seq", first_trade_seq),
                ("last_trade_seq", last_trade_seq),
            ):
                if _value is not None:
                    try:
                        _converted = int(_value)
                        if _name == "agg_id":
                            agg_id = _converted
                        elif _name == "first_trade_seq":
                            first_trade_seq = _converted
                        else:
                            last_trade_seq = _converted
                    except (TypeError, ValueError):
                        if _name == "agg_id":
                            agg_id = _value

            # Fallback para mensagens de kline
            if (p is None or q is None or T is None) and isinstance(
                trade.get("k"), dict
            ):
                k = trade["k"]
                if p is None:
                    p = k.get("c")
                if q is None:
                    q = k.get("v")
                if T is None:
                    T = k.get("T")

            # 3) Verificação de campos obrigatórios
            missing: List[str] = []
            if p is None:
                missing.append("p")
                self._missing_field_counts["p"] += 1
            if q is None:
                missing.append("q")
                self._missing_field_counts["q"] += 1
            if T is None:
                missing.append("T")
                self._missing_field_counts["T"] += 1

            if missing:
                # FORENSIC-AUDIT: registra descarte por campo ausente (não altera fluxo)
                try:
                    from audit_live.hooks import on_normalized as _forensic_norm

                    _forensic_norm(None, drop_reason="missing_" + ",".join(missing))
                except Exception as _fe:
                    logging.warning("FORENSIC hook on_normalized(missing) falhou: %s", _fe, exc_info=True)
                total_missing = sum(
                    self._missing_field_counts[k] for k in ("p", "q", "T")
                )
                if self._missing_field_log_step:
                    try:
                        step = int(self._missing_field_log_step)
                    except Exception:
                        step = None

                    if step and step > 0 and total_missing % step == 0:
                        logging.debug(
                            "Campos ausentes (amostra): p=%d q=%d T=%d",
                            self._missing_field_counts["p"],
                            self._missing_field_counts["q"],
                            self._missing_field_counts["T"],
                        )
                return

            # 4) Conversão de tipos
            try:
                p = float(p)
                q = float(q)
                T = int(T)
            except (TypeError, ValueError):
                self._invalid_trade_count += 1
                # FORENSIC-AUDIT: descarte por tipo inválido
                try:
                    from audit_live.hooks import on_normalized as _forensic_norm2

                    _forensic_norm2(None, drop_reason="invalid_type")
                except Exception as _fe:
                    logging.warning("FORENSIC hook on_normalized(type) falhou: %s", _fe, exc_info=True)
                step = self._invalid_trade_log_step or 100
                if step > 0 and self._invalid_trade_count % step == 0:
                    logging.error(
                        "Trade inválido (tipos) - amostra %d, total=%d: %s",
                        step,
                        self._invalid_trade_count,
                        trade,
                    )
                return

            # 5) Validação básica
            if p <= 0 or q <= 0 or T <= 0:
                self._invalid_trade_count += 1
                # FORENSIC-AUDIT: descarte por valor não positivo
                try:
                    from audit_live.hooks import on_normalized as _forensic_norm3

                    _forensic_norm3(None, drop_reason="non_positive")
                except Exception as _fe:
                    logging.warning("FORENSIC hook on_normalized(non_positive) falhou: %s", _fe, exc_info=True)
                step = self._invalid_trade_log_step or 100
                if step > 0 and self._invalid_trade_count % step == 0:
                    logging.warning(
                        "Trade descartado por valores não positivos (amostra %d, total=%d): p=%s q=%s T=%s",
                        step,
                        self._invalid_trade_count,
                        p,
                        q,
                        T,
                    )
                return

            # 5.0) Deduplicação analítica no ingresso, ANTES de qualquer
            # consumidor (FlowAnalyzer/CVD/volume/heatmap, janelas, shadow).
            # Identidade: símbolo + fonte + trade_id. A auditoria bruta e o
            # hook forense continuam recebendo duplicados; apenas o fan-out
            # analítico é interrompido.
            dedup_decision = self.trade_deduplicator.check_and_record(
                self.symbol, source, trade_id
            )
            if not dedup_decision.outcome.is_accepted:
                try:
                    from audit_live.hooks import on_normalized as _forensic_dup

                    _forensic_dup({
                        "p": p,
                        "q": q,
                        "T": T,
                        "T_raw": T,
                        "m": None if m is None else bool(m),
                        "source": source,
                        "trade_id": trade_id,
                        "dedup_outcome": dedup_decision.outcome.value,
                        "dedup_reason": dedup_decision.reason,
                    })
                except Exception as _fe:
                    logging.warning(
                        "FORENSIC hook on_normalized(dedup) falhou: %s",
                        _fe,
                        exc_info=True,
                    )
                self._audit_raw_trade(
                    trade_id=trade_id,
                    p=p,
                    q=q,
                    T=T,
                    m=m,
                    source=source,
                    agg_id=agg_id,
                    first_trade_id=first_trade_seq,
                    last_trade_id=last_trade_seq,
                )
                self._maybe_log_trade_dedup_stats()
                return

            self._maybe_log_trade_dedup_stats()

            # 5.05) Continuidade operacional: observa apenas trades aceitos
            # pelo dedup. O high-water é separado do TradeDeduplicator e não é
            # resetado em reconexão. A detecção usa apenas a/f/l/T.
            _continuity_tick = None
            try:
                if self.continuity_tracker.connection_epoch == 0:
                    self.on_open(ws)
                continuity_trade = {
                    "a": agg_id if source == "fut_agg" else trade_id,
                    "f": first_trade_seq,
                    "l": last_trade_seq,
                    "T": T,
                    "missing_id": trade_id is None,
                    "invalid_id": (
                        trade_id is not None
                        and not isinstance(trade_id, int)
                    ),
                }
                _continuity_tick = self.continuity_tracker.observe_trade(
                    continuity_trade
                )
                _segment = self.continuity_tracker.segment_id
                _active_flow_seg = (
                    self._scheduled_flow_segment_id
                    if self._has_pending_async_closes()
                    else getattr(self.flow_analyzer, "_segment_id", None)
                )
                if _segment is not None and _active_flow_seg != _segment:
                    self._apply_or_defer_flow_begin_segment(
                        _segment,
                        self.continuity_tracker.connection_epoch,
                        at_ms=T,
                    )
            except Exception as _cont_exc:
                logging.warning(
                    "Falha ao registrar continuidade do trade: %s", _cont_exc
                )

            # 5.1) Normalização de T para garantir monotonicidade
            # O timestamp ORIGINAL é preservado em T_raw (consumido por
            # flow_analyzer/core.py para a detecção de out-of-order); o clamp
            # vale apenas para ordenação de janela/agregação.
            T_original = T
            last_T = self._last_trade_ts_ms
            if last_T is not None and T < last_T:
                self._ooo_trades_count += 1
                if PROMETHEUS_OK and TRADES_CORRECTED_TOTAL is not None:
                    try:
                        TRADES_CORRECTED_TOTAL.inc()
                    except Exception:
                        pass
                now = time.time()
                if now - self._last_ooo_log_ts >= self._ooo_log_interval_sec:
                    self._last_ooo_log_ts = now
                    logging.warning(
                        "Timestamp de trade fora de ordem: T_atual=%d < T_ultimo=%d "
                        "(delta=%dms, total_corrigidos=%d). Clamp aplicado para "
                        "ordenação de janela; T original preservado em T_raw.",
                        T,
                        last_T,
                        last_T - T,
                        self._ooo_trades_count,
                    )
                T = last_T
            else:
                self._last_trade_ts_ms = T

            # 6) Inferência de agressor (m) se ausente
            if m is None:
                last_price = self._last_price
                m = (p <= last_price) if last_price is not None else False

            # 7) Atualiza estados compartilhados
            self._last_price = p

            norm = {
                "p": p,
                "q": q,
                "T": T,
                "T_raw": T_original,
                "m": bool(m),
                "source": source,
                "trade_id": trade_id,
                "a": agg_id,
                "f": first_trade_seq,
                "l": last_trade_seq,
                "agg_id": agg_id,
                "first_trade_id": first_trade_seq,
                "last_trade_id": last_trade_seq,
                "connection_epoch": self.continuity_tracker.connection_epoch,
                "segment_id": self.continuity_tracker.segment_id,
            }
            try:
                if _continuity_tick is not None and hasattr(
                    _continuity_tick, "to_dict"
                ):
                    norm["continuity_tick"] = _continuity_tick.to_dict()
                else:
                    norm["continuity_tick"] = self.continuity_tracker.tick_continuity()
            except Exception:
                norm["continuity_tick"] = {
                    "connection_epoch": self.continuity_tracker.connection_epoch,
                    "segment_id": None,
                    "stream_gap": False,
                    "gap": None,
                    "incident_ids": [],
                }
            # FORENSIC-AUDIT: captura trade normalizado (observacional)
            try:
                from audit_live.hooks import on_normalized as _forensic_norm_ok

                _forensic_norm_ok(norm)
            except Exception as _fe:
                logging.warning("FORENSIC hook on_normalized(ok) falhou: %s", _fe, exc_info=True)

            # Se este trade cruza a fronteira da janela atual, trava o cutoff no
            # AsyncTradeBuffer ANTES de admitir o trade pós-fronteira, garantindo
            # que ele nunca entre no FlowAnalyzer antes do checkpoint da janela anterior.
            _crossing_boundary = (
                self.window_end_ms is not None
                and T >= self.window_end_ms
                and bool(self.window_data)
            )
            _boundary_fence = None
            if _crossing_boundary and self._is_cutoff_trade_buffer(self.trades_buffer):
                _boundary_fence = self.trades_buffer.open_cutoff_fence()
                self._pending_boundary_fence = _boundary_fence

            _fa_pt = self.flow_analyzer.process_trade
            if inspect.iscoroutinefunction(_fa_pt):
                process_trade_cb = _fa_pt
            else:
                def process_trade_cb(trade):
                    # Envia trade para FlowAnalyzer
                    return self.flow_analyzer.process_trade(trade)

            try:
                # Adiciona ao buffer com controle de backpressure (versão thread-safe)
                success = self.trades_buffer.add_trade_sync(norm, process_trade_cb)

                if not success:
                    logging.warning("⚠️ Trade descartado pelo buffer (não aceito)")
                    # FORENSIC-AUDIT: contabiliza drop de buffer (observacional)
                    try:
                        from audit_live.forensic_context import CTX as _fctx

                        _fctx.inc("trade_buffer_drops")
                    except Exception as _fe:
                        logging.warning("FORENSIC buffer drop count falhou: %s", _fe, exc_info=True)

                if success:
                    if not getattr(self, "_first_trade_logged", False):
                        self._first_trade_logged = True
                        logging.info(f"✅ Trade recebido via WebSocket: source={source}, trade_id={trade_id}, p={p}, q={q}")
                    try:
                        self.health_monitor.heartbeat("trade_ingestion")
                    except Exception:
                        pass

                # Grava trade bruto em JSONL se configurado (auditoria de recepção)
                self._audit_raw_trade(
                    trade_id=trade_id,
                    p=p,
                    q=q,
                    T=T,
                    m=m,
                    source=source,
                    agg_id=agg_id,
                    first_trade_id=first_trade_seq,
                    last_trade_id=last_trade_seq,
                )

                # Shadow Paper Trading Hook (Gate C3-C-B3-B)
                if self.shadow_runtime is not None:
                    try:
                        self.shadow_runtime.on_market_trade(norm)
                    except Exception as _shadow_exc:
                        self._handle_shadow_runtime_error(_shadow_exc)

                # 8) Controle de janelas
                if self.window_end_ms is None:
                    self.window_end_ms = self._next_boundary_ms(T)

                if T >= self.window_end_ms:
                    self._process_window()
                    self.window_end_ms = self._next_boundary_ms(T)
                    self.window_data = [norm]
                else:
                    self.window_data.append(norm)
            finally:
                if (
                    _boundary_fence is not None
                    and self._pending_boundary_fence is _boundary_fence
                ):
                    self._pending_boundary_fence = None
                    self.trades_buffer.release_cutoff_fence(_boundary_fence)

        except Exception as e:
            logging.error(f"Erro ao processar mensagem: {e}", exc_info=True)

    # ========================================
    # PONTOS DE DELEGAÇÃO PARA SUBMÓDULOS
    # ========================================
    def _paper_ledger(self) -> Any:
        runtime = getattr(self, "shadow_runtime", None)
        return getattr(runtime, "ledger", None) if runtime is not None else None

    def _record_window_quality(self, quality: ContinuityQuality) -> None:
        """Persiste a qualidade imutável da janela uma única vez por UID."""
        try:
            payload = quality.to_json_safe()
            key = str(quality.window_uid or f"close:{quality.window_end_ms}")
            if key not in self._persisted_window_uids:
                self._persisted_window_uids.add(key)
                self._window_qualities.append(payload)
                if len(self._window_qualities) > 10_000:
                    self._window_qualities = self._window_qualities[-5_000:]
                ledger = self._paper_ledger()
                if ledger is not None:
                    if hasattr(ledger, "record_window_quality"):
                        ledger.record_window_quality(quality.to_dict())
                    if hasattr(ledger, "record_continuity_incident"):
                        for inc in self.continuity_tracker.incidents_snapshot():
                            try:
                                ledger.record_continuity_incident(inc)
                            except Exception:
                                pass
        except Exception as exc:
            logging.warning("Falha ao registrar window_quality: %s", exc)

    def _record_window_drop(
        self,
        envelope: Optional[WindowEnvelope] = None,
        *,
        reason: str = "QUEUE_FULL",
        drop: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        try:
            if drop is None:
                quality = envelope.quality if envelope is not None else None
                drop = {
                    "window_uid": (
                        quality.window_uid
                        if quality is not None
                        else (envelope.window_uid if envelope is not None else None)
                    ),
                    "reason": str(reason),
                    "trade_count": (
                        envelope.trade_count if envelope is not None else 0
                    ),
                    "first_ts": (
                        quality.coverage.get("first_trade_ts")
                        if quality is not None
                        else None
                    ),
                    "last_ts": (
                        quality.coverage.get("last_trade_ts")
                        if quality is not None
                        else None
                    ),
                    "quality_json": (
                        quality.to_json_safe() if quality is not None else None
                    ),
                    "connection_epoch": (
                        quality.connection_epoch if quality is not None else None
                    ),
                    "segment_id": (
                        quality.segment_id if quality is not None else None
                    ),
                    "status": quality.status if quality is not None else None,
                    "quality_reasons": (
                        list(quality.quality_reasons)
                        if quality is not None
                        else []
                    ),
                    "decision_eligible": (
                        bool(quality.decision_eligible)
                        if quality is not None
                        else False
                    ),
                }
            drop_key = (
                str(drop.get("window_uid")),
                str(drop.get("reason")),
            )
            if drop_key in self._persisted_drop_keys:
                return drop
            self._persisted_drop_keys.add(drop_key)
            self._window_drops.append(drop)
            tracker = getattr(self, "continuity_tracker", None)
            if tracker is not None and hasattr(tracker, "record_queue_drop"):
                tracker.record_queue_drop()
            ledger = self._paper_ledger()
            if ledger is not None and hasattr(ledger, "record_window_drop"):
                ledger.record_window_drop(drop)
        except Exception as exc:
            logging.warning("Falha ao registrar window_drop: %s", exc)
        return drop

    @staticmethod
    def _is_cutoff_trade_buffer(buf: Any) -> bool:
        cls = AsyncTradeBuffer
        if isinstance(cls, type) and isinstance(buf, cls):
            return True
        return isinstance(buf, _RealAsyncTradeBuffer)

    def _has_pending_async_closes(self) -> bool:
        task = self._async_close_task
        return bool(self._async_close_queue) or (task is not None and not task.done())

    def _apply_or_defer_flow_begin_segment(
        self,
        segment_id: Optional[str],
        connection_epoch: int,
        at_ms: Optional[int],
    ) -> None:
        self._scheduled_flow_segment_id = segment_id
        if self._has_pending_async_closes():
            self._async_close_queue.append(
                ("BEGIN_SEGMENT", (segment_id, int(connection_epoch), at_ms))
            )
            return
        self.flow_analyzer.begin_segment(
            segment_id,
            connection_epoch,
            at_ms=at_ms,
        )

    @staticmethod
    def _mark_checkpoint_incoherent(
        flow_checkpoint: Optional[Dict[str, Any]],
        critical_windows: Sequence[str],
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(flow_checkpoint, dict):
            return flow_checkpoint
        degraded = dict(flow_checkpoint)
        degraded["checkpoint_coherent"] = False
        raw_int = degraded.get("flow_window_integrity")
        integrity = dict(raw_int) if isinstance(raw_int, dict) else {}
        for w in critical_windows:
            node = dict(integrity.get(w) or {})
            node["status"] = "INCOMPLETE"
            node["is_temporal_coverage_valid"] = False
            integrity[w] = node
        degraded["flow_window_integrity"] = integrity
        return degraded

    def _capture_flow_checkpoint_at_cutoff(
        self,
        *,
        close_ms: int,
        connection_epoch: int,
        segment_id: Optional[str],
        gap_flags: Dict[str, bool],
        coherent: bool,
        coherence_timeout_ms: float,
    ) -> Optional[Dict[str, Any]]:
        if not coherent:
            logging.warning(
                "event=flow_checkpoint_sync_incomplete window_uid_pending=%s "
                "close_ms=%d timeout_ms=%.1f",
                segment_id,
                close_ms,
                coherence_timeout_ms,
            )
        try:
            cp = self.flow_analyzer.capture_checkpoint(
                close_ms,
                connection_epoch=connection_epoch,
                segment_id=segment_id,
                cvd_total_crosses_gap=gap_flags["cvd_total_crosses_gap"],
                cvd_segment_crosses_gap=gap_flags["cvd_segment_crosses_gap"],
            )
            if not coherent:
                cp = self._mark_checkpoint_incoherent(
                    cp, self.continuity_tracker.critical_flow_windows
                )
            return cp
        except Exception as exc:
            logging.warning("Falha ao capturar checkpoint de fluxo: %s", exc)
            return None

    def _stamp_boundary_provisional(
        self,
        *,
        open_ms: int,
        close_ms: int,
        trades: List[Dict[str, Any]],
        gap_flags: Dict[str, bool],
        flush_kind: Optional[str],
    ) -> ContinuityQuality:
        placeholder_cp = {
            "checkpoint_version": 1,
            "checkpoint_source": "provisional_boundary",
            "checkpoint_ms": int(close_ms),
            "connection_epoch": self.continuity_tracker.connection_epoch,
            "segment_id": self.continuity_tracker.segment_id,
            "cvd_total": 0.0,
            "cvd_since_segment_start": 0.0,
            "cvd_total_crosses_gap": bool(gap_flags["cvd_total_crosses_gap"]),
            "cvd_segment_crosses_gap": bool(gap_flags["cvd_segment_crosses_gap"]),
            "cvd_reset_in_segment": False,
            "last_cvd_reset_ms": None,
            "flow_window_integrity": {
                w: {
                    "status": STATUS_FULL,
                    "effective_coverage_pct": 100.0,
                    "is_temporal_coverage_valid": True,
                }
                for w in self.continuity_tracker.critical_flow_windows
            },
        }
        return self.continuity_tracker.stamp_close(
            open_ms=open_ms,
            close_ms=close_ms,
            trades=trades,
            flow_checkpoint=placeholder_cp,
            flush_kind=flush_kind,
        )

    def _finalize_provisional_quality(
        self,
        *,
        provisional: ContinuityQuality,
        close_ms: int,
        flow_checkpoint: Optional[Dict[str, Any]],
        coherent: bool,
    ) -> ContinuityQuality:
        critical_windows = self.continuity_tracker.critical_flow_windows
        reasons: List[str] = list(provisional.quality_reasons)
        quality_known = bool(provisional.quality_known)
        unknown_reason = provisional.quality_unknown_reason
        nominal_end = int(close_ms)

        flow_ok = isinstance(flow_checkpoint, Mapping)
        cp_ms = flow_checkpoint.get("checkpoint_ms") if flow_ok else None
        cp_ms_int = int(cp_ms) if isinstance(cp_ms, (int, float)) and not isinstance(cp_ms, bool) else None
        integrity_ok = (
            coherent
            and flow_ok
            and flow_integrity_all_full(flow_checkpoint, critical_windows)
        )

        if not flow_ok or cp_ms_int != nominal_end:
            reasons.append(REASON_FLOW_INTEGRITY_PARTIAL)
            quality_known = False
            unknown_reason = unknown_reason or "flow_checkpoint"
        elif not integrity_ok and not (
            provisional.warmup is not None
            or provisional.partial is not None
            or provisional.gap is not None
        ):
            reasons.append(REASON_FLOW_INTEGRITY_PARTIAL)

        if flow_ok and flow_checkpoint.get("cvd_reset_in_segment") is True:
            reasons.append(REASON_CVD_RESET)

        if flow_ok and flow_checkpoint.get("connection_epoch") is not None:
            try:
                if int(flow_checkpoint["connection_epoch"]) != provisional.connection_epoch:
                    quality_known = False
                    unknown_reason = unknown_reason or "flow_epoch_mismatch"
            except (TypeError, ValueError):
                quality_known = False
                unknown_reason = unknown_reason or "flow_epoch_mismatch"

        if (
            flow_ok
            and flow_checkpoint.get("segment_id") is not None
            and flow_checkpoint.get("segment_id") != provisional.segment_id
        ):
            quality_known = False
            unknown_reason = unknown_reason or "flow_segment_mismatch"

        status = provisional.status
        if not quality_known:
            status = STATUS_UNKNOWN
        elif status == STATUS_FULL and any(
            r in (REASON_FLOW_INTEGRITY_PARTIAL, REASON_CVD_RESET) for r in reasons
        ):
            status = STATUS_PARTIAL

        return ContinuityQuality.build(
            connection_epoch=provisional.connection_epoch,
            segment_id=provisional.segment_id,
            window_uid=provisional.window_uid,
            window_start_ms=provisional.window_start_ms,
            window_end_ms=provisional.window_end_ms,
            closed_at_ms=provisional.closed_at_ms,
            status=status,
            quality_known=quality_known,
            quality_reasons=reasons,
            warmup=provisional.warmup,
            partial=provisional.partial,
            gap=provisional.gap,
            coverage=provisional.coverage,
            flow_checkpoint=dict(flow_checkpoint) if flow_ok else None,
            source=provisional.source,
            no_gap=provisional.no_gap,
            open_incident_ids=provisional.open_incident_ids,
            critical_flow_windows=critical_windows,
            quality_unknown_reason=unknown_reason,
        )

    def _emit_closed_window(
        self,
        *,
        quality: ContinuityQuality,
        close_ms: int,
        open_ms: int,
        window_snapshot: List[Dict[str, Any]],
        enqueue_seq: int,
        flush_kind: Optional[str],
        blocking: bool,
        detected_at_mono_ns: Optional[int] = None,
        detected_at_clock_domain: Optional[str] = None,
    ) -> bool:
        self._last_window_quality = quality
        self._record_window_quality(quality)

        envelope = WindowEnvelope(
            window_uid=quality.window_uid,
            symbol=self.symbol,
            source=self.continuity_tracker.source,
            connection_epoch=quality.connection_epoch,
            segment_id=quality.segment_id,
            close_ms=close_ms,
            open_ms=open_ms,
            closed_at_ms=quality.closed_at_ms or close_ms,
            trades=tuple(window_snapshot),
            quality=quality,
            enqueue_seq=enqueue_seq,
            flush_kind=flush_kind,
            detected_at_mono_ns=detected_at_mono_ns,
            detected_at_clock_domain=detected_at_clock_domain,
        )

        if self.window_processor is not None:
            timeouts_before = int(
                getattr(self.window_processor, "queue_block_timeouts_total", 0)
            )
            accepted = self.window_processor.submit_window(
                self,
                envelope,
                blocking=blocking,
            )
            if accepted:
                if flush_kind == FLUSH_SHUTDOWN:
                    self._final_partial_submitted = True
                return True
            timeouts_after = int(
                getattr(self.window_processor, "queue_block_timeouts_total", 0)
            )
            drop_reason = (
                "WINDOW_QUEUE_BLOCK_TIMEOUT"
                if timeouts_after > timeouts_before
                else "QUEUE_FULL"
            )
            self._record_window_drop(envelope=envelope, reason=drop_reason)
            logging.warning(
                "⚠️ Janela descartada (%s): %s trades=%d",
                drop_reason,
                quality.window_uid,
                len(window_snapshot),
            )
            return False

        # Sem WindowProcessor (initialize falhou): processa o envelope já
        # carimbado, sem reclassificar qualidade.
        if flush_kind == FLUSH_SHUTDOWN:
            self._final_partial_submitted = True
        process_window_snapshot(self, envelope)
        return True

    async def _drain_async_closes(self) -> None:
        """Processa fechamentos assíncronos em ordem FIFO estrita, sem bloquear o event loop."""
        while self._async_close_queue:
            kind, job = self._async_close_queue[0]
            try:
                if kind == "BEGIN_SEGMENT":
                    seg_id, conn_epoch, at_ms = job
                    try:
                        self.flow_analyzer.begin_segment(
                            seg_id, conn_epoch, at_ms=at_ms
                        )
                    except Exception as seg_exc:
                        logging.debug("begin_segment diferido falhou: %s", seg_exc)
                elif kind == "WINDOW_CLOSE":
                    fence = job["fence"]
                    close_ms = job["close_ms"]
                    open_ms = job["open_ms"]
                    provisional: ContinuityQuality = job["provisional_quality"]
                    gap_flags = job["gap_flags"]
                    timeout_ms = job["coherence_timeout_ms"]
                    coherent = False
                    flow_cp: Optional[Dict[str, Any]] = None
                    try:
                        if self._is_cutoff_trade_buffer(self.trades_buffer):
                            coherent = await self.trades_buffer.wait_for_processed_async(
                                timeout_ms=timeout_ms,
                                fence=fence,
                            )
                        else:
                            coherent = True
                        flow_cp = self._capture_flow_checkpoint_at_cutoff(
                            close_ms=close_ms,
                            connection_epoch=provisional.connection_epoch,
                            segment_id=provisional.segment_id,
                            gap_flags=gap_flags,
                            coherent=coherent,
                            coherence_timeout_ms=timeout_ms,
                        )
                    finally:
                        if self._async_close_queue and self._async_close_queue[0][1] is job:
                            self._async_close_queue.popleft()
                        while (
                            self._async_close_queue
                            and self._async_close_queue[0][0] == "BEGIN_SEGMENT"
                        ):
                            _, seg_job = self._async_close_queue.popleft()
                            seg_id, conn_epoch, at_ms = seg_job
                            try:
                                self.flow_analyzer.begin_segment(
                                    seg_id, conn_epoch, at_ms=at_ms
                                )
                            except Exception as seg_exc:
                                logging.debug(
                                    "begin_segment diferido falhou: %s", seg_exc
                                )
                        if self._is_cutoff_trade_buffer(self.trades_buffer) and fence is not None:
                            self.trades_buffer.release_cutoff_fence(fence)

                    quality = self._finalize_provisional_quality(
                        provisional=provisional,
                        close_ms=close_ms,
                        flow_checkpoint=flow_cp,
                        coherent=coherent,
                    )
                    self._emit_closed_window(
                        quality=quality,
                        close_ms=close_ms,
                        open_ms=open_ms,
                        window_snapshot=job["window_snapshot"],
                        enqueue_seq=job["enqueue_seq"],
                        flush_kind=job["flush_kind"],
                        blocking=job["blocking"],
                        detected_at_mono_ns=job.get("detected_at_mono_ns"),
                        detected_at_clock_domain=job.get("detected_at_clock_domain"),
                    )
            except Exception as close_exc:
                logging.error(
                    "Falha no fechamento assíncrono de janela: %s",
                    close_exc,
                    exc_info=True,
                )
            finally:
                if self._async_close_queue and self._async_close_queue[0][1] is job:
                    self._async_close_queue.popleft()

    async def wait_for_pending_window_closes(
        self,
        timeout_s: Optional[float] = None,
    ) -> bool:
        """Aguarda a conclusão de todos os fechamentos assíncronos de janela pendentes."""
        task = self._async_close_task
        if task is None or task.done():
            return not self._async_close_queue
        if timeout_s is None:
            timeout_ms = float(
                getattr(config, "FLOW_CHECKPOINT_SYNC_TIMEOUT_MS", 15000.0)
            )
            timeout_s = max(5.0, timeout_ms / 1000.0 + 5.0)
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=timeout_s)
            return not self._async_close_queue
        except asyncio.TimeoutError:
            logging.warning(
                "Timeout aguardando fechamentos assíncronos pendentes (pending=%d)",
                len(self._async_close_queue),
            )
            return False

    def _update_warmup_mirror(self) -> None:
        try:
            _tracker_snap = self.continuity_tracker.snapshot()
            self.warmup_windows_remaining = int(
                _tracker_snap.get("warmup_remaining", 0)
            )
            self.warming_up = self.warmup_windows_remaining > 0
        except Exception:
            pass

    def _process_window(
        self,
        flush_kind: Optional[str] = None,
        blocking: bool = False,
    ) -> Optional[bool]:
        """Carimba a janela no close e a enfileira imutável.

        Quando chamado no event loop do ``AsyncTradeBuffer`` com tasks in-flight
        (ou lote grande pendente), fixa a barreira de cutoff e os metadados de
        época/segmento/warmup na fronteira e conclui o checkpoint via ``await``
        sem bloquear o WebSocket nem o event loop.
        """
        fence = self._pending_boundary_fence
        self._pending_boundary_fence = None

        if not self.window_data:
            if fence is not None and self._is_cutoff_trade_buffer(self.trades_buffer):
                self.trades_buffer.release_cutoff_fence(fence)
            return None

        window_snapshot = [
            dict(trade) for trade in self.window_data if isinstance(trade, dict)
        ]
        close_ms = self.window_end_ms
        if close_ms is None:
            last_ts = max(
                (int(t.get("T", 0)) for t in window_snapshot if t.get("T")),
                default=0,
            )
            close_ms = self._next_boundary_ms(last_ts) if last_ts else 0
        close_ms = int(close_ms)
        open_ms = close_ms - self.window_ms
        # F-9 / A1: instante monotônico exato + domínio do processo na detecção do close
        from orderbook_core.l2_runtime import get_process_monotonic_clock_domain

        detected_at_mono_ns = time.monotonic_ns()
        detected_at_clock_domain = get_process_monotonic_clock_domain()

        # A janela sai do buffer corrente imediatamente após virar snapshot.
        self.window_data = []
        self.window_end_ms = None

        is_real_buffer = self._is_cutoff_trade_buffer(self.trades_buffer)
        if fence is None and is_real_buffer:
            fence = self.trades_buffer.open_cutoff_fence()

        _coherence_timeout_ms = float(
            getattr(config, "FLOW_CHECKPOINT_SYNC_TIMEOUT_MS", 15000.0)
        )
        on_worker_loop = (
            is_real_buffer
            and self.trades_buffer._running_on_worker_loop(
                self.trades_buffer._processing_task
            )
        )

        if on_worker_loop:
            sync_res: Optional[bool] = None
            if not self._has_pending_async_closes() and fence is not None:
                deadline = time.monotonic() + max(0.0, _coherence_timeout_ms) / 1000.0
                sync_res = self.trades_buffer.try_drain_cutoff_sync(
                    target=fence.cutoff_seq,
                    max_items=64,
                    deadline=deadline,
                    baseline_shutdown_drops=fence.baseline_shutdown_drops,
                    spawn_awaitable=True,
                )

            if sync_res is not None:
                try:
                    gap_flags = self.continuity_tracker.flow_gap_flags(
                        close_ms=close_ms
                    )
                    flow_checkpoint = self._capture_flow_checkpoint_at_cutoff(
                        close_ms=close_ms,
                        connection_epoch=self.continuity_tracker.connection_epoch,
                        segment_id=self.continuity_tracker.segment_id,
                        gap_flags=gap_flags,
                        coherent=bool(sync_res),
                        coherence_timeout_ms=_coherence_timeout_ms,
                    )
                finally:
                    if fence is not None:
                        self.trades_buffer.release_cutoff_fence(fence)

                quality = self.continuity_tracker.stamp_close(
                    open_ms=open_ms,
                    close_ms=close_ms,
                    trades=window_snapshot,
                    flow_checkpoint=flow_checkpoint,
                    flush_kind=flush_kind,
                )
                self._update_warmup_mirror()
                with self._enqueue_lock:
                    self._enqueue_seq += 1
                    enqueue_seq = self._enqueue_seq
                return self._emit_closed_window(
                    quality=quality,
                    close_ms=close_ms,
                    open_ms=open_ms,
                    window_snapshot=window_snapshot,
                    enqueue_seq=enqueue_seq,
                    flush_kind=flush_kind,
                    blocking=blocking,
                    detected_at_mono_ns=detected_at_mono_ns,
                    detected_at_clock_domain=detected_at_clock_domain,
                )

            # Caminho assíncrono não bloqueante: congela continuidade na borda
            # e aguarda o cutoff via coroutine FIFO no event loop ativo.
            gap_flags = self.continuity_tracker.flow_gap_flags(close_ms=close_ms)
            provisional_quality = self._stamp_boundary_provisional(
                open_ms=open_ms,
                close_ms=close_ms,
                trades=window_snapshot,
                gap_flags=gap_flags,
                flush_kind=flush_kind,
            )
            self._update_warmup_mirror()
            with self._enqueue_lock:
                self._enqueue_seq += 1
                enqueue_seq = self._enqueue_seq

            self._async_close_queue.append(
                (
                    "WINDOW_CLOSE",
                    {
                        "close_ms": close_ms,
                        "open_ms": open_ms,
                        "window_snapshot": window_snapshot,
                        "gap_flags": gap_flags,
                        "provisional_quality": provisional_quality,
                        "flush_kind": flush_kind,
                        "blocking": blocking,
                        "enqueue_seq": enqueue_seq,
                        "fence": fence,
                        "coherence_timeout_ms": _coherence_timeout_ms,
                        "detected_at_mono_ns": detected_at_mono_ns,
                        "detected_at_clock_domain": detected_at_clock_domain,
                    },
                )
            )
            if self._async_close_task is None or self._async_close_task.done():
                self._async_close_task = asyncio.create_task(
                    self._drain_async_closes()
                )
            return None

        # Caminho fora do event loop do worker (ex.: replay em to_thread, testes síncronos)
        flow_checkpoint = None
        try:
            _coherent = True
            _wait_processed = getattr(
                self.trades_buffer, "wait_for_processed", None
            )
            if callable(_wait_processed):
                if is_real_buffer and fence is not None:
                    _coherent = bool(
                        self.trades_buffer.wait_for_processed(
                            timeout_ms=_coherence_timeout_ms,
                            fence=fence,
                        )
                    )
                else:
                    _coherent = bool(
                        _wait_processed(timeout_ms=_coherence_timeout_ms)
                    )
            gap_flags = self.continuity_tracker.flow_gap_flags(close_ms=close_ms)
            flow_checkpoint = self._capture_flow_checkpoint_at_cutoff(
                close_ms=close_ms,
                connection_epoch=self.continuity_tracker.connection_epoch,
                segment_id=self.continuity_tracker.segment_id,
                gap_flags=gap_flags,
                coherent=_coherent,
                coherence_timeout_ms=_coherence_timeout_ms,
            )
        except Exception as exc:
            logging.warning("Falha ao capturar checkpoint de fluxo: %s", exc)
        finally:
            if is_real_buffer and fence is not None:
                self.trades_buffer.release_cutoff_fence(fence)

        quality = self.continuity_tracker.stamp_close(
            open_ms=open_ms,
            close_ms=close_ms,
            trades=window_snapshot,
            flow_checkpoint=flow_checkpoint,
            flush_kind=flush_kind,
        )
        self._update_warmup_mirror()
        with self._enqueue_lock:
            self._enqueue_seq += 1
            enqueue_seq = self._enqueue_seq
        return self._emit_closed_window(
            quality=quality,
            close_ms=close_ms,
            open_ms=open_ms,
            window_snapshot=window_snapshot,
            enqueue_seq=enqueue_seq,
            flush_kind=flush_kind,
            blocking=blocking,
            detected_at_mono_ns=detected_at_mono_ns,
            detected_at_clock_domain=detected_at_clock_domain,
        )

    def _process_signals(
        self,
        signals,
        pipeline,
        flow_metrics,
        historical_profile,
        macro_context,
        ob_event,
        enriched,
        close_ms,
        total_buy_volume,
        total_sell_volume,
        valid_window_data,
        cancel_event: Optional[threading.Event] = None,
        continuity_quality: Optional[Any] = None,
        orderbook_freshness: Optional[Dict[str, Any]] = None,
    ):
        return process_signals(
            self,
            signals,
            pipeline,
            flow_metrics,
            historical_profile,
            macro_context,
            ob_event,
            enriched,
            close_ms,
            total_buy_volume,
            total_sell_volume,
            valid_window_data,
            cancel_event=cancel_event,
            continuity_quality=continuity_quality,
            orderbook_freshness=orderbook_freshness,
        )

    def _setup_ai(self) -> None:
        """Carrega o runner de IA sob demanda para evitar imports circulares."""
        if self.ai_runner is None:
            from .ai.ai_runner import AIRunner

            self.ai_runner = AIRunner.create()
            logging.info("AIRunner inicializado via factory")

    def _initialize_ai_async(self) -> None:
        """Inicializa a IA em background thread via ai_runner."""
        # Gate antes de qualquer setup/analyzer/thread. Default False.
        if not bool(getattr(config, "AI_ENABLED", False)):
            logging.info("AI desabilitada (AI_ENABLED=false); setup ignorado.")
            return
        self._setup_ai()
        from .ai.ai_runner import initialize_ai_async
        initialize_ai_async(self)

    def _run_ai_analysis_threaded(self, event_data: Dict[str, Any]) -> None:
        """Executa análise da IA em thread separada via ai_runner."""
        # Defesa no ponto de execução, sem log por trade.
        if not bool(getattr(config, "AI_ENABLED", False)):
            return
        self._setup_ai()
        from .ai.ai_runner import run_ai_analysis_threaded
        run_ai_analysis_threaded(self, event_data)

    # ========================================
    # LÓGICA DE IA (usa _run_ai_analysis_threaded)
    # ========================================
    def _is_important_event_for_ai(self, event_data: Dict[str, Any]) -> bool:
        tipo = (event_data.get("tipo_evento") or "").upper()
        resultado = (event_data.get("resultado_da_batalha") or "").upper()
        severity = (event_data.get("severity") or "").upper()
        
        if tipo in ("ABSORÇÃO", "ABSORCAO", "EXAUSTÃO", "EXAUSTAO"):
            return True
        
        if tipo == "ZONA" or "zone_context" in event_data:
            return True
        
        if tipo == "ORDERBOOK":
            crit = event_data.get("critical_flags", {}) or {}
            if crit.get("is_critical") or severity == "CRITICAL":
                return True
        
        if tipo == "ALERTA":
            alert_type = resultado
            important_alerts = {
                "SUPPLY_EXHAUSTION",
                "DEMAND_EXHAUSTION",
                "LIQUIDITY_BREAK",
                "VOLATILITY_EXPANSION",
                "VOLATILITY_SQUEEZE",
            }
            if alert_type in important_alerts:
                return True
        
        if tipo == "ANALYSIS_TRIGGER":
            now = time.time()
            if now - self._last_ai_analysis_ts < self._ai_min_interval_sec:
                return False
            # Além do intervalo mínimo, exigir pelo menos uma condição relevante
            flow = event_data.get("fluxo_continuo", {}) or {}
            ob = event_data.get("orderbook_data", {}) or {}
            sr = event_data.get("zone_context", {}) or {}
            volume_ratio = float(flow.get("volume_ratio", 0) or 0)
            cur_abs = (
                flow.get("absorption_analysis", {}).get("current_absorption", {}) or {}
            )
            if isinstance(cur_abs, dict) and cur_abs.get("usable_for_decision") is False:
                absorption_score = 0.0
            else:
                absorption_score = abs(float(cur_abs.get("index", 0) or 0 if isinstance(cur_abs, dict) else 0))
            whale_activity = abs(float(flow.get("whale_delta", 0) or 0)) > 0.5
            near_sr = bool(sr) or bool(event_data.get("near_level"))
            ob_imbalance = abs(float(ob.get("imbalance", 0) or 0)) > 0.7
            if any([
                volume_ratio > 1.5,
                absorption_score > 0.6,
                whale_activity,
                near_sr,
                ob_imbalance,
            ]):
                return True
            logging.debug(
                "ANALYSIS_TRIGGER skipped: no relevant condition "
                "(vol_r=%.2f, abs=%.2f, whale=%s, sr=%s, ob_imb=%s)",
                volume_ratio, absorption_score, whale_activity, near_sr, ob_imbalance,
            )
            return False
        
        return False
    
    def _handle_signal_event(self, event_data: Dict[str, Any]) -> None:
        if not self.ai_analyzer or not self.ai_test_passed:
            return
        
        if not self._is_important_event_for_ai(event_data):
            return
        
        severity = (event_data.get("severity") or "").upper()
        tipo = (event_data.get("tipo_evento") or "").upper()
        is_critical = (
            severity in ("CRITICAL", "HIGH")
            or tipo in ("ABSORÇÃO", "ABSORCAO", "ZONA")
        )
        
        now = time.time()
        
        if (
            not is_critical
            and now - self._last_ai_analysis_ts < self._ai_min_interval_sec
        ):
            logging.debug("⏱️ IA em cooldown, pulando evento não-crítico")
            return
        
        # Integração com RegimeBasedRules
        regime_analysis = event_data.get("ai_payload", {}).get("regime_analysis", {})
        if regime_analysis:
            try:
                from market_analysis.regime_rules import RegimeBasedRules
                regime_rules = RegimeBasedRules()
                
                # Verificar se deve operar baseado no regime.
                signal_side = infer_signal_side(
                    event_type=event_data.get("tipo_evento"),
                    battle_result=event_data.get("resultado_da_batalha"),
                    explicit_side=event_data.get("side", event_data.get("absorption_side")),
                )
                signal_direction = "long" if signal_side == "LONG" else ("short" if signal_side == "SHORT" else "neutral")
                signal_confidence = get_directional_confidence(
                    event_data.get("historical_confidence", {}),
                    signal_direction,
                    default_fallback=0.5,
                )
                
                should_trade, reason = regime_rules.should_trade(
                    regime_analysis=regime_analysis,
                    signal_direction=signal_direction,
                    signal_confidence=signal_confidence
                )
                
                if not should_trade:
                    logging.info(f"Trade bloqueado pelo regime: {reason}")
                    return
                
                # Log do regime
                logging.info(regime_rules.format_regime_summary(regime_analysis))
                
            except Exception as e:
                logging.error(f"Erro ao aplicar regras de regime: {e}")
        
        self._last_ai_analysis_ts = now
        self._run_ai_analysis_threaded(event_data.copy())

    def _handle_zone_touch_event(self, event_data: Dict[str, Any]) -> None:
        if not self.ai_analyzer or not self.ai_test_passed:
            return

        now = time.time()
        time_since_last = now - self._last_ai_analysis_ts

        if time_since_last < self._ai_min_interval_sec:
            logging.info(
                f"🎯 BYPASS DE COOLDOWN: Toque em zona processado "
                f"após apenas {time_since_last:.1f}s"
            )

        self._last_ai_analysis_ts = now
        self._run_ai_analysis_threaded(event_data.copy())

    # ========================================
    # PROCESSAMENTO DE VP FEATURES
    # ========================================
    def _process_vp_features(
        self,
        historical_profile: Dict[str, Any],
        preco_atual: float,
    ) -> Dict[str, Any]:
        try:
            if not preco_atual or preco_atual <= 0:
                return {"status": "no_data"}

            vp_daily = historical_profile.get("daily", {})
            hvns = vp_daily.get("hvns", [])
            lvns = vp_daily.get("lvns", [])
            sp = vp_daily.get("single_prints", [])
            poc = vp_daily.get("poc", 0)

            if not poc or (not hvns and not lvns):
                return {"status": "no_data"}

            dist_to_poc = preco_atual - poc

            nearest_hvn = (
                min(hvns, key=lambda x: abs(x - preco_atual)) if hvns else None
            )
            nearest_lvn = (
                min(lvns, key=lambda x: abs(x - preco_atual)) if lvns else None
            )

            dist_hvn = (preco_atual - nearest_hvn) if nearest_hvn else None
            dist_lvn = (preco_atual - nearest_lvn) if nearest_lvn else None

            faixa_lim = preco_atual * 0.005

            hvn_near = sum(
                1 for h in hvns if abs(h - preco_atual) <= faixa_lim
            )
            lvn_near = sum(
                1 for l in lvns if abs(l - preco_atual) <= faixa_lim
            )

            in_single = any(
                abs(px - preco_atual) <= faixa_lim for px in sp
            )

            return {
                "status": "ok",
                "distance_to_poc": round(dist_to_poc, 2),
                "nearest_hvn": nearest_hvn,
                "dist_to_nearest_hvn": (
                    round(dist_hvn, 2) if dist_hvn is not None else None
                ),
                "nearest_lvn": nearest_lvn,
                "dist_to_nearest_lvn": (
                    round(dist_lvn, 2) if dist_lvn is not None else None
                ),
                "hvns_within_0_5pct": hvn_near,
                "lvns_within_0_5pct": lvn_near,
                "in_single_print_zone": in_single,
            }

        except Exception as e:
            logging.error(f"Erro ao gerar vp_features: {e}")
            return {"status": "error"}

    # ========================================
    # LOG DE EVENTOS
    # ========================================
    def _format_memory_timestamp_ny(self, e: Dict[str, Any]) -> str:
        """
         Converte o timestamp de um evento da memória para horário de New York (string).

          Preferência:
          1) epoch_ms (ou metadata.timestamp_unix_ms)
          2) timestamp_ny
          3) timestamp_utc
          4) timestamp bruto (removendo 'Z' se existir)
          """
        epoch_ms = e.get("epoch_ms") or (e.get("metadata") or {}).get("timestamp_unix_ms")
        if epoch_ms is not None:
            try:
                epoch_ms_int = int(epoch_ms)
                dt_utc = datetime.fromtimestamp(epoch_ms_int / 1000, tz=timezone.utc)
                dt_ny = dt_utc.astimezone(self.ny_tz)
                return dt_ny.strftime("%Y-%m-%d %H:%M:%S NY")
            except Exception:
                pass

        ts_candidates = [
            e.get("timestamp_ny"),
            e.get("timestamp_utc"),
            e.get("timestamp"),
        ]
        for ts in ts_candidates:
            if not ts:
                continue
            raw = str(ts)
            try:
                if raw.endswith("Z"):
                    raw = raw[:-1] + "+00:00"
                dt = datetime.fromisoformat(raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                dt_ny = dt.astimezone(self.ny_tz)
                return dt_ny.strftime("%Y-%m-%d %H:%M:%S NY")
            except Exception:
                continue

        raw = str(e.get("timestamp", "N/A"))
        if raw.endswith("Z"):
            raw = raw[:-1]
        return raw

    def _log_event(self, event: Dict[str, Any]) -> None:
        ts_ny = event.get("timestamp_ny")

        if ts_ny:
            try:
                ny_time = datetime.fromisoformat(
                    ts_ny.replace("Z", "+00:00")
                ).astimezone(self.ny_tz)
            except Exception:
                ny_time = datetime.now(self.ny_tz)
        else:
            ny_time = datetime.now(self.ny_tz)

        resultado = event.get("resultado_da_batalha", "N/A").upper()
        tipo = event.get("tipo_evento", "EVENTO")
        descricao = event.get("descricao", "")
        conf = event.get("historical_confidence", {})

        print(
            f"\n🎯 {tipo}: {resultado} DETECTADO - "
            f"{ny_time.strftime('%H:%M:%S')} NY"
        )
        print(f" Símbolo: {self.symbol} | Janela #{self.window_count}")
        print(f" 📝 {descricao}")

        if conf:
            print(
                f" 📊 Probabilidades -> "
                f"Long={conf.get('long_prob')} | "
                f"Short={conf.get('short_prob')} | "
                f"Neutro={conf.get('neutral_prob')}"
            )

        ultimos = [
            e
            for e in obter_memoria_eventos(n=4)
            if e.get("tipo_evento") != "OrderBook"
        ]

        if ultimos:
            print(" 🕒 Últimos sinais:")
            for e in ultimos:
                delta_fmt = format_delta(e.get("delta", 0))
                vol_fmt = format_large_number(e.get("volume_total", 0))
                ts_display = self._format_memory_timestamp_ny(e)
                print(
                    f"  - {ts_display} | "
                    f"{e.get('tipo_evento', 'N/A')} "
                    f"{e.get('resultado_da_batalha', 'N/A')} "
                    f"(Δ={delta_fmt}, Vol={vol_fmt})"
                )

    # ========================================
    # ENRIQUECIMENTO DE SINAL
    # ========================================
    def _enrich_signal(
        self,
        signal: Dict[str, Any],
        derivatives_context: Dict[str, Any],
        flow_metrics: Dict[str, Any],
        total_buy_volume: float,
        total_sell_volume: float,
        macro_context: Dict[str, Any],
        close_ms: int,
        ml_payload: Dict[str, Any],
        enriched_snapshot: Dict[str, Any],
        contextual_snapshot: Dict[str, Any],
        ob_event: Dict[str, Any],
        valid_window_data: List[Dict[str, Any]],
        support_resistance: Dict[str, Any],
        defense_zones_data: Dict[str, Any],
        cancel_event: Optional[threading.Event] = None,
    ) -> None:
        """Enriquece sinal com dados adicionais e gera evento institucional."""
        if cancel_event is not None and cancel_event.is_set():
            logging.warning(
                f"[SignalEnricher] Janela expirada/cancelada antes de publicar sinal: {signal.get('tipo_evento')}. Descartando publicação."
            )
            return

        # ====== Gate de continuidade/qualidade e freshness do orderbook (fail-closed) ======
        # Nenhum sinal operacional normal é publicado quando a janela não é
        # elegível (seja por continuidade de trades ou por orderbook stale/inválido).
        # A continuidade dos trades permanece preservada no bloco `continuity`.
        continuity = ContinuityQuality.from_dict(signal.get("continuity"))
        signal["continuity"] = continuity.to_dict()
        ob_freshness: Optional[Dict[str, Any]] = None
        if isinstance(signal.get("orderbook_freshness"), dict):
            ob_freshness = dict(signal["orderbook_freshness"])
        elif isinstance(ob_event, dict):
            if isinstance(ob_event.get("orderbook_freshness"), dict):
                ob_freshness = dict(ob_event["orderbook_freshness"])
            elif "fresh_for_decision" in ob_event:
                ob_freshness = {
                    "consumed": True,
                    "source": ob_event.get("source"),
                    "age_at_consume_ms": ob_event.get("age_at_consume_ms"),
                    "fresh_for_decision": bool(ob_event.get("fresh_for_decision")),
                    "stale_reason": ob_event.get("stale_reason"),
                }
        if ob_freshness is not None:
            signal["orderbook_freshness"] = ob_freshness
        ob_fresh_ok = (
            True
            if ob_freshness is None
            else bool(ob_freshness.get("fresh_for_decision", False))
        )

        # `flow_data_quality` é derivado apenas da continuidade do fluxo de trades.
        if continuity.status == "UNKNOWN":
            flow_data_quality = None
        elif continuity.decision_eligible:
            flow_data_quality = "complete"
        else:
            flow_data_quality = "incomplete"
        signal["flow_data_quality"] = flow_data_quality
        effective_eligible = bool(continuity.decision_eligible) and ob_fresh_ok
        signal["decision_eligible"] = effective_eligible
        accepting_new = bool(getattr(self, "accepting_new_signals", True))
        if not effective_eligible or not accepting_new:
            signal["publish_disposition"] = "AUDIT_ONLY"
            gate_reasons: List[str] = []
            if not accepting_new:
                gate_reasons.append("ACCEPTING_NEW_SIGNALS_FALSE")
            if not continuity.decision_eligible:
                gate_reasons.append(
                    ",".join(continuity.quality_reasons) or "QUALITY_UNKNOWN"
                )
            if not ob_fresh_ok:
                ob_reason = str(
                    (ob_freshness or {}).get("stale_reason") or "ORDERBOOK_NOT_FRESH"
                )
                gate_reasons.append(f"ORDERBOOK_STALE:{ob_reason}")
            gate_reason = ",".join(gate_reasons) or "QUALITY_UNKNOWN"
            signal["gate_reason"] = gate_reason
            audit_event = {
                "tipo_evento": "SIGNAL_AUDIT_ONLY",
                "symbol": getattr(self, "symbol", "UNKNOWN"),
                "epoch_ms": close_ms,
                "window_uid": signal.get("window_uid"),
                "signal_type": signal.get("tipo_evento"),
                "resultado_da_batalha": signal.get("resultado_da_batalha"),
                "direcao": signal.get("direcao"),
                "gate_reason": gate_reason,
                "publish_disposition": "AUDIT_ONLY",
                "decision_eligible": False,
                "flow_data_quality": flow_data_quality,
                "continuity": continuity.to_dict(),
            }
            if ob_freshness is not None:
                audit_event["orderbook_freshness"] = dict(ob_freshness)
            try:
                saver = getattr(self, "event_saver", None)
                if saver is not None:
                    saver.save_event(audit_event)
            except Exception as audit_exc:
                logging.warning(
                    "Falha ao persistir sinal audit-only: %s", audit_exc
                )
            try:
                self.event_bus.publish("signal_audit", audit_event)
            except Exception as audit_pub_exc:
                logging.warning(
                    "Falha ao publicar sinal audit-only: %s", audit_pub_exc
                )
            logging.info(
                "event=signal_blocked_quality symbol=%s close_ms=%d type=%s "
                "status=%s reasons=%s gate_reason=%s",
                getattr(self, "symbol", "UNKNOWN"),
                close_ms,
                signal.get("tipo_evento"),
                continuity.status,
                ",".join(continuity.quality_reasons),
                gate_reason,
            )
            return

        signal.setdefault("janela_numero", self.window_count)

        if "epoch_ms" not in signal:
            signal["epoch_ms"] = close_ms

        dt_utc = self.time_manager.from_timestamp_ms(close_ms, tz=self.time_manager.tz_utc)
        dt_ny = self.time_manager.from_timestamp_ms(close_ms, tz=self.ny_tz)

        # Normaliza timestamps para evitar correções automáticas do DataValidator
        # (ele adiciona 'Z' quando o campo 'timestamp' não tem timezone explícito).
        ts_utc = signal.get("timestamp_utc")
        if not isinstance(ts_utc, str) or not ts_utc.strip():
            signal["timestamp_utc"] = dt_utc.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        else:
            ts_utc_clean = ts_utc.strip()
            if ts_utc_clean.endswith("+00:00"):
                signal["timestamp_utc"] = ts_utc_clean.replace("+00:00", "Z")
            else:
                has_tz = ts_utc_clean.endswith("Z") or ("+" in ts_utc_clean[-6:] or "-" in ts_utc_clean[-6:])
                if not has_tz:
                    signal["timestamp_utc"] = dt_utc.isoformat(timespec="milliseconds").replace("+00:00", "Z")

        ts_local = signal.get("timestamp")
        if not isinstance(ts_local, str) or not ts_local.strip():
            signal["timestamp"] = dt_ny.isoformat(sep=" ", timespec="seconds")
        else:
            ts_local_clean = ts_local.strip()
            if ts_local_clean.endswith("+00:00") or "+00:00" in ts_local_clean:
                signal["timestamp"] = ts_local_clean.replace("+00:00", "Z")
            else:
                has_tz = ts_local_clean.endswith("Z") or ("+" in ts_local_clean[-6:] or "-" in ts_local_clean[-6:])
                if not has_tz:
                    signal["timestamp"] = dt_ny.isoformat(sep=" ", timespec="seconds")

        validated_signal = validator.validate_and_clean(signal)
        if not validated_signal:
            logging.warning(
                f"Evento {signal.get('tipo_evento')} / "
                f"{signal.get('resultado_da_batalha')} descartado pela validação."
            )
            return

        signal.update(validated_signal)

        if "derivatives" not in signal:
            signal["derivatives"] = derivatives_context

        should_validate_flow = (
            self.window_count % 10 == 0
            or self.orderbook_fetch_failures > 0
            or len(valid_window_data) < 5
        )

        if "fluxo_continuo" not in signal and flow_metrics:
            flow_valid = True
            if should_validate_flow:
                flow_valid = self._validate_flow_metrics(
                    flow_metrics, valid_window_data
                )
                if not flow_valid:
                    signal["flow_data_quality"] = "incomplete"
            signal["fluxo_continuo"] = flow_metrics
            # liquidity_heatmap já está dentro de fluxo_continuo — não duplicar na raiz

        if (
            signal.get("volume_compra", 0) == 0
            and signal.get("volume_venda", 0) == 0
        ):
            signal["volume_compra"] = total_buy_volume
            signal["volume_venda"] = total_sell_volume

        try:
            if "market_context" not in signal:
                signal["market_context"] = macro_context.get(
                    "market_context", {}
                )
            if "market_environment" not in signal:
                signal["market_environment"] = macro_context.get(
                    "market_environment", {}
                )
            if "external_markets" not in signal:
                signal["external_markets"] = macro_context.get(
                    "external", {}
                )
        except Exception:
            pass

        signal.setdefault("features_window_id", str(close_ms))
        signal["ml_features"] = ml_payload
        # Deduplica snapshots: remove chaves já presentes no signal root
        # (flow_metrics já está em fluxo_continuo, historical_vp/multi_tf/derivatives/
        #  market_context/market_environment/orderbook_data já estão no signal root)
        _enrich_dedup_keys = {
            "flow_metrics", "historical_vp", "orderbook_data",
            "multi_tf", "derivatives", "market_context", "market_environment",
        }
        _ctx_filtered = {
            k: v for k, v in contextual_snapshot.items() if k not in _enrich_dedup_keys
        }
        signal["contextual_snapshot"] = _ctx_filtered
        # enriched_snapshot é idêntico ao contextual_snapshot após dedup —
        # usar mesma referência para economizar ~5KB por evento
        signal["enriched_snapshot"] = _ctx_filtered

        if support_resistance:
            signal["support_resistance"] = support_resistance
        if defense_zones_data:
            signal["defense_zones"] = defense_zones_data

        EnhancedMarketBot._enrich_orderbook_metrics(signal, ob_event)

        # F-7: promoção única por (window_uid/close_ms, sync_epoch, invalidation_rev).
        # Se houver invalidação antes da publicação, NÃO relê um estado elegível novo:
        # promove o envelope fail-closed L2_WINDOW_INVALIDATED e remove métricas L2 já propagadas.
        import copy as _l2_copy

        _l2_window_key = signal.get("window_uid") or f"close:{int(close_ms)}"
        _l2_cache_lock = getattr(self, "_window_l2_cache_lock", None)
        if _l2_cache_lock is None:
            _l2_cache_lock = threading.RLock()
            self._window_l2_cache_lock = _l2_cache_lock
        _l2_svc_for_cache = getattr(self, "l2_service", None)
        _l2_invalidated_for_window: Optional[Dict[str, Any]] = None
        _cached_l2: Optional[Dict[str, Any]] = None

        with _l2_cache_lock:
            _inv_map = getattr(self, "_invalidated_l2_window_keys", None)
            if isinstance(_inv_map, dict) and _l2_window_key in _inv_map:
                _l2_invalidated_for_window = _l2_copy.deepcopy(_inv_map[_l2_window_key])
            else:
                _win_l2_cache = getattr(self, "_window_l2_snapshot_cache", None)
                if _l2_svc_for_cache is not None and hasattr(_l2_svc_for_cache, "get_guard_token"):
                    _cur_epoch, _cur_rev, _cur_sync = _l2_svc_for_cache.get_guard_token()
                    _cache_epoch = getattr(self, "_window_l2_cache_epoch", None)
                    _cache_rev = getattr(self, "_window_l2_cache_rev", None)
                    if (
                        not _cur_sync
                        or (_cache_epoch is not None and _cache_epoch != _cur_epoch)
                        or (_cache_rev is not None and _cache_rev != _cur_rev)
                    ):
                        self.clear_window_l2_snapshot_cache()
                        if _cache_epoch is not None or _cache_rev is not None:
                            from orderbook_core.l2_runtime import build_window_invalidated_l2_payload

                            _l2_invalidated_for_window = build_window_invalidated_l2_payload(
                                getattr(self, "symbol", "UNKNOWN"),
                                close_ms=close_ms,
                                window_uid=signal.get("window_uid"),
                                sync_epoch=_cur_epoch,
                                invalidation_rev=_cur_rev,
                            )
                            if not isinstance(_inv_map, dict):
                                _inv_map = {}
                                self._invalidated_l2_window_keys = _inv_map
                            _inv_map[_l2_window_key] = _l2_copy.deepcopy(_l2_invalidated_for_window)
                            while len(_inv_map) > 32:
                                _inv_map.pop(next(iter(_inv_map)))
                if _l2_invalidated_for_window is None and isinstance(_win_l2_cache, dict):
                    _cur_key = (
                        (_l2_window_key, _l2_svc_for_cache.sync_manager.sync_epoch, _l2_svc_for_cache.invalidation_rev)
                        if (_l2_svc_for_cache is not None and hasattr(_l2_svc_for_cache, "invalidation_rev"))
                        else None
                    )
                    if _cur_key is not None and _cur_key in _win_l2_cache:
                        _cached_l2 = _l2_copy.deepcopy(_win_l2_cache[_cur_key])
                    elif close_ms is not None and int(close_ms) in _win_l2_cache:
                        _cached_l2 = _l2_copy.deepcopy(_win_l2_cache[int(close_ms)])

        if _l2_invalidated_for_window is not None:
            from orderbook_core.l2_runtime import scrub_l2_from_window_containers

            scrub_l2_from_window_containers(
                signal=signal,
                flow_metrics=flow_metrics if isinstance(flow_metrics, dict) else None,
                macro_context=macro_context if isinstance(macro_context, dict) else None,
                invalidated_payload=_l2_invalidated_for_window,
            )
            _l2_payload = None
        else:
            _l2_payload = (
                signal.get("l2_microstructure")
                or macro_context.get("l2_microstructure")
                or (flow_metrics.get("l2_microstructure") if isinstance(flow_metrics, dict) else None)
                or _cached_l2
            )
            # F-7: mesmo se o cache tiver sido limpo por callback + resync rápido antes de
            # _enrich_signal entrar, não reutiliza payload de época/revisão anterior.
            if (
                _l2_svc_for_cache is not None
                and isinstance(_l2_payload, dict)
                and hasattr(_l2_svc_for_cache, "get_guard_token")
            ):
                _pe_epoch = _l2_payload.get("sync_epoch")
                _pe_rev = _l2_payload.get("invalidation_rev")
                _ne_epoch, _ne_rev, _ne_sync = _l2_svc_for_cache.get_guard_token()
                if (
                    not _ne_sync
                    or (_pe_epoch is not None and _pe_epoch != _ne_epoch)
                    or (_pe_rev is not None and _pe_rev != _ne_rev)
                ):
                    from orderbook_core.l2_runtime import (
                        build_window_invalidated_l2_payload,
                        scrub_l2_from_window_containers,
                    )

                    _l2_invalidated_for_window = build_window_invalidated_l2_payload(
                        getattr(self, "symbol", "UNKNOWN"),
                        close_ms=close_ms,
                        window_uid=signal.get("window_uid"),
                        sync_epoch=_ne_epoch,
                        invalidation_rev=_ne_rev,
                        decision_delay_ms=_l2_payload.get("decision_delay_ms"),
                    )
                    with _l2_cache_lock:
                        _inv_map_e = getattr(self, "_invalidated_l2_window_keys", None)
                        if not isinstance(_inv_map_e, dict):
                            _inv_map_e = {}
                            self._invalidated_l2_window_keys = _inv_map_e
                        _inv_map_e[_l2_window_key] = _l2_copy.deepcopy(_l2_invalidated_for_window)
                        while len(_inv_map_e) > 32:
                            _inv_map_e.pop(next(iter(_inv_map_e)))
                        self.clear_window_l2_snapshot_cache()
                    scrub_l2_from_window_containers(
                        signal=signal,
                        flow_metrics=flow_metrics if isinstance(flow_metrics, dict) else None,
                        macro_context=macro_context if isinstance(macro_context, dict) else None,
                        invalidated_payload=_l2_invalidated_for_window,
                    )
                    _l2_payload = None
        # A1: _enrich_signal NUNCA relê L2 ativo sem o relógio decisório da janela.
        # Quando l2_service está desativado (None), apenas registra diagnóstico DISABLED.
        if _l2_invalidated_for_window is None and _l2_payload is None:
            signal.pop("l2_microstructure", None)
            signal["l2_decision_eligible"] = False
            if _l2_svc_for_cache is None and not isinstance(signal.get("l2_experimental"), dict):
                from orderbook_core.l2_contract import segregate_l2_diagnostic
                from orderbook_core.l2_runtime import build_disabled_l2_payload

                _dis_seg = segregate_l2_diagnostic(
                    build_disabled_l2_payload(
                        getattr(self, "symbol", "UNKNOWN"),
                        now_ms=close_ms,
                        reason="L2_SERVICE_DISABLED",
                    )
                )
                if isinstance(_dis_seg, dict):
                    signal["l2_experimental"] = _l2_copy.deepcopy(_dis_seg)
            elif (
                _l2_svc_for_cache is not None
                and not isinstance(signal.get("l2_experimental"), dict)
                and not _l2_svc_for_cache.sync_manager.is_synchronized
            ):
                from orderbook_core.l2_contract import segregate_l2_diagnostic
                from orderbook_core.l2_runtime import build_unavailable_l2_payload

                _unsync_state = str(
                    getattr(getattr(_l2_svc_for_cache.sync_manager.state, "value", _l2_svc_for_cache.sync_manager.state), "strip", lambda: _l2_svc_for_cache.sync_manager.state)()
                )
                _unsync_seg = segregate_l2_diagnostic(
                    build_unavailable_l2_payload(
                        getattr(self, "symbol", "UNKNOWN"),
                        now_ms=close_ms,
                        reason=f"L2_STATE_{_unsync_state}",
                        enabled=True,
                        sync_state=_unsync_state,
                    )
                )
                if isinstance(_unsync_seg, dict):
                    signal["l2_experimental"] = _l2_copy.deepcopy(_unsync_seg)
        if _l2_invalidated_for_window is None and isinstance(_l2_payload, dict):
            from orderbook_core.l2_contract import (
                annotate_l2_payload,
                is_l2_decision_eligible,
                segregate_l2_diagnostic,
            )

            _l2_ann = annotate_l2_payload(_l2_payload) or _l2_payload
            if is_l2_decision_eligible(_l2_ann):
                signal["l2_microstructure"] = _l2_copy.deepcopy(_l2_ann)
                signal["l2_decision_eligible"] = True
            else:
                signal.pop("l2_microstructure", None)
                signal["l2_decision_eligible"] = False
                if not isinstance(signal.get("l2_experimental"), dict):
                    _l2_seg = segregate_l2_diagnostic(_l2_ann)
                    if isinstance(_l2_seg, dict):
                        signal["l2_experimental"] = _l2_copy.deepcopy(_l2_seg)

        # ====== Institutional Analytics ======
        if self.institutional_analytics is not None:
            try:
                # Extrair dados disponíveis
                # historical_vp: buscar no top-level (promovido), contextual, ou enriched (param)
                _hvp = (
                    signal.get("historical_vp")
                    or signal.get("contextual_snapshot", {}).get("historical_vp")
                    or (enriched_snapshot or {}).get("historical_vp")
                    or {}
                )
                _vp_daily = _hvp.get("daily", {})
                _weekly_vp = _hvp.get("weekly", {})
                _monthly_vp = _hvp.get("monthly", {})
                # multi_tf: buscar no top-level (promovido), contextual, ou enriched (param)
                _multi_tf = (
                    signal.get("multi_tf")
                    or signal.get("contextual_snapshot", {}).get("multi_tf")
                    or (enriched_snapshot or {}).get("multi_tf")
                    or {}
                )
                _derivatives = signal.get("derivatives", {})
                # FIX pivot_points (auditoria 2026-08-09): fonte canônica dos pivots
                # clássicos é macro_context["pivots"] (calculado por
                # context_collector._calculate_pivots via daily_pivot iloc[-2] =
                # período anterior COMPLETO, fix 75bd3ec). contextual_snapshot.pivots
                # NÃO existe em nenhum evento real — era um dead wire que causava
                # fallback silencioso para VP intraday parcial no enricher.
                _pivot_data = (
                    macro_context.get("pivots")
                    or signal.get("contextual_snapshot", {}).get("pivots")
                    or {}
                )
                if _pivot_data:
                    # Propaga para o sinal: fonte primária do institutional enricher
                    # (_build_pivot_points) e rastreável no evento final.
                    signal["pivots"] = _pivot_data

                # Extrair EMAs dos dados multi-TF
                _emas = {}
                for tf_name, tf_data in (_multi_tf or {}).items():
                    if isinstance(tf_data, dict):
                        mme = tf_data.get("mme_21")
                        if mme and mme > 0:
                            _emas[f"ema_21_{tf_name}"] = mme

                # Construir candles_df do histórico OHLC (preservando contrato SessionVWAP)
                _candles_df = None
                if self.pattern_ohlc_history and len(self.pattern_ohlc_history) >= 4:
                    try:
                        _candles_df = pd.DataFrame(list(self.pattern_ohlc_history))
                    except Exception:
                        pass

                # Construir candle fechado da janela atual com métricas de fluxo e L2
                # (consumido exclusivamente por MarketStructureDetector sem alterar SessionVWAP)
                _current_closed_candle = None
                try:
                    from orderbook_core.l2_runtime import extract_validated_l2_ofi
                    _curr_ohlc = (
                        (enriched_snapshot or {}).get("ohlc")
                        or signal.get("contextual_snapshot", {}).get("ohlc")
                        or {}
                    )
                    if isinstance(_curr_ohlc, dict) and float(_curr_ohlc.get("close", 0) or 0) > 0:
                        _ts_open = int(
                            _curr_ohlc.get("open_time")
                            or _curr_ohlc.get("timestamp")
                            or (close_ms - 60_000)
                        )
                        _vol_tot = float(
                            (enriched_snapshot or {}).get("volume_total")
                            or (total_buy_volume + total_sell_volume)
                            or 0.0
                        )
                        from orderbook_core.l2_contract import is_l2_decision_eligible

                        _l2_for_candle = signal.get("l2_microstructure")
                        _l2_candle_eligible = bool(
                            is_l2_decision_eligible(_l2_for_candle)
                        )
                        _ofi_5s = (
                            extract_validated_l2_ofi(
                                _l2_for_candle, depth=10, window="5s"
                            )
                            if _l2_candle_eligible
                            else None
                        )
                        _current_closed_candle = {
                            "timestamp": _ts_open,
                            "open_time": _ts_open,
                            "close_time": int(close_ms),
                            "open": float(_curr_ohlc.get("open", _curr_ohlc.get("close", 0.0))),
                            "high": float(_curr_ohlc.get("high", 0.0)),
                            "low": float(_curr_ohlc.get("low", 0.0)),
                            "close": float(_curr_ohlc.get("close", 0.0)),
                            "volume": _vol_tot,
                            "buy_volume": float(total_buy_volume),
                            "sell_volume": float(total_sell_volume),
                            "cvd_delta": float(total_buy_volume - total_sell_volume),
                            "ofi_normalized": _ofi_5s,
                            "l2_decision_eligible": bool(
                                _l2_candle_eligible and _ofi_5s is not None
                            ),
                            "timeframe": "1m",
                            "is_closed": True,
                        }
                except Exception as _cc_err:
                    logging.debug(f"Falha ao construir current_closed_candle: {_cc_err}")

                # Construir trades_df da janela
                _trades_df = None
                if valid_window_data and len(valid_window_data) > 20:
                    try:
                        _trades_df = pd.DataFrame(valid_window_data)
                    except Exception:
                        pass

                # Absorption data
                _absorption = None
                _flow = signal.get("fluxo_continuo", {})
                if isinstance(_flow, dict):
                    _absorption = _flow.get("absorption_analysis", {})

                # Positioning data (Binance Futures)
                _positioning = (
                    signal.get("positioning")
                    or signal.get("contextual_snapshot", {}).get("positioning")
                    or signal.get("sentiment", {}).get("positioning")
                )

                # Calcular tudo
                _t_inst_start = time.perf_counter()
                institutional_result = self.institutional_analytics.compute_all(
                    current_price=signal.get("preco_fechamento", 0) or (
                        signal.get("contextual_snapshot", {}).get("ohlc", {}).get("close", 0)
                    ),
                    flow_metrics=_flow if isinstance(_flow, dict) else None,
                    vp_data=_vp_daily,
                    orderbook_data=signal.get("orderbook_data", {}),
                    candles_df=_candles_df,
                    trades_df=_trades_df,
                    macro_context=signal.get("market_context", {}),
                    derivatives_data=_derivatives,
                    absorption_data=_absorption,
                    pivot_data=_pivot_data,
                    ema_values=_emas,
                    weekly_vp=_weekly_vp,
                    monthly_vp=_monthly_vp,
                    window_close_ms=close_ms,
                    time_manager=self.time_manager,
                    positioning_data=_positioning,
                    current_closed_candle=_current_closed_candle,
                )
                _t_inst_ms = (time.perf_counter() - _t_inst_start) * 1000

                signal["institutional_analytics"] = institutional_result

            except Exception as e:
                logging.debug(f"InstitutionalAnalytics error: {e}")
                signal["institutional_analytics"] = {"status": "error", "error": str(e)}
                _t_inst_ms = 0.0

        # P6: CFTC COT semanal (flag-gated; read_view µs, sem I/O).
        # Chave independente "cftc_cot"; ausência nunca altera "pos"/Binance.
        try:
            _cftc_updater = getattr(self, "cftc_cot_updater", None)
            if _cftc_updater is not None and bool(
                getattr(config, "ENABLE_CFTC_COT_CONTEXT", False)
            ):
                _cftc_view = _cftc_updater.read_view(getattr(self, "symbol", "BTCUSDT"))
                if isinstance(_cftc_view, dict) and _cftc_view:
                    signal["cftc_cot"] = _cftc_view
        except Exception as e:
            logging.debug(f"CftcCot read_view error (não-crítico): {e}")

        # ====== Promoção de campos para ANALYSIS_TRIGGER ======
        # Garante que multi_tf, historical_vp, flow_metrics estejam no top-level
        # (iguala a estrutura com eventos de Absorção)
        raw_evt = signal.get("raw_event", {}) or {}
        for _promote_key in ("multi_tf", "historical_vp"):
            if _promote_key not in signal and isinstance(raw_evt, dict):
                _val = raw_evt.get(_promote_key)
                if _val:
                    signal[_promote_key] = _val
        # flow_metrics do raw_event → fluxo_continuo (se ainda não existir)
        if "fluxo_continuo" not in signal and isinstance(raw_evt, dict):
            _fm = raw_evt.get("flow_metrics")
            if _fm and isinstance(_fm, dict):
                signal["fluxo_continuo"] = _fm

        # Limpar chaves duplicadas do raw_event após promoção ao top-level
        if isinstance(raw_evt, dict):
            for _dup_key in ("multi_tf", "historical_vp"):
                if _dup_key in raw_evt and _dup_key in signal:
                    raw_evt.pop(_dup_key, None)
            if "flow_metrics" in raw_evt and "fluxo_continuo" in signal:
                raw_evt.pop("flow_metrics", None)

        # ====== Enriquecimento Institucional (Onda 1 + 2) ======
        # Injeta campos faltantes: pivot_points, fibonacci, bid/ask, alertas,
        # volume_profile_advanced, volatility_metrics, whale_activity, etc.
        _t_enrich_ms = 0.0
        if _INSTITUTIONAL_ENRICHER_OK and _institutional_enrich is not None:
            try:
                _t_enrich_start = time.perf_counter()
                _institutional_enrich(signal, valid_window_data=valid_window_data)
                _t_enrich_ms = (time.perf_counter() - _t_enrich_start) * 1000
            except Exception as _enrich_err:
                logging.debug(f"institutional_enrich error (não crítico): {_enrich_err}")

        logging.info(
            "event=signal_enrichment_timings window_id=%s inst_analytics_ms=%.1f inst_enricher_ms=%.1f",
            f"{getattr(self, 'symbol', 'BTCUSDT')}_{close_ms}",
            locals().get("_t_inst_ms", 0.0),
            _t_enrich_ms,
        )

        if cancel_event is not None and cancel_event.is_set():
            logging.warning(
                f"[SignalEnricher] Janela expirada/cancelada antes de publicar sinal: {signal.get('tipo_evento')}. Descartando publicação."
            )
            return

        if signal.get("tipo_evento") == "ANALYSIS_TRIGGER":
            key = (
                signal.get("tipo_evento"),
                signal.get("features_window_id"),
            )
            if key in self._sent_triggers:
                logging.debug(
                    f"⏭️ ANALYSIS_TRIGGER duplicado ignorado (janela {close_ms})"
                )
                return
            self._sent_triggers.add(key)

        self.levels.add_from_event(signal)

        logging.debug(
            f"💾 Salvando: {signal.get('tipo_evento')} / "
            f"{signal.get('resultado_da_batalha')} | "
            f"epoch_ms={signal.get('epoch_ms')} | "
            f"janela_numero={signal.get('janela_numero')}"
        )

        # A2: ponto lógico único e sincronizado de commit/publicação da decisão.
        # Valida época e invalidation_rev em before_save e before_publish sem reler
        # novo estado elegível. Se event_saver já gravou antes do commit lógico e
        # houver invalidação antes de event_bus.publish, grava tombstone de substituição.
        _commit_lock = getattr(self, "_l2_commit_lock", None)
        if _commit_lock is None:
            _commit_lock = threading.RLock()
            self._l2_commit_lock = _commit_lock

        def _invalidate_at_commit(
            _epoch_now: Optional[int],
            _rev_now: Optional[int],
            _delay_ms: Optional[int],
            _inst_evt: Optional[Dict[str, Any]] = None,
        ) -> Dict[str, Any]:
            from orderbook_core.l2_runtime import (
                build_window_invalidated_l2_payload,
                scrub_l2_from_window_containers,
            )

            _inv_payload = build_window_invalidated_l2_payload(
                getattr(self, "symbol", "UNKNOWN"),
                close_ms=close_ms,
                window_uid=signal.get("window_uid"),
                sync_epoch=_epoch_now,
                invalidation_rev=_rev_now,
                decision_delay_ms=_delay_ms,
            )
            with _l2_cache_lock:
                _inv_map2 = getattr(self, "_invalidated_l2_window_keys", None)
                if not isinstance(_inv_map2, dict):
                    _inv_map2 = {}
                    self._invalidated_l2_window_keys = _inv_map2
                _inv_map2[_l2_window_key] = _l2_copy.deepcopy(_inv_payload)
                while len(_inv_map2) > 32:
                    _inv_map2.pop(next(iter(_inv_map2)))
                self.clear_window_l2_snapshot_cache()
            scrub_l2_from_window_containers(
                signal=signal,
                institutional_event=_inst_evt,
                flow_metrics=flow_metrics if isinstance(flow_metrics, dict) else None,
                macro_context=macro_context if isinstance(macro_context, dict) else None,
                invalidated_payload=_inv_payload,
            )
            return _inv_payload

        with _commit_lock:
            _pub_l2_snap = signal.get("l2_microstructure")
            _pub_epoch = _pub_l2_snap.get("sync_epoch") if isinstance(_pub_l2_snap, dict) else None
            _pub_rev = _pub_l2_snap.get("invalidation_rev") if isinstance(_pub_l2_snap, dict) else None
            _pub_delay = _pub_l2_snap.get("decision_delay_ms") if isinstance(_pub_l2_snap, dict) else None
            _was_invalidated_pre_commit = False

            # Checa invalidação já registrada antes de save_event (before_save)
            with _l2_cache_lock:
                _pre_inv_map = getattr(self, "_invalidated_l2_window_keys", None)
                _pre_inv = (
                    _pre_inv_map.get(_l2_window_key)
                    if isinstance(_pre_inv_map, dict)
                    else None
                )
            if isinstance(_pre_inv, dict):
                from orderbook_core.l2_runtime import scrub_l2_from_window_containers

                scrub_l2_from_window_containers(
                    signal=signal,
                    flow_metrics=flow_metrics if isinstance(flow_metrics, dict) else None,
                    macro_context=macro_context if isinstance(macro_context, dict) else None,
                    invalidated_payload=_pre_inv,
                )
                _was_invalidated_pre_commit = True
                _pub_l2_snap = None
            elif _l2_svc_for_cache is not None and isinstance(_pub_l2_snap, dict):
                _now_epoch, _now_rev, _now_sync = _l2_svc_for_cache.get_guard_token()
                if (
                    not _now_sync
                    or (_pub_epoch is not None and _pub_epoch != _now_epoch)
                    or (_pub_rev is not None and _pub_rev != _now_rev)
                ):
                    _invalidate_at_commit(_now_epoch, _now_rev, _pub_delay)
                    _was_invalidated_pre_commit = True
                    _pub_l2_snap = None

            signal["publish_disposition"] = "SIGNAL"
            institutional_event = self._build_institutional_event(signal)
            _saved_with_l2 = isinstance(_pub_l2_snap, dict)
            self.event_saver.save_event(institutional_event)

            # Barreira final imediatamente antes de event_bus.publish (before_publish).
            # Se houve invalidação durante event_saver.save_event, grava tombstone e
            # impede publicação de qualquer payload elegível.
            if (
                not _was_invalidated_pre_commit
                and _l2_svc_for_cache is not None
                and isinstance(_pub_l2_snap, dict)
            ):
                _now_epoch2, _now_rev2, _now_sync2 = _l2_svc_for_cache.get_guard_token()
                if (
                    not _now_sync2
                    or (_pub_epoch is not None and _pub_epoch != _now_epoch2)
                    or (_pub_rev is not None and _pub_rev != _now_rev2)
                ):
                    _invalidate_at_commit(
                        _now_epoch2,
                        _now_rev2,
                        _pub_delay,
                        _inst_evt=institutional_event,
                    )
                    _was_invalidated_pre_commit = True
                    if _saved_with_l2:
                        _tombstone = self._build_institutional_event(signal)
                        _orig_id = institutional_event.get("event_id")
                        if _orig_id:
                            _tombstone["supersedes_event_id"] = _orig_id
                            _tombstone["event_id"] = f"{_orig_id}:l2_invalidated"
                        _tombstone["l2_tombstone"] = True
                        _tombstone["l2_decision_eligible"] = False
                        self.event_saver.save_event(_tombstone)

            self.event_bus.publish("signal", signal)

            if not _was_invalidated_pre_commit and isinstance(_pub_l2_snap, dict):
                _committed_map = getattr(self, "_committed_l2_windows", None)
                if not isinstance(_committed_map, dict):
                    _committed_map = {}
                    self._committed_l2_windows = _committed_map
                _committed_map[_l2_window_key] = {
                    "sync_epoch": _pub_epoch,
                    "invalidation_rev": _pub_rev,
                    "committed_at_mono_ns": time.monotonic_ns(),
                }
                while len(_committed_map) > 64:
                    _committed_map.pop(next(iter(_committed_map)))

        if signal.get("tipo_evento") != "OrderBook":
            adicionar_memoria_evento(signal)

            # Avaliar outcomes pendentes de sinais anteriores
            current_price = signal.get("preco_fechamento", 0)
            current_epoch = signal.get("epoch_ms", 0)
            if current_price > 0 and current_epoch > 0:
                avaliar_outcomes_pendentes(current_price, current_epoch)

            # Enriquecer com similarity search (eventos passados similares)
            if _SIMILARITY_OK and _similarity_search:
                try:
                    similar = _similarity_search.find_similar(signal, top_k=5)
                    if similar.get("status") == "ok":
                        signal["similar_events"] = similar.get("summary", {})
                except Exception as e:
                    logging.debug(f"Similarity search falhou: {e}")

            # Enriquecer com confiança estatística real
            if False:  # _outcome_tracker disabled
                try:
                    confidence = _outcome_tracker.get_confidence_for_event(signal)
                    if confidence.get("has_data"):
                        signal["statistical_confidence"] = confidence
                except Exception as e:
                    logging.debug(f"Outcome confidence falhou: {e}")

        self._log_event(signal)

    # ========================================
    # ENRIQUECIMENTO DE ORDERBOOK E MARKET IMPACT
    # ========================================
    @staticmethod
    def _enrich_orderbook_metrics(signal: Dict[str, Any], ob_event: Dict[str, Any]) -> None:
        """Enriquece o sinal com métricas de orderbook e market impact de forma modular."""
        if not (ob_event and isinstance(ob_event, dict) and ob_event.get("is_valid", False)):
            return

        if "orderbook_data" in ob_event:
            signal["orderbook_data"] = ob_event["orderbook_data"]
        elif "orderbook_data" not in signal:
            signal["orderbook_data"] = ob_event

        if "order_book_depth" in ob_event:
            signal["order_book_depth"] = ob_event["order_book_depth"]

        # FIX provenance 2026-09: propaga walls observadas (price/qty/threshold
        # por lado, shape nativo {"bids":[...],"asks":[...]}) para dentro de
        # orderbook_data — único input lido pelo DefenseZoneDetector.
        # Sem isto, walls reais eram descartadas aqui e o detector projetava
        # current_price*0.999/1.001 sob o rótulo orderbook_*_wall.

        # FIX 3.4: Consolidar spread_analysis e orderbook_data_quality
        # dentro de orderbook_data (evita seções separadas duplicadas)
        if isinstance(signal.get("orderbook_data"), dict):
            signal["orderbook_data"] = signal["orderbook_data"].copy()
            # Garantir presença de timestamps, source e snapshot_offset_ms
            for k in ("timestamps", "source", "source_type", "snapshot_offset_ms"):
                val = ob_event.get(k)
                if val is not None and k not in signal["orderbook_data"]:
                    signal["orderbook_data"][k] = val
            # FIX provenance 2026-09 (cont.): walls observadas viajam junto.
            if isinstance(ob_event.get("walls"), dict) and "walls" not in signal["orderbook_data"]:
                signal["orderbook_data"]["walls"] = ob_event["walls"]
            # Mover spread_bps de spread_analysis para orderbook_data
            sa = ob_event.get("spread_analysis") or {}
            if sa.get("current_spread_bps"):
                signal["orderbook_data"]["spread_bps"] = sa["current_spread_bps"]
            # FIX 7B: depth_metrics NOT copied here — order_book_depth (L1-L25)
            # is the canonical source. Keeping both duplicates the data.

        if isinstance(signal.get("raw_event"), dict):
            signal["raw_event"]["orderbook_data"] = signal.get("orderbook_data")

        dq = ob_event.get("data_quality") or {}
        if dq:
            if isinstance(signal.get("orderbook_data"), dict):
                signal["orderbook_data"]["is_valid"] = dq.get("is_valid", True)
                signal["orderbook_data"]["data_source"] = dq.get("data_source", "unknown")
            src = dq.get("data_source") or "unknown"
            if src == "live":
                signal["orderbook_quality"] = "live"
            elif src == "emergency":
                signal["orderbook_quality"] = "emergency"
            else:
                signal["orderbook_quality"] = "unknown"

        try:
            mi_buy = ob_event.get("market_impact_buy", {}) or {}
            mi_sell = ob_event.get("market_impact_sell", {}) or {}

            def _get_slippage(mi_dict, key):
                d = mi_dict.get(key, {}) or {}
                if "execution_slippage_usd" in d:
                    return d.get("execution_slippage_usd")
                return d.get("move_usd")

            def _get_observed_slippage(mi_dict, key):
                d = mi_dict.get(key, {}) or {}
                if "observed_execution_slippage_usd" in d:
                    return d.get("observed_execution_slippage_usd")
                return d.get("observed_move_usd") if "observed_move_usd" in d else d.get("move_usd")

            def _get_terminal_move(mi_dict, key):
                d = mi_dict.get(key, {}) or {}
                if "terminal_move_usd" in d:
                    return d.get("terminal_move_usd")
                return d.get("move_usd")

            def _get_observed_terminal_move(mi_dict, key):
                d = mi_dict.get(key, {}) or {}
                if "observed_terminal_move_usd" in d:
                    return d.get("observed_terminal_move_usd")
                return d.get("observed_move_usd") if "observed_move_usd" in d else d.get("move_usd")

            def _get_fill_ratio(mi_dict, key):
                d = mi_dict.get(key, {}) or {}
                return d.get("fill_ratio", 1.0 if d else 0.0)

            def _get_insufficient(mi_dict, key):
                d = mi_dict.get(key, {}) or {}
                return d.get("insufficient_liquidity", False)

            slippage_matrix = {
                "1k_usd":   {"buy": _get_slippage(mi_buy,  "1k"),  "sell": _get_slippage(mi_sell,  "1k")},
                "10k_usd":  {"buy": _get_slippage(mi_buy, "10k"),  "sell": _get_slippage(mi_sell, "10k")},
                "100k_usd": {"buy": _get_slippage(mi_buy,"100k"),  "sell": _get_slippage(mi_sell,"100k")},
                "1m_usd":   {"buy": _get_slippage(mi_buy,  "1M"),  "sell": _get_slippage(mi_sell,  "1M")},
            }

            observed_partial_slippage_matrix = {
                "1k_usd":   {"buy": _get_observed_slippage(mi_buy,  "1k"),  "sell": _get_observed_slippage(mi_sell,  "1k")},
                "10k_usd":  {"buy": _get_observed_slippage(mi_buy, "10k"),  "sell": _get_observed_slippage(mi_sell, "10k")},
                "100k_usd": {"buy": _get_observed_slippage(mi_buy,"100k"),  "sell": _get_observed_slippage(mi_sell,"100k")},
                "1m_usd":   {"buy": _get_observed_slippage(mi_buy,  "1M"),  "sell": _get_observed_slippage(mi_sell,  "1M")},
            }

            terminal_move_matrix = {
                "1k_usd":   {"buy": _get_terminal_move(mi_buy,  "1k"),  "sell": _get_terminal_move(mi_sell,  "1k")},
                "10k_usd":  {"buy": _get_terminal_move(mi_buy, "10k"),  "sell": _get_terminal_move(mi_sell, "10k")},
                "100k_usd": {"buy": _get_terminal_move(mi_buy,"100k"),  "sell": _get_terminal_move(mi_sell,"100k")},
                "1m_usd":   {"buy": _get_terminal_move(mi_buy,  "1M"),  "sell": _get_terminal_move(mi_sell,  "1M")},
            }

            observed_terminal_move_matrix = {
                "1k_usd":   {"buy": _get_observed_terminal_move(mi_buy,  "1k"),  "sell": _get_observed_terminal_move(mi_sell,  "1k")},
                "10k_usd":  {"buy": _get_observed_terminal_move(mi_buy, "10k"),  "sell": _get_observed_terminal_move(mi_sell, "10k")},
                "100k_usd": {"buy": _get_observed_terminal_move(mi_buy,"100k"),  "sell": _get_observed_terminal_move(mi_sell,"100k")},
                "1m_usd":   {"buy": _get_observed_terminal_move(mi_buy,  "1M"),  "sell": _get_observed_terminal_move(mi_sell,  "1M")},
            }

            fill_ratio_matrix = {
                "100k_usd": {"buy": _get_fill_ratio(mi_buy, "100k"), "sell": _get_fill_ratio(mi_sell, "100k")},
                "1m_usd":   {"buy": _get_fill_ratio(mi_buy, "1M"),   "sell": _get_fill_ratio(mi_sell, "1M")},
            }

            insufficient_liquidity = {
                "100k_usd": {"buy": _get_insufficient(mi_buy, "100k"), "sell": _get_insufficient(mi_sell, "100k")},
                "1m_usd":   {"buy": _get_insufficient(mi_buy, "1M"),   "sell": _get_insufficient(mi_sell, "1M")},
            }

            insuf_100k_buy = _get_insufficient(mi_buy, "100k")
            insuf_100k_sell = _get_insufficient(mi_sell, "100k")

            if insuf_100k_buy or insuf_100k_sell:
                liquidity_score = None
            else:
                bps_100k_buy = (mi_buy.get("100k") or {}).get("bps")
                bps_100k_sell = (mi_sell.get("100k") or {}).get("bps")
                bps_list = [
                    v for v in (bps_100k_buy, bps_100k_sell)
                    if isinstance(v, (int, float))
                ]
                if bps_list:
                    avg_bps = float(sum(bps_list) / len(bps_list))
                    liquidity_score = max(0.0, min(10.0, 10.0 - avg_bps / 5.0))
                else:
                    liquidity_score = None

            insuf_1m = _get_insufficient(mi_buy, "1M") or _get_insufficient(mi_sell, "1M")
            if liquidity_score is not None:
                if liquidity_score >= 8:
                    execution_quality = "PARTIAL_1M" if insuf_1m else "EXCELLENT"
                elif liquidity_score >= 6:
                    execution_quality = "GOOD"
                elif liquidity_score >= 4:
                    execution_quality = "FAIR"
                else:
                    execution_quality = "POOR"
            else:
                execution_quality = "INSUFFICIENT" if (insuf_100k_buy or insuf_100k_sell) else None

            dir_liq = ob_event.get("directional_liquidity")
            if dir_liq is None:
                mid_val = (
                    (ob_event.get("spread_metrics") or {}).get("mid")
                    or (ob_event.get("orderbook_data") or {}).get("mid")
                )
                from orderbook_analyzer.directional_liquidity import build_directional_liquidity
                dir_liq = build_directional_liquidity(mi_buy, mi_sell, mid_val)

            signal["market_impact"] = {
                "slippage_matrix": slippage_matrix,
                "observed_partial_matrix": observed_partial_slippage_matrix,
                "observed_partial_slippage_matrix": observed_partial_slippage_matrix,
                "terminal_move_matrix": terminal_move_matrix,
                "observed_terminal_move_matrix": observed_terminal_move_matrix,
                "fill_ratio_matrix": fill_ratio_matrix,
                "insufficient_liquidity": insufficient_liquidity,
                "liquidity_score": liquidity_score,
                "execution_quality": execution_quality,
                "legacy_metadata": {
                    "status": "AGGREGATED_LEGACY",
                    "execution_gate": "NOT_DIRECTIONAL_EXECUTION_GATE",
                    "notes": (
                        "liquidity_score and execution_quality are aggregated legacy metrics "
                        "and do not represent directional execution gates for BUY or SELL."
                    ),
                },
                "directional_liquidity": dir_liq,
            }
            signal["directional_liquidity"] = dir_liq
        except Exception as e:
            logging.debug(f"Falha ao construir market_impact: {e}")

    # ========================================
    # BUILDER DE EVENTO INSTITUCIONAL
    # ========================================
    def _build_institutional_event(
        self, signal: Dict[str, Any]
    ) -> Dict[str, Any]:
        # Retorna o signal diretamente sem re-embrulhar em outro raw_event
        # (antes criava raw_event.raw_event desnecessário, duplicando ~100% dos dados)
        return signal

    # ========================================
    # (Demais métodos auxiliares do original)
    # ========================================
    def _build_price_targets(
        self,
        pattern_recognition: Dict[str, Any],
        last_price: float,
    ) -> Dict[str, Any]:
        targets: List[Dict[str, Any]] = []
        try:
            patterns = pattern_recognition.get("active_patterns") or []
            for p in patterns:
                ptype = (p.get("type") or "").upper()
                target = p.get("target_price")
                stop = p.get("stop_loss")
                conf = float(p.get("confidence", 0.0) or 0.0)

                side = "UNKNOWN"
                if "ASCENDING" in ptype or "BULL" in ptype:
                    side = "BULLISH"
                elif "DESCENDING" in ptype or "BEAR" in ptype:
                    side = "BEARISH"

                if target is not None:
                    risk = None
                    rr = None
                    if stop is not None and last_price:
                        try:
                            risk = abs(last_price - float(stop))
                            reward = abs(float(target) - last_price)
                            rr = reward / risk if risk > 0 else None
                        except Exception:
                            rr = None

                    targets.append(
                        {
                            "pattern_type": ptype,
                            "side": side,
                            "target_price": float(target),
                            "stop_loss": float(stop) if stop is not None else None,
                            "confidence": conf,
                            "risk_reward": rr,
                        }
                    )
        except Exception as e:
            logging.debug(f"Erro ao construir price_targets: {e}")

        if not targets:
            return {}

        return {
            "targets": targets,
            "last_price": last_price,
        }

    def _validate_flow_metrics(
        self,
        flow_metrics: Dict[str, Any],
        valid_window_data: List[Dict[str, Any]],
    ) -> bool:
        try:
            trades_processed = 0
            if "data_quality" in flow_metrics:
                trades_processed = flow_metrics["data_quality"].get(
                    "flow_trades_count", 0
                )

            if trades_processed > 0:
                return True

            sector_flow = flow_metrics.get("sector_flow", {})
            for _, data in sector_flow.items():
                total_vol = abs(data.get("buy", 0)) + abs(data.get("sell", 0))
                if total_vol > 0.001:
                    return True

            order_flow = flow_metrics.get("order_flow", {})
            for key in ("net_flow_1m", "net_flow_5m", "net_flow_15m"):
                val = order_flow.get(key)
                if val is not None and val != 0:
                    return True

            buy_pct = order_flow.get("aggressive_buy_pct", 0.0)
            sell_pct = order_flow.get("aggressive_sell_pct", 0.0)
            if buy_pct > 0 or sell_pct > 0:
                return True

            whale_total = abs(flow_metrics.get("whale_buy_volume", 0.0)) + abs(
                flow_metrics.get("whale_sell_volume", 0.0)
            )
            if whale_total > 0.001:
                return True

            return False

        except Exception as e:
            logging.error(f"Erro ao validar flow_metrics: {e}")
            return False

    def _check_zone_touches(
        self, enriched: Dict[str, Any], signals: List[Dict[str, Any]]
    ) -> None:
        preco_atual = enriched.get("ohlc", {}).get("close", 0.0)

        if preco_atual > 0:
            try:
                touched = self.levels.check_price(float(preco_atual))

                for z in touched:
                    zone_event = signals[0].copy() if signals else {}

                    preco_fmt = format_price(preco_atual)
                    low_fmt = format_price(z.low)
                    high_fmt = format_price(z.high)

                    zone_event.update(
                        {
                            "tipo_evento": "Zona",
                            "resultado_da_batalha": f"Toque em Zona {z.kind}",
                            "descricao": (
                                f"Preço {preco_fmt} tocou {z.kind} "
                                f"{z.timeframe} [{low_fmt} ~ {high_fmt}]"
                            ),
                            "zone_context": z.to_dict(),
                            "preco_fechamento": preco_atual,
                            "timestamp": self.time_manager.now_utc_iso(
                                timespec="seconds"
                            ),
                        }
                    )

                    # H1-B3-D / zone-v2: identidade própria da Zona
                    try:
                        zone_id = zone_v2_event_id(
                            zone_event.get("ativo") or zone_event.get("symbol"),
                            resolve_zone_window_key(zone_event),
                            z.kind,
                            z.timeframe,
                            z.anchor_price,
                            z.low,
                            z.high,
                            z.last_touched,
                        )
                    except IdentityContractError as ident_err:
                        logging.error(
                            f"Zona {z.kind}/{z.timeframe}: identidade rejeitada — "
                            f"evento não emitido: {ident_err}"
                        )
                        continue

                    base_event_id = zone_event.get("event_id")
                    if is_deterministic_event_id(base_event_id):
                        zone_event["base_event_id"] = base_event_id
                    zone_event["event_id"] = zone_id
                    zone_event["identity_version"] = IDENTITY_VERSION_ZONE

                    zone_event["janela_numero"] = self.window_count

                    if "historical_confidence" not in zone_event:
                        zone_event["historical_confidence"] = (
                            calcular_probabilidade_historica(zone_event)
                        )

                    self.event_bus.publish("zone_touch", zone_event)

                    institutional_zone_event = self._build_institutional_event(
                        zone_event
                    )
                    self.event_saver.save_event(institutional_zone_event)

                    adicionar_memoria_evento(
                        {
                            "timestamp": (
                                z.last_touched
                                or datetime.now(
                                    self.ny_tz
                                ).isoformat(timespec="seconds")
                            ),
                            "tipo_evento": "Zona",
                            "resultado_da_batalha": f"Toque {z.kind}",
                            "delta": zone_event.get("delta", 0.0),
                            "volume_total": zone_event.get(
                                "volume_total", 0.0
                            ),
                        }
                    )

            except Exception as e:
                logging.error(f"Erro ao verificar toques em zonas: {e}")

    def clear_window_l2_snapshot_cache(self) -> None:
        """Limpa cache por janela L2 em gap, desconexão, reconexão, troca de época ou invalidação."""
        _lock = getattr(self, "_window_l2_cache_lock", None)
        if _lock is None:
            _lock = threading.RLock()
            self._window_l2_cache_lock = _lock
        with _lock:
            _cache = getattr(self, "_window_l2_snapshot_cache", None)
            if isinstance(_cache, dict):
                _cache.clear()
            self._window_l2_cache_epoch = None
            self._window_l2_cache_rev = None
            _committed_map = getattr(self, "_committed_l2_windows", None)
            if isinstance(_committed_map, dict) and _committed_map:
                self._l2_late_invalidation_count = int(
                    getattr(self, "_l2_late_invalidation_count", 0)
                ) + 1
                logging.info(
                    "event=l2_late_invalidation symbol=%s count=%d committed_windows=%d",
                    getattr(self, "symbol", "UNKNOWN"),
                    self._l2_late_invalidation_count,
                    len(_committed_map),
                )

    def get_l2_microstructure_payload(
        self,
        now_ms: Optional[int] = None,
        *,
        window_detected_mono_ns: Optional[int] = None,
        window_detected_clock_domain: Optional[str] = None,
        max_decision_delay_ms: Optional[int] = None,
        local_now_mono_ns: Optional[int] = None,
        require_finalized: bool = False,
        replay_mode: str = "LIVE",
    ) -> Dict[str, Any]:
        """Retorna snapshot consistente de microestrutura L2 (ativo ou explicitamente desabilitado)."""
        from orderbook_core.l2_contract import annotate_l2_payload
        from orderbook_core.l2_runtime import build_disabled_l2_payload

        l2_svc = getattr(self, "l2_service", None)
        if l2_svc is None:
            return build_disabled_l2_payload(
                getattr(self, "symbol", "UNKNOWN"),
                now_ms=now_ms,
                reason="L2_SERVICE_DISABLED",
            )
        payload = l2_svc.get_metrics_payload(
            now_ms=now_ms,
            window_detected_mono_ns=window_detected_mono_ns,
            window_detected_clock_domain=window_detected_clock_domain,
            max_decision_delay_ms=max_decision_delay_ms,
            local_now_mono_ns=local_now_mono_ns,
            require_finalized=require_finalized,
            replay_mode=replay_mode,
        )
        return annotate_l2_payload(payload) or payload

    def _update_histories(
        self,
        enriched: Dict[str, Any],
        ml_payload: Dict[str, Any],
        *,
        buy_volume: Optional[float] = None,
        sell_volume: Optional[float] = None,
        ofi_normalized: Optional[float] = None,
        l2_decision_eligible: bool = False,
    ) -> None:
        window_volume = enriched.get("volume_total", 0.0)
        window_delta = enriched.get("delta_fechamento", 0.0)
        window_close = enriched.get("ohlc", {}).get("close", 0.0)

        self.volume_history.append(window_volume)
        self.delta_history.append(window_delta)

        if window_close > 0:
            self.close_price_history.append(window_close)

        try:
            price_feats = ml_payload.get("price_features") or {}
            current_volatility = None

            if "volatility_5" in price_feats:
                current_volatility = price_feats["volatility_5"]
            elif "volatility_1" in price_feats:
                current_volatility = price_feats["volatility_1"]

            if current_volatility is not None:
                current_volatility = float(current_volatility)
                
                with self._history_lock:
                    self.volatility_history.append(current_volatility)

                try:
                    last_price = float(
                        enriched.get("ohlc", {}).get("close", 0.0) or window_close
                    )
                except Exception:
                    last_price = float(window_close or 0.0)

                if last_price > 0:
                    price_volatility_abs = current_volatility * last_price

                    try:
                        self.flow_analyzer.update_volatility_context(
                            atr_price=None,
                            price_volatility=price_volatility_abs,
                        )
                    except Exception as e:
                        logging.debug(
                            f"Falha ao atualizar contexto de volatilidade no FlowAnalyzer: {e}"
                        )

        except Exception as e:
            logging.debug(f"Falha ao atualizar histórico de volatilidade: {e}")

        try:
            ohlc = enriched.get("ohlc") or {}
            if ohlc:
                ts_open = int(ohlc.get("open_time") or ohlc.get("timestamp") or (time.time() * 1000))
                ts_close = int(ohlc.get("close_time") or (ts_open + 60000))
                # Volume canônico da candle: calculate_ohlc NÃO emite chave
                # "volume" (vive em volume_metrics.volume_total, base BTC).
                # Usar ohlc.get("volume", 0.0) aqui zerava todas as linhas e o
                # SessionVWAPTracker as rejeitava (volume<=0) — history parado.
                candle_volume = enriched.get("volume_total", 0.0)
                try:
                    candle_volume = float(candle_volume)
                except (TypeError, ValueError):
                    candle_volume = 0.0
                with self._history_lock:
                    candle_entry: Dict[str, Any] = {
                        "timestamp": ts_open,
                        "open_time": ts_open,
                        "close_time": ts_close,
                        "open": float(ohlc.get("open", ohlc.get("close", 0.0))),
                        "high": float(ohlc.get("high", 0.0)),
                        "low": float(ohlc.get("low", 0.0)),
                        "close": float(ohlc.get("close", 0.0)),
                        "volume": candle_volume,
                        "timeframe": "1m",
                        "is_closed": True,
                    }
                    b_vol = buy_volume if buy_volume is not None else enriched.get("volume_compra")
                    s_vol = sell_volume if sell_volume is not None else enriched.get("volume_venda")
                    if b_vol is not None:
                        candle_entry["buy_volume"] = float(b_vol)
                    if s_vol is not None:
                        candle_entry["sell_volume"] = float(s_vol)
                    if b_vol is not None and s_vol is not None:
                        candle_entry["cvd_delta"] = float(b_vol) - float(s_vol)
                    if ofi_normalized is not None and l2_decision_eligible is True:
                        candle_entry["ofi_normalized"] = float(ofi_normalized)
                        candle_entry["l2_decision_eligible"] = True
                    self.pattern_ohlc_history.append(candle_entry)
        except Exception as e:
            logging.warning(
                f"Falha ao registrar OHLC em pattern_ohlc_history: {e!r}"
            )

    def _log_liquidity_heatmap(
        self, flow_metrics: Dict[str, Any]
    ) -> None:
        try:
            liquidity_data = flow_metrics.get("liquidity_heatmap", {})
            clusters = liquidity_data.get("clusters", [])

            if clusters:
                scope_size = liquidity_data.get("scope_size", "?")
                logging.info(
                    "📊 LIQUIDITY HEATMAP rolling(%s trades) @ Janela #%s:",
                    scope_size,
                    self.window_count,
                )

                for i, cluster in enumerate(clusters[:3]):
                    center_fmt = format_price(cluster.get("center", 0.0))
                    vol_fmt = format_large_number(
                        cluster.get("total_volume", 0.0)
                    )
                    imb_fmt = format_percent(
                        cluster.get("imbalance_ratio", 0.0) * 100.0
                    )
                    trades_fmt = format_quantity(
                        cluster.get("trades_count", 0)
                    )
                    age_fmt = format_time_seconds(cluster.get("age_ms", 0))

                    logging.info(
                        "  Cluster %d: $%s | Vol: %s | Imb: %s | Trades: %s | Age: %s",
                        i + 1,
                        center_fmt,
                        vol_fmt,
                        imb_fmt,
                        trades_fmt,
                        age_fmt,
                    )
        except Exception as e:
            logging.error(f"Erro ao logar liquidity heatmap: {e}")

    def _log_ml_features(self, ml_payload: Dict[str, Any]) -> None:
        try:
            pf = ml_payload.get("price_features", {}) if ml_payload else {}
            vf = ml_payload.get("volume_features", {}) if ml_payload else {}
            mf = ml_payload.get("microstructure", {}) if ml_payload else {}

            if pf or vf or mf:
                ret5_fmt = format_scientific(pf.get("returns_5", 0.0))
                vol5_fmt = format_scientific(
                    pf.get("volatility_5", 0.0), decimals=5
                )
                vsma_fmt = format_percent(
                    vf.get("volume_sma_ratio", 0.0) * 100.0
                )
                bs_fmt = format_delta(vf.get("buy_sell_pressure", 0.0))
                obs_fmt = format_scientific(
                    mf.get("order_book_slope", 0.0), decimals=3
                )
                flow_fmt = format_scientific(
                    mf.get("flow_imbalance", 0.0), decimals=3
                )

                logging.info(
                    "  ML: ret5=%s vol5=%s V/SMA=%s BSpress=%s OBslope=%s FlowImb=%s",
                    ret5_fmt,
                    vol5_fmt,
                    vsma_fmt,
                    bs_fmt,
                    obs_fmt,
                    flow_fmt,
                )
        except Exception:
            pass

    def _log_health_check(self) -> None:
        if self.window_count % 10 == 0:
            last_ob_age = (
                time.time() - self.last_valid_orderbook_time
                if self.last_valid_orderbook_time > 0
                else float("inf")
            )
            last_vp_age = (
                time.time() - self.last_valid_vp_time
                if self.last_valid_vp_time > 0
                else float("inf")
            )
            
            # Métricas do buffer de trades
            buffer_metrics = self.trades_buffer.get_stats()
            buffer_info = buffer_metrics.get('buffer', {})
            processing_info = buffer_metrics.get('processing', {})
            
            logging.info(
                f"\n📊 HEALTH CHECK - Janela #{self.window_count}:\n"
                f"  Orderbook: failures={self.orderbook_fetch_failures}, "
                f"last_valid={last_ob_age:.0f}s ago\n"
                f"  Value Area: last_valid={last_vp_age:.0f}s ago\n"
                f"  Trade Buffer: size={buffer_info.get('current_size', 0)}/"
                f"{buffer_info.get('capacity', 0)} "
                f"({buffer_info.get('fill_ratio', 0)*100:.1f}%) "
                f"status={buffer_info.get('status', 'unknown')}\n"
                f"  Processing: {processing_info.get('trades_per_second', 0):.1f} "
                f"trades/s, avg={processing_info.get('avg_time_ms', 0):.2f}ms"
            )

    def _log_window_summary(
        self,
        enriched: Dict[str, Any],
        historical_profile: Dict[str, Any],
        macro_context: Dict[str, Any],
    ) -> None:
        window_delta = enriched.get("delta_fechamento", 0.0)
        window_volume = enriched.get("volume_total", 0.0)

        delta_fmt = format_delta(window_delta)
        vol_fmt = format_large_number(window_volume)

        logging.info(
            "[%s NY] 🟡 Janela #%s | Delta: %s | Vol: %s",
            datetime.now(self.ny_tz).strftime("%H:%M:%S"),
            self.window_count,
            delta_fmt,
            vol_fmt,
        )

        if macro_context:
            trends = macro_context.get("mtf_trends", {})
            parts: List[str] = []
            for tf, data in trends.items():
                try:
                    parts.append(f"{tf.upper()}: {data['tendencia']}")
                except Exception:
                    parts.append(f"{tf.upper()}: {data}")
            trends_str = ", ".join(parts)
            if trends_str:
                logging.info("  Macro Context: %s", trends_str)

        if historical_profile and historical_profile.get("daily"):
            vp = historical_profile["daily"]
            poc_fmt = format_price(vp.get("poc", 0.0))
            val_fmt = format_price(vp.get("val", 0.0))
            vah_fmt = format_price(vp.get("vah", 0.0))

            logging.info(
                "  VP Diário: POC @ %s | VAL: %s | VAH: %s",
                poc_fmt,
                val_fmt,
                vah_fmt,
            )

        logging.info("─" * 80)

    def _process_institutional_alerts(
        self,
        enriched: Dict[str, Any],
        pipeline: DataPipeline,
        prior_volumes: Optional[Sequence[float]] = None,
    ) -> None:
        """Processa alertas institucionais usando apenas volumes de janelas anteriores."""
        if generate_alerts is None:
            return

        try:
            if detect_support_resistance is not None:
                try:
                    price_series = (
                        pipeline.df["p"]
                        if hasattr(pipeline, "df") and pipeline.df is not None
                        else None
                    )
                    if price_series is not None:
                        sr = detect_support_resistance(
                            price_series, num_levels=3
                        )
                    else:
                        sr = {
                            "immediate_support": [],
                            "immediate_resistance": [],
                        }
                except Exception:
                    sr = {
                        "immediate_support": [],
                        "immediate_resistance": [],
                    }
            else:
                sr = {
                    "immediate_support": [],
                    "immediate_resistance": [],
                }

            dz = None
            if defense_zones is not None:
                try:
                    dz = defense_zones(sr)
                except Exception:
                    dz = None

            window_close = enriched.get("ohlc", {}).get("close", 0.0)
            current_price_alert = window_close

            if prior_volumes is None:
                # Chamadas sem snapshot explícito (ex.: testes legados) não leem
                # self.volume_history pós-append para evitar contaminação pela janela atual.
                logging.warning(
                    "⚠️ _process_institutional_alerts chamado sem prior_volumes; "
                    "usando fallback do volume da janela atual."
                )
                prior_vols: Sequence[float] = ()
            else:
                prior_vols = prior_volumes

            avg_vol = (
                sum(prior_vols) / len(prior_vols)
                if len(prior_vols) > 0
                else enriched.get("volume_total", 0.0)
            )

            rec_vols = list(self.volatility_history)

            curr_vol = None
            try:
                if len(self.volatility_history) > 0:
                    curr_vol = self.volatility_history[-1]
            except Exception:
                curr_vol = None

            alerts_list = generate_alerts(
                price=current_price_alert,
                support_resistance=sr,
                current_volume=enriched.get("volume_total", 0.0),
                average_volume=avg_vol,
                current_volatility=curr_vol or 0.0,
                recent_volatilities=rec_vols,
                volume_threshold=3.0,
                tolerance_pct=0.001,
            )

            for alert in alerts_list or []:
                try:
                    atype = alert.get("type", "GENERIC")
                    now_s = time.time()
                    last_ts = self._last_alert_ts.get(atype, 0.0)

                    if now_s - last_ts < self._alert_cooldown_sec:
                        continue

                    self._last_alert_ts[atype] = now_s

                    desc_parts: List[str] = [f"Tipo: {alert.get('type')}"]

                    if "level" in alert:
                        desc_parts.append(
                            f"Nível: {format_price(alert['level'])}"
                        )

                    if "threshold_exceeded" in alert:
                        desc_parts.append(
                            f"Fator: {format_percent(alert['threshold_exceeded'] * 100.0)}"
                        )

                    descricao_alert = " | ".join(desc_parts)

                    print(f"🔔 ALERTA: {descricao_alert}")
                    logging.info(f"🔔 ALERTA: {descricao_alert}")

                    alert_event = {
                        "tipo_evento": "Alerta",
                        "resultado_da_batalha": alert.get("type"),
                        "descricao": descricao_alert,
                        "timestamp": self.time_manager.now_utc_iso(
                            timespec="seconds"
                        ),
                        "severity": alert.get("severity"),
                        "probability": alert.get("probability"),
                        "action": alert.get("action"),
                        "context": {
                            "price": current_price_alert,
                            "volume": enriched.get("volume_total", 0.0),
                            "average_volume": avg_vol,
                            "volatility": curr_vol or 0.0,
                        },
                        "data_context": "real_time",
                    }

                    alert_event["support_resistance"] = sr
                    if dz is not None:
                        alert_event["defense_zones"] = dz

                    alert_event["janela_numero"] = self.window_count
                    alert_event["epoch_ms"] = int(time.time() * 1000)

                    institutional_alert = self._build_institutional_event(
                        alert_event
                    )
                    self.event_saver.save_event(institutional_alert)

                except Exception as e:
                    logging.error(f"Erro ao processar alerta: {e}")

        except Exception as e:
            logging.error(f"Erro ao gerar alertas: {e}")

    # ========================================
    # CALLBACKS DO WEBSOCKET
    # ========================================
    def on_error(self, ws: Any, error: Exception) -> None:
        """Callback para erros de conexão WebSocket."""
        logging.error(
            f"❌ Erro na conexão WebSocket ({self.symbol}): {error}",
            exc_info=True,
        )
        try:
            if hasattr(self.health_monitor, "record_event"):
                self.health_monitor.record_event("ws_error")
            else:
                self.health_monitor.heartbeat("ws_error")
        except Exception as e:
            logging.debug(f"Erro ao registrar evento em on_error: {e}")

    def on_open(self, ws: Any) -> None:
        logging.info(
            f"🚀 Bot iniciado para {self.symbol} - "
            f"Fuso: New York (America/New_York)"
        )
        try:
            _now_ms = int(time.time() * 1000)
            _first_open = self._open_count == 0
            open_info = self.continuity_tracker.on_open(
                at_ms=_now_ms, first_open=_first_open
            )
            self._open_count += 1
            self.connection_epoch = open_info["connection_epoch"]
            # Warmup inicial (primeiro open) e de reconexão usam o mesmo
            # contador, mas a decisão é sempre do carimbo do close.
            self.warming_up = open_info["warmup_remaining"] > 0
            self.warmup_windows_remaining = open_info["warmup_remaining"]
            self.accepting_new_signals = True
            try:
                self._apply_or_defer_flow_begin_segment(
                    self.continuity_tracker.segment_id,
                    self.continuity_tracker.connection_epoch,
                    at_ms=None,
                )
            except Exception as flow_exc:
                logging.debug("begin_segment no on_open falhou: %s", flow_exc)
        except Exception as e:
            logging.warning(f"Falha ao registrar on_open de continuidade: {e}")
        try:
            self.health_monitor.heartbeat("main")
        except Exception as e:
            logging.warning(f"Erro ignorado: {e}")

    def on_close(self, ws: Any, code: int, msg: str) -> None:
        # A parcial pré-disconnect precisa ser persistida ANTES de
        # _on_reconnect/on_open e com a época antiga. Quando o close decorre
        # de shutdown/observação, o motivo é SHUTDOWN_PARTIAL, não reconexão.
        _reason = str(msg or "").strip().lower()
        _shutdown_reasons = {
            "observation_stop",
            "preflight_end",
            "preflight_stop",
            "replay_end",
            "replay_finish",
            "shutdown",
            "stop",
            "graceful_shutdown",
        }
        _flush_kind = (
            FLUSH_SHUTDOWN
            if self.should_stop or _reason in _shutdown_reasons
            else FLUSH_RECONNECT
        )
        try:
            if self.window_data and not self.should_stop:
                self._process_window(flush_kind=_flush_kind)
        finally:
            try:
                _close_at = (
                    self._last_trade_ts_ms
                    if self._last_trade_ts_ms is not None
                    else int(time.time() * 1000)
                )
                self.continuity_tracker.on_close(
                    at_ms=_close_at, reason="ws_close"
                )
            except Exception as exc:
                logging.warning("Falha ao marcar on_close de continuidade: %s", exc)

    # ========================================
    # INITIALIZE (assíncrona)
    # ========================================
    async def initialize(self) -> None:
        """
        Inicialização assíncrona.
        Deve ser chamada APÓS o event loop estar rodando (ex.: dentro do asyncio.run(main())).
        """
        if self._initialized:
            return

        import asyncio
        self._loop = asyncio.get_running_loop()

        # Inicia o buffer de trades com loop já ativo.
        # O start() do AsyncTradeBuffer pode (internamente) criar tasks, mas agora isso é seguro.
        if self.trades_buffer is not None:
            await self.trades_buffer.start()

        # Inicia o WindowProcessor
        windows_min = [1, 5, 15]  # janelas desejadas
        self.window_processor = WindowProcessor(
            symbol=self.symbol,
            windows_minutes=windows_min,
            event_bus=self.event_bus,
            time_manager=self.time_manager,
            logger=logging.getLogger(__name__),
        )
        
        await self.window_processor.start()

        logging.info("✅ WindowProcessor iniciado | windows=%s", windows_min)

        # OnchainUpdater: refresh em background (não-bloqueante; a janela
        # nunca espera rede — lê snapshot, warming_up até o 1º fetch).
        try:
            if getattr(self, "onchain_updater", None) is not None:
                self.onchain_updater.start()
        except Exception as e:
            logging.warning(f"⚠️ Falha ao iniciar OnchainUpdater (não-crítico): {e}")

        # CrossAssetUpdater: mesmo padrão (E3-B).
        try:
            if getattr(self, "cross_asset_updater", None) is not None:
                self.cross_asset_updater.start()
        except Exception as e:
            logging.warning(f"⚠️ Falha ao iniciar CrossAssetUpdater (não-crítico): {e}")

        # P6: CFTC COT em background (não-bloqueante; janela lê read_view).
        try:
            if getattr(self, "cftc_cot_updater", None) is not None:
                self.cftc_cot_updater.start()
        except Exception as e:
            logging.warning(f"⚠️ Falha ao iniciar CftcCotUpdater (não-crítico): {e}")

        # Pre-popular histórico OHLC para habilitar indicadores avançados imediatamente
        await self._prefetch_ohlc_history()

        # Background task: re-sync periódico com Binance (non-blocking)
        self._periodic_sync_task = asyncio.create_task(
            self.time_manager.periodic_sync(600)
        )

        # Subscrição do ShadowPaperRuntime ao EventBus (Gate C3-C-B3-B)
        if (
            self.paper_shadow_status == "RUNNING"
            and self.shadow_runtime is not None
            and not self._shadow_subscribed
        ):
            self.event_bus.subscribe("signal", self.shadow_runtime.on_signal)
            self._shadow_subscribed = True
            logging.info("✅ ShadowPaperRuntime subscrito no EventBus para o evento 'signal'")

        # Telemetria de Liquidação Binance USD-M (P2-D2 / C1)
        if getattr(config, "BINANCE_LIQUIDATION_STREAM_ENABLED", False) or self.liquidation_stream_enabled:
            try:
                from fetchers.binance_liquidation_stream import BinanceLiquidationListener
                self.liquidation_listener = BinanceLiquidationListener(symbol=self.symbol)
                self.liquidation_listener.start(loop=self._loop)
                logging.info(f"✅ BinanceLiquidationListener iniciado para {self.symbol} (stream dedicado)")
                if hasattr(self, "health_monitor") and self.health_monitor is not None:
                    self.health_monitor.record_event(
                        "liquidation_stream_status",
                        {"status": "started", "symbol": self.symbol},
                    )
            except Exception as e_liq:
                logging.warning(f"⚠️ Falha ao iniciar BinanceLiquidationListener (não-crítico): {e_liq}")
                self.liquidation_listener = None
        else:
            self.liquidation_listener = None

        self._initialized = True

    async def _prefetch_ohlc_history(self) -> None:
        """
        Pré-carrega pattern_ohlc_history com klines de 1m do Binance Futures
        desde 00:00 UTC (sessão completa, paginado) + últimos 200 no deque.
        Habilita Hurst, Kalman, Shannon, Regressão, Fourier, Fractal, Monte Carlo
        imediatamente (sem aguardar acumulação orgânica de 100-200 janelas).
        Também alimenta o SessionVWAPTracker com a sessão (dedup interno
        impede duplicação quando as janelas reenviarem as mesmas barras).
        Candle ainda aberto NUNCA entra como fechado. Falha parcial resulta
        em sessão PARTIAL (nunca FULL silencioso); falha total mantém o
        comportamento legado (warmup orgânico).
        """
        import aiohttp as _aiohttp
        from institutional.session_vwap import get_utc_session_start_ms
        url = "https://fapi.binance.com/fapi/v1/klines"
        try:
            now_ms = int(time.time() * 1000)
            session_start = get_utc_session_start_ms(now_ms)
            # Último minuto FECHADO (o minuto corrente ainda está formando).
            last_closed_open = (now_ms // 60000 - 1) * 60000
            all_klines: list = []
            async with _aiohttp.ClientSession() as _sess:
                cursor = session_start
                # Paginação limit=1000: 1 request até ~16h40, 2 requests/dia máx.
                while cursor <= last_closed_open:
                    params = {"symbol": self.symbol, "interval": "1m",
                              "startTime": cursor, "endTime": last_closed_open + 59999,
                              "limit": 1000}
                    async with _sess.get(url, params=params,
                                         timeout=_aiohttp.ClientTimeout(total=15)) as resp:
                        if resp.status != 200:
                            logging.warning(
                                "⚠️  OHLC prefetch HTTP %s (parcial com %d barras)",
                                resp.status, len(all_klines),
                            )
                            break
                        data = await resp.json()
                    if not isinstance(data, list) or not data:
                        break
                    # Nunca incluir candle ainda aberto como fechado.
                    all_klines.extend([k for k in data if int(k[0]) <= last_closed_open])
                    last_ts = int(data[-1][0])
                    if last_ts <= cursor or len(data) < 1000:
                        break
                    cursor = last_ts + 60000
            for k in all_klines:
                self.pattern_ohlc_history.append({
                    "timestamp": int(k[0]),
                    "open_time": int(k[0]),
                    "close_time": int(k[6]),
                    "open": float(k[1]),
                    "high": float(k[2]),
                    "low": float(k[3]),
                    "close": float(k[4]),
                    "volume": float(k[5]),
                    "timeframe": "1m",
                    "is_closed": True,
                })
            logging.info(
                "✅ OHLC history pré-carregado: %d barras 1m desde 00:00 UTC "
                "(deque: últimas %d; indicadores avançados e market structure ativos)",
                len(all_klines), len(self.pattern_ohlc_history),
            )
            # Prepara o tracker da sessão (idempotente via dedup por timestamp).
            try:
                tracker = getattr(
                    getattr(self, "institutional_analytics", None),
                    "session_vwap_tracker", None,
                )
                if tracker is not None and all_klines:
                    tracker.update_batch([
                        {"open_time": int(k[0]), "high": float(k[2]),
                         "low": float(k[3]), "close": float(k[4]),
                         "volume": float(k[5])}
                        for k in all_klines
                    ])
                    logging.info(
                        "✅ Session VWAP bootstrap: %d barras desde 00:00 UTC",
                        len(all_klines),
                    )
            except Exception as _e2:
                logging.warning("⚠️  Session VWAP bootstrap falhou (não-crítico): %s", _e2)
        except Exception as _e:
            logging.warning("⚠️  OHLC prefetch falhou (não-crítico): %s", _e)

    # ========================================
    # SHUTDOWN (assíncrono)
    # ========================================
    async def shutdown(self) -> None:
        """Shutdown limpo (chamar com await, dentro do loop). Idempotente."""
        if self._shutdown_async_lock is None:
            self._shutdown_async_lock = asyncio.Lock()
        if not hasattr(self, "_shutdown_completed_event") or self._shutdown_completed_event is None:
            self._shutdown_completed_event = asyncio.Event()

        should_wait = False
        async with self._shutdown_async_lock:
            if self._is_shutdown:
                should_wait = True
            else:
                self._is_shutdown = True

                # Marcar cleanup iniciado para evitar handler duplicado (atexit/signal)
                try:
                    with self._cleanup_lock:
                        self._cleanup_started.set()
                        self.is_cleaning_up = True
                except Exception:
                    pass

                self.should_stop = True

                # Observabilidade final da deduplicação (não há mais ingestão
                # após should_stop=True, então o snapshot é estável).
                try:
                    dedup_stats = self.trade_deduplicator.stats()
                    if any(
                        dedup_stats.get(key, 0) > 0
                        for key in (
                            "accepted",
                            "duplicates",
                            "rejected_out_of_window",
                            "missing_id",
                            "invalid_id",
                        )
                    ):
                        logging.info(
                            "event=trade_dedup_final accepted=%d "
                            "accepted_with_id=%d accepted_out_of_order=%d "
                            "duplicates=%d rejected_out_of_window=%d "
                            "missing_id=%d invalid_id=%d streams=%d "
                            "retained_ids=%d",
                            dedup_stats["accepted"],
                            dedup_stats["accepted_with_id"],
                            dedup_stats["accepted_out_of_order"],
                            dedup_stats["duplicates"],
                            dedup_stats["rejected_out_of_window"],
                            dedup_stats["missing_id"],
                            dedup_stats["invalid_id"],
                            dedup_stats["streams"],
                            dedup_stats["retained_ids"],
                        )
                except Exception as e_dedup_stats:
                    logging.debug(
                        "Falha ao registrar estatísticas finais de dedup: %s",
                        e_dedup_stats,
                    )

                # Cancela periodic_sync task
                if hasattr(self, "_periodic_sync_task") and self._periodic_sync_task:
                    self._periodic_sync_task.cancel()

        if should_wait:
            logging.debug("Bot já foi encerrado (shutdown idempotente), aguardando conclusão se em andamento...")
            if not self._shutdown_completed_event.is_set():
                await self._shutdown_completed_event.wait()
            return

        cancelled_during_stop: Optional[asyncio.CancelledError] = None
        try:
            # 0) Fecha novas decisões e persiste a parcial de shutdown antes
            # de parar geradores/fila. A janela parcial nunca é descartada em
            # silêncio; se a fila não aceitar, fica registrada em window_drops.
            self.accepting_new_signals = False
            try:
                if self.window_data:
                    _submitted = self._process_window(
                        flush_kind=FLUSH_SHUTDOWN,
                        blocking=True,
                    )
                    self._final_partial_submitted = bool(
                        self._final_partial_submitted or (_submitted is True)
                    )
                else:
                    self._final_partial_submitted = bool(
                        self._final_partial_submitted
                    )
                await self.wait_for_pending_window_closes()
            except Exception as e_partial:
                logging.error("Falha ao submeter parcial de shutdown: %s", e_partial)

            # 1) Para geradores de trabalho primeiro
            try:
                if self.connection_manager:
                    try:
                        self.connection_manager.should_stop = True
                    except Exception:
                        pass
                    try:
                        await self.connection_manager.disconnect()
                    except Exception:
                        pass
            except Exception:
                pass

            try:
                if self.trades_buffer is not None:
                    await self.trades_buffer.stop()
            except Exception as e:
                logging.warning(f"Falha ao parar trade buffer: {e}")

            try:
                if self.window_processor:
                    await self.window_processor.stop()
            except Exception as e:
                logging.warning(f"Falha ao parar WindowProcessor: {e}")

            # 1.1) Sumário de shutdown com qualidade explícita. Nunca rotular
            # CLEAN_STOP quando houve parcial, warmup, lacuna aberta ou drop.
            try:
                open_incidents = [
                    i
                    for i in self.continuity_tracker.incidents_snapshot()
                    if i.get("status") == "OPEN"
                ]
                queue_pending = 0
                queue_drained = True
                if self.window_processor is not None:
                    queue_pending = int(self.window_processor._queue.qsize())
                    queue_drained = queue_pending == 0
                warmup_active = bool(
                    self.continuity_tracker.snapshot().get("warmup_remaining", 0)
                )
                last_quality = self._last_window_quality
                clean_stop = bool(
                    not self._final_partial_submitted
                    and not warmup_active
                    and not open_incidents
                    and queue_pending == 0
                    and queue_drained
                    and not self._window_drops
                )
                stop_reason = "CLEAN"
                shutdown_quality_reasons: List[str] = []
                if self._final_partial_submitted:
                    shutdown_quality_reasons.append("SHUTDOWN_PARTIAL")
                if open_incidents:
                    shutdown_quality_reasons.append("STREAM_GAP")
                if warmup_active:
                    shutdown_quality_reasons.append("WARMUP")
                if self._window_drops:
                    shutdown_quality_reasons.append("QUEUE_DROP")
                if not queue_drained or queue_pending > 0:
                    shutdown_quality_reasons.append("PENDING_WINDOWS")
                if shutdown_quality_reasons:
                    stop_reason = shutdown_quality_reasons[0]
                self._shutdown_summary = {
                    "clean_stop": clean_stop,
                    "stop_reason": stop_reason,
                    "shutdown_quality_reasons": shutdown_quality_reasons,
                    "final_partial_submitted": bool(self._final_partial_submitted),
                    "coverage_end_ms": (
                        last_quality.coverage.get("last_trade_ts")
                        if last_quality is not None
                        else None
                    ),
                    "last_window_uid": (
                        last_quality.window_uid if last_quality is not None else None
                    ),
                    "pending_windows": queue_pending,
                    "open_incident_ids": [i.get("incident_id") for i in open_incidents],
                    "warmup_active": warmup_active,
                    "queue_drained": queue_drained,
                    "event_saver_incomplete": False,
                    "window_drops": list(self._window_drops),
                }
                try:
                    saver = getattr(self, "event_saver", None)
                    if saver is not None:
                        saver.save_event(
                            {
                                "tipo_evento": "SHUTDOWN_SUMMARY",
                                "symbol": self.symbol,
                                **self._shutdown_summary,
                            }
                        )
                    ledger = self._paper_ledger()
                    if ledger is not None and hasattr(ledger, "record_shutdown_summary"):
                        ledger.record_shutdown_summary(
                            {"symbol": self.symbol, **self._shutdown_summary}
                        )
                except Exception as save_exc:
                    logging.warning(
                        "Falha ao persistir shutdown_summary: %s", save_exc
                    )
                logging.info(
                    "event=shutdown_summary clean_stop=%s reason=%s partial=%s "
                    "pending=%d open_incidents=%d",
                    clean_stop,
                    stop_reason,
                    self._final_partial_submitted,
                    queue_pending,
                    len(open_incidents),
                )
            except Exception as summary_exc:
                logging.warning("Falha ao montar shutdown_summary: %s", summary_exc)

            # 2) Fecha IA (async) antes do loop encerrar
            try:
                if self.ai_analyzer is not None:
                    if hasattr(self.ai_analyzer, "aclose"):
                        await self.ai_analyzer.aclose()
                    elif hasattr(self.ai_analyzer, "close"):
                        self.ai_analyzer.close()
            except Exception as e:
                logging.warning(f"Falha ao fechar AI Analyzer: {e}")

            # 3) Componentes síncronos
            try:
                if self.context_collector:
                    self.context_collector.stop()
            except Exception:
                pass

            try:
                if getattr(self, "onchain_updater", None) is not None:
                    self.onchain_updater.stop()
            except Exception:
                pass

            try:
                if getattr(self, "cross_asset_updater", None) is not None:
                    self.cross_asset_updater.stop()
            except Exception:
                pass

            try:
                if getattr(self, "cftc_cot_updater", None) is not None:
                    self.cftc_cot_updater.stop()
            except Exception:
                pass

            # PF-M3: ownership explícito das sessões MacroDataProvider.
            # Consumidores (onchain/cross/context) já parados acima; para o
            # MacroUpdateService e SÓ ENTÃO fecha as sessões. close_all_sessions
            # é idempotente, tolera sessão já fechada, esvazia o registry e
            # recria sob demanda (_get_session) se houver fetch tardio.
            try:
                from fetchers.macro_update_service import stop_macro_service
                await stop_macro_service()
            except Exception:
                pass

            try:
                from fetchers.macro_data_provider import get_macro_provider
                await get_macro_provider().close_all_sessions()
            except Exception:
                pass

            # Shadow Paper Trading Shutdown (Gate C3-C-B3-B)
            try:
                if getattr(self, "shadow_runtime", None) is not None:
                    self.shadow_runtime.shutdown()
            except Exception as e:
                logging.warning(f"Falha ao encerrar shadow_runtime: {e}")

            # Shadow Effort/Response Transport Shutdown (Gate C1 Hardening)
            try:
                from flow_analyzer.effort_response_transport import ShadowAsyncTransport
                shadow_transport = ShadowAsyncTransport.get_if_initialized()
                if shadow_transport is not None:
                    shadow_transport.close(timeout=5.0)
                    logging.info("✅ ShadowAsyncTransport drenado e encerrado com sucesso.")
            except Exception as e_shadow:
                logging.warning(f"Falha ao encerrar ShadowAsyncTransport: {e_shadow}")

            # Fechamento do BinanceLiquidationListener (P2-D2 / C1)
            try:
                if hasattr(self, "liquidation_listener") and self.liquidation_listener is not None:
                    await self.liquidation_listener.stop()
                    logging.info("✅ BinanceLiquidationListener encerrado com sucesso.")
            except Exception as e_liq:
                logging.warning(f"Falha ao encerrar BinanceLiquidationListener: {e_liq}")
            finally:
                self.liquidation_listener = None

            try:
                if hasattr(self, "event_bus") and self.event_bus:
                    self.event_bus.shutdown()
            except Exception:
                pass

            try:
                if hasattr(self, "health_monitor") and self.health_monitor:
                    self.health_monitor.stop()
            except Exception:
                pass

            # Gate G3-B: Parada assíncrona do EventSaver fora do event loop
            stop_task: Optional[asyncio.Task] = None
            if (
                hasattr(self, "event_saver")
                and self.event_saver
                and hasattr(self.event_saver, "stop")
            ):
                try:
                    import inspect

                    stop_fn = self.event_saver.stop
                    stop_kwargs: Dict[str, Any] = {}
                    try:
                        sig = inspect.signature(stop_fn)
                        if "shutdown_context" in sig.parameters:
                            stop_kwargs["shutdown_context"] = {
                                **self._shutdown_summary,
                                "already_persisted": True,
                            }
                        if "clean_stop" in sig.parameters and self._shutdown_summary:
                            stop_kwargs["clean_stop"] = bool(
                                self._shutdown_summary.get("clean_stop", False)
                            )
                    except (TypeError, ValueError):
                        pass

                    if asyncio.iscoroutinefunction(stop_fn):
                        stop_coro = stop_fn(**stop_kwargs)
                    else:
                        stop_coro = asyncio.to_thread(stop_fn, **stop_kwargs)
                    stop_task = asyncio.create_task(stop_coro)
                except Exception as e_sub:
                    logging.warning(f"Falha ao agendar parada do EventSaver: {e_sub}")

            if stop_task is not None:
                try:
                    await asyncio.shield(stop_task)
                except asyncio.CancelledError as ce:
                    cancelled_during_stop = ce
                    logging.warning("⚠️ Cancelamento recebido durante EventSaver.stop; aguardando conclusão real da tarefa...")
                    while not stop_task.done():
                        try:
                            await asyncio.shield(stop_task)
                        except asyncio.CancelledError as repeated_ce:
                            cancelled_during_stop = repeated_ce
                            logging.warning("⚠️ Cancelamento repetido recebido durante aguardo de EventSaver.stop.")
                        except Exception as e_task_exc:
                            logging.warning(f"Falha ao parar EventSaver sob cancelamento: {e_task_exc}")
                            break
                except Exception as e:
                    logging.warning(f"Falha ao parar EventSaver: {e}")

            # 4) Encerrar serviço L2 contínuo cooperativamente (se habilitado)
            try:
                l2_svc = getattr(self, "l2_service", None)
                if l2_svc is not None:
                    await l2_svc.stream.stop()
                l2_task = getattr(self, "_l2_task", None)
                if l2_task is not None and not l2_task.done():
                    l2_task.cancel()
                    try:
                        await asyncio.wait_for(l2_task, timeout=2.0)
                    except (asyncio.CancelledError, asyncio.TimeoutError):
                        pass
                self._l2_task = None
            except Exception as e:
                logging.debug(f"Falha ao parar L2MicrostructureService: {e}")

            # 5) Encerrar loop asyncio dedicado do OrderBookAnalyzer + executor
            try:
                if (
                    hasattr(self, "orderbook_analyzer")
                    and self.orderbook_analyzer
                    and hasattr(self.orderbook_analyzer, "close")
                ):
                    # Aguarda a corrotina de fechamento do OrderBookAnalyzer
                    await self.orderbook_analyzer.close()
            except Exception as e:
                logging.debug(f"Falha ao fechar OrderBookAnalyzer: {e}")

            try:
                if hasattr(self, "_async_loop"):
                    try:
                        self._async_loop.call_soon_threadsafe(self._async_loop.stop)
                    except Exception:
                        pass
                    try:
                        if hasattr(self, "_async_loop_thread"):
                            self._async_loop_thread.join(timeout=2.0)
                    except Exception:
                        pass
            except Exception:
                pass

            try:
                if hasattr(self, "_async_executor") and self._async_executor:
                    self._async_executor.shutdown(wait=True, cancel_futures=True)
            except Exception:
                pass

            try:
                if hasattr(self, "feature_store") and self.feature_store is not None:
                    self.feature_store.close()
            except Exception:
                pass

            try:
                if hasattr(self, "_raw_trades_file") and self._raw_trades_file is not None:
                    with self._raw_trades_lock:
                        self._raw_trades_file.flush()
                        self._raw_trades_file.close()
                        self._raw_trades_file = None
                    logging.info("💾 Arquivo de dump de trades brutos encerrado com sucesso.")
            except Exception:
                pass
        finally:
            if hasattr(self, "_shutdown_completed_event") and self._shutdown_completed_event is not None:
                self._shutdown_completed_event.set()

        if cancelled_during_stop is not None:
            raise cancelled_during_stop

    def shutdown_sync(self):
        """
        Shutdown síncrono (somente se for chamado fora do event loop / em outra thread).
        Retorna um Future do concurrent.futures.
        """
        import asyncio

        if self._loop is None:
            raise RuntimeError("Loop não definido: initialize() não foi executado")

        if self.trades_buffer is None:
            return None

        return asyncio.run_coroutine_threadsafe(self.trades_buffer.stop(), self._loop)

    # ========================================
    # RUN (versão assíncrona)
    # ========================================
    async def run(self) -> None:
        """
        Loop principal assíncrono do bot.

        Fica bloqueado enquanto o WebSocket estiver ativo.
        """
        try:
            self.context_collector.start()
            await self.initialize()
            
            logging.info(
                "🎯 Iniciando Enhanced Market Bot v2.3.2 "
                "(modo assíncrono, refatorado em módulos)..."
            )
            print("═" * 80)

            # Inicia stream L2 contínuo cooperativo apenas quando opt-in habilitado
            if getattr(self, "l2_service", None) is not None and getattr(self, "_l2_task", None) is None:
                self._l2_task = asyncio.create_task(
                    self.l2_service.stream.run(),
                    name=f"l2_stream_{self.symbol}",
                )

            # RobustConnectionManager agora é totalmente assíncrono (aiohttp)
            await self.connection_manager.connect()

        except KeyboardInterrupt:
            logging.info("⏹️ Bot interrompido pelo usuário.")
        except Exception as e:
            logging.critical(
                f"❌ Erro crítico ao executar o bot: {e}",
                exc_info=True,
            )
            raise
        finally:
            # Garante que o gerenciador de conexão pare e feche o WS
            try:
                self.connection_manager.should_stop = True
            except Exception as e:
                logging.warning(f"Erro ignorado: {e}")

            try:
                # disconnect é async; aqui ainda estamos dentro do event loop
                await self.connection_manager.disconnect()
            except Exception as e:
                logging.error(
                    f"❌ Erro ao desconectar Connection Manager no run(): {e}",
                    exc_info=True,
                )

            await self.shutdown()
