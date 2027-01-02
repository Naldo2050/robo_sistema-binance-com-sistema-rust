# windows/window_processor.py
# -*- coding: utf-8 -*-

"""
Processamento de janela do EnhancedMarketBot.

CÓPIA FIEL do método EnhancedMarketBot._process_window do arquivo
market_orchestrator.py original, apenas movido para este módulo e
trocando `self` por `bot`.

Nenhuma lógica foi alterada.

═══════════════════════════════════════════════════════════════════════════════
ONDE JANELAS SÃO CRIADAS:
────────────────────────────────────────────────────────────────────────────────
As janelas são CRIADAS no arquivo principal: market_orchestrator/market_orchestrator.py

1. Definição da janela (linha ~744-750):
   - `window_end_ms` é inicializado com `_next_boundary_ms(T)` quando chega o primeiro trade
   - Quando `T >= window_end_ms`, a janela é FECHADA e uma nova é calculada

2. O método `_next_boundary_ms(T)` calcula o próximo limite de janela baseado no
   timestamp do trade e no tamanho da janela (`window_ms`)

3. O método `_process_window()` é CHAMADO quando a janela é fechada
   - Este método (em window_processor.py) processa todos os trades acumulados

4. As variáveis de estado das janelas estão em market_orchestrator.py:
   - `self.window_end_ms` (linha 274): timestamp de fechamento da janela
   - `self.window_data` (linha 274): lista de trades na janela atual
   - `self.window_count` (linha 275): contador de janelas processadas

5. O WindowProcessor (esta classe) é apenas um WRAPPER assíncrono que gerencia
   o processamento de janelas, mas a CRIAÇÃO real acontece no método
   `_on_message` do EnhancedMarketBot.
═══════════════════════════════════════════════════════════════════════════════
"""

import asyncio
import inspect
import logging
import os
import queue
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import config

from ..orderbook.orderbook_wrapper import (
    fetch_orderbook_with_retry,
    stamp_orderbook_freshness,
)
from data_pipeline import DataPipeline
from data_processing.data_handler import (
    SharedSignalWindow,
    create_absorption_event,
    create_exhaustion_event,
)
from orderbook_core.structured_logging import StructuredLogger
from orderbook_core.tracing_utils import TracerWrapper
from core.state_manager import StateManager
from common.json_safe import is_non_finite_number
from ..continuity import WindowEnvelope
from common.continuity_quality import ContinuityQuality


# Última janela processada com sucesso (epoch seconds) — usada pelo
# health check do container via gauge trading_last_window_processed_age_seconds.
last_window_processed_ts: float = 0.0


def _window_cancelled(cancel_event: Optional[threading.Event]) -> bool:
    """Retorna True se a execução da janela foi sinalizada como expirada ou cancelada."""
    return cancel_event is not None and cancel_event.is_set()


class WindowProcessor:
    """
    Processador de janelas para o EnhancedMarketBot.
    
    Gerencia o processamento de janelas de tempo e mantém um ticker
    interno para processamento periódico.
    """
    
    def __init__(
        self,
        symbol: str,
        windows_minutes: List[int],
        event_bus: Any,
        time_manager: Any,
        logger: Optional[logging.Logger] = None,
        queue_maxsize: int = 32,
        worker_delay_ms: int = 0,
        queue_blocking: bool = False,
        queue_block_timeout_s: float = 15.0,
    ):
        self.symbol = symbol
        self.windows_minutes = windows_minutes
        self.event_bus = event_bus
        self.time_manager = time_manager
        self.logger = logger or logging.getLogger(__name__)
        self.queue_maxsize = max(1, int(queue_maxsize))
        self.worker_delay_ms = max(0, int(worker_delay_ms))
        self.queue_blocking = bool(queue_blocking)
        self.queue_block_timeout_s = max(0.1, float(queue_block_timeout_s))

        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._ticker_task: Optional[asyncio.Task] = None
        self._queue: "queue.Queue[Optional[Tuple[Any, WindowEnvelope]]]" = queue.Queue(
            maxsize=self.queue_maxsize
        )
        self._worker_stop = threading.Event()
        self._worker_thread: Optional[threading.Thread] = None

        self.window_count = 0
        self.windows_dropped_total = 0
        self.queue_block_timeouts_total = 0
        self.window_processing_lag_ms = 0
        self._shutdown_event = asyncio.Event()
        self._active_cancel_event: Optional[threading.Event] = None
        self._active_cancel_lock = threading.Lock()

    @property
    def window_queue_depth(self) -> int:
        return self._queue.qsize()
        
    async def start(self) -> None:
        """Inicia o WindowProcessor criando tarefas internas."""
        if self._running:
            self.logger.warning("WindowProcessor já está rodando")
            return
            
        self._running = True
        self._shutdown_event.clear()
        self._worker_stop.clear()

        if self._worker_thread is None or not self._worker_thread.is_alive():
            self._worker_thread = threading.Thread(
                target=self._worker_loop,
                name=f"window_processor_{self.symbol}",
                daemon=True,
            )
            self._worker_thread.start()
        
        # Cria tarefa para processamento de janelas
        self._task = asyncio.create_task(self._run())
        
        # Cria ticker para processamento periódico (se necessário)
        self._ticker_task = asyncio.create_task(self._ticker())
        
        self.logger.info(f"✅ WindowProcessor iniciado para {self.symbol} com janelas={self.windows_minutes}")
        
    async def stop(self) -> None:
        """Para o WindowProcessor e cancela todas as tarefas."""
        if not self._running:
            return
            
        self.logger.info("🛑 Parando WindowProcessor...")
        
        self._running = False
        self._shutdown_event.set()
        self._worker_stop.set()

        with self._active_cancel_lock:
            if self._active_cancel_event is not None:
                self._active_cancel_event.set()

        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass

        if self._worker_thread and self._worker_thread.is_alive():
            self._worker_thread.join(timeout=15.0)
            if self._worker_thread.is_alive():
                self.logger.warning("Timeout ao aguardar worker de janelas finalizar")
        self._worker_thread = None
        
        # Cancela tarefas
        tasks = [self._task, self._ticker_task]
        for task in tasks:
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        
        self.logger.info("✅ WindowProcessor parado")
        
    async def _run(self) -> None:
        """Loop principal do processador de janelas."""
        try:
            while self._running:
                await asyncio.sleep(1.0)  # Check every second
                # Aqui seria implementado o processamento periódico se necessário
        except asyncio.CancelledError:
            pass
        except Exception as e:
            self.logger.error(f"Erro no loop do WindowProcessor: {e}")
            
    async def _ticker(self) -> None:
        """Ticker para processamento periódico."""
        try:
            while self._running:
                await asyncio.sleep(60.0)  # Check every minute
                # Aqui seria implementado o processamento periódico se necessário
        except asyncio.CancelledError:
            pass
        except Exception as e:
            self.logger.error(f"Erro no ticker do WindowProcessor: {e}")

    def submit_window(
        self,
        bot: Any,
        window: Any,
        close_ms: Optional[int] = None,
        blocking: Optional[bool] = None,
        timeout: Optional[float] = None,
    ) -> bool:
        """Enfileira um :class:`WindowEnvelope` já carimbado.

        Compatibilidade: aceita ``(bot, window_data, close_ms)`` legado, mas
        nesse caso constrói um envelope fail-closed (UNKNOWN se não houver
        tracker). Nunca processa a janela em linha no event loop.
        """
        if isinstance(window, WindowEnvelope):
            envelope = window
        else:
            if not window or close_ms is None:
                return False
            snapshot = tuple(
                dict(trade) for trade in window if isinstance(trade, dict)
            )
            close_i = int(close_ms)
            open_i = close_i - int(getattr(bot, "window_ms", 60_000))
            quality = None
            tracker = getattr(bot, "continuity_tracker", None)
            if tracker is not None:
                try:
                    flow_checkpoint = bot.flow_analyzer.capture_checkpoint(
                        close_i,
                        connection_epoch=tracker.connection_epoch,
                        segment_id=tracker.segment_id,
                    )
                except Exception:
                    flow_checkpoint = None
                quality = tracker.stamp_close(
                    open_ms=open_i,
                    close_ms=close_i,
                    trades=snapshot,
                    flow_checkpoint=flow_checkpoint,
                )
            if quality is None:
                quality = ContinuityQuality.unknown(
                    context={"window_data": len(snapshot), "close_ms": close_i},
                    reason="legacy_submit_without_tracker",
                )
            with getattr(bot, "_enqueue_lock", threading.Lock()):
                seq = int(getattr(bot, "_enqueue_seq", 0)) + 1
                try:
                    bot._enqueue_seq = seq
                except Exception:
                    pass
            from orderbook_core.l2_runtime import get_process_monotonic_clock_domain

            envelope = WindowEnvelope(
                window_uid=quality.window_uid,
                symbol=str(getattr(bot, "symbol", self.symbol)),
                source=str(getattr(tracker, "source", "fut_agg")),
                connection_epoch=quality.connection_epoch,
                segment_id=quality.segment_id,
                close_ms=close_i,
                open_ms=open_i,
                closed_at_ms=quality.closed_at_ms or close_i,
                trades=snapshot,
                quality=quality,
                enqueue_seq=seq,
                detected_at_mono_ns=time.monotonic_ns(),
                detected_at_clock_domain=get_process_monotonic_clock_domain(),
            )

        effective_blocking = (
            self.queue_blocking if blocking is None else (bool(blocking) or self.queue_blocking)
        )
        effective_timeout = (
            self.queue_block_timeout_s if timeout is None else float(timeout)
        )
        try:
            if effective_blocking:
                self._queue.put((bot, envelope), timeout=effective_timeout)
            else:
                self._queue.put_nowait((bot, envelope))
        except queue.Full:
            self.windows_dropped_total += 1
            if effective_blocking:
                self.queue_block_timeouts_total += 1
                self.logger.error(
                    "WINDOW_QUEUE_BLOCK_TIMEOUT (%ss) aguardando vaga na fila (%d pendentes); envelope %s recusado.",
                    effective_timeout,
                    self._queue.qsize(),
                    envelope.window_uid,
                )
            else:
                self.logger.warning(
                    "Fila de janelas cheia (%d pendentes); envelope %s recusado.",
                    self._queue.qsize(),
                    envelope.window_uid,
                )
            return False

        backlog = self._queue.qsize()
        if backlog >= 3:
            self.logger.warning("Backlog de janelas pendentes: %d", backlog)
        return True

    def _worker_loop(self) -> None:
        """Worker dedicado para tirar processamento pesado do caminho do WebSocket."""
        import concurrent.futures

        while not self._worker_stop.is_set() or not self._queue.empty():
            try:
                item = self._queue.get(timeout=0.25)
            except queue.Empty:
                continue

            if item is None:
                self._queue.task_done()
                continue

            legacy_3tuple = False
            if isinstance(item, tuple) and len(item) == 3:
                bot, envelope, close_ms = item
                closed_at_ms = int(close_ms or 0)
                legacy_3tuple = True
            else:
                bot, envelope = item
                close_ms = envelope.close_ms
                closed_at_ms = int(getattr(envelope, "closed_at_ms", 0) or close_ms or 0)

            if self.worker_delay_ms > 0:
                time.sleep(self.worker_delay_ms / 1000.0)
            try:
                self.window_processing_lag_ms = max(
                    0, int(time.time() * 1000) - closed_at_ms
                )
            except Exception:
                self.window_processing_lag_ms = 0
            cancel_event = threading.Event()
            with self._active_cancel_lock:
                self._active_cancel_event = cancel_event

            executor: Optional[concurrent.futures.ThreadPoolExecutor] = None
            is_timeout = False
            try:
                start_time = time.perf_counter()
                try:
                    executor = concurrent.futures.ThreadPoolExecutor(
                        max_workers=1,
                        thread_name_prefix=f"win_exec_{self.symbol}",
                    )
                    if legacy_3tuple:
                        future = executor.submit(
                            process_window_snapshot,
                            bot,
                            envelope,
                            close_ms,
                            cancel_event=cancel_event,
                        )
                    else:
                        use_legacy_call = False
                        if isinstance(envelope, WindowEnvelope):
                            try:
                                params = list(inspect.signature(process_window_snapshot).parameters.values())
                                if (
                                    len(params) >= 3
                                    and params[2].default is inspect.Parameter.empty
                                    and params[2].kind
                                    in (
                                        inspect.Parameter.POSITIONAL_ONLY,
                                        inspect.Parameter.POSITIONAL_OR_KEYWORD,
                                    )
                                ):
                                    use_legacy_call = True
                            except (TypeError, ValueError):
                                pass
                        if use_legacy_call:
                            future = executor.submit(
                                process_window_snapshot,
                                bot,
                                list(envelope.trades),
                                close_ms,
                                cancel_event=cancel_event,
                            )
                        else:
                            future = executor.submit(
                                process_window_snapshot,
                                bot,
                                envelope,
                                cancel_event=cancel_event,
                            )
                    try:
                        future.result(timeout=45.0)
                        elapsed = time.perf_counter() - start_time
                        logging.info(
                            "✅ Janela #%d processada em %.2fs (close_ms=%d)",
                            self.window_count + 1, elapsed, close_ms
                        )
                        self.window_count += 1
                    except concurrent.futures.TimeoutError:
                        is_timeout = True
                        cancel_event.set()
                        self.logger.error(
                            "⏰ TIMEOUT: Janela demorou >45s para processar. Pulando. (Possível trava na IA)"
                        )
                finally:
                    if executor is not None:
                        try:
                            if is_timeout:
                                executor.shutdown(wait=False, cancel_futures=True)
                            else:
                                executor.shutdown(wait=True, cancel_futures=True)
                        except Exception as shut_err:
                            self.logger.debug(f"Falha ao fechar executor de janela: {shut_err}")
            except Exception as e:
                self.logger.error(f"Erro no worker de janelas: {e}", exc_info=True)
            finally:
                with self._active_cancel_lock:
                    if self._active_cancel_event is cancel_event:
                        self._active_cancel_event = None
                self._queue.task_done()


def _finite_or_skip(value):
    """Número finito ou None (ausente/inválido/não-finito).

    Alinhado à política canônica common/json_safe. Usado para NÃO
    transformar ausência em observação fabricada (B-P0-3).
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value if not is_non_finite_number(value) else None
    return None


def _ext_node(ext: Dict[str, Any], name: str) -> Dict[str, Any]:
    """Nó external real (UPPERCASE do produtor; fallback legado lowercase)."""
    node = ext.get(name.upper(), None)
    if node is None:
        node = ext.get(name.lower(), None)
    return node if isinstance(node, dict) else {}


def _populate_window_state(
    ws, enriched: Dict[str, Any],
    flow_metrics: Dict[str, Any],
    ob_event: Dict[str, Any],
    macro_context: Dict[str, Any],
    total_buy_volume: float,
    total_sell_volume: float,
) -> None:
    """Popula WindowState com dados do pipeline enrich + context."""
    # WindowState é apenas type hint, importado no TYPE_CHECKING

    # --- Price ---
    ohlc = enriched.get("ohlc", {})
    ws.price.open = float(ohlc.get("open", 0))
    ws.price.high = float(ohlc.get("high", 0))
    ws.price.low = float(ohlc.get("low", 0))
    ws.price.close = float(ohlc.get("close", 0))
    ws.price.vwap = float(ohlc.get("vwap", 0))

    # --- Volume ---
    ws.volume.total = float(enriched.get("volume_total", 0))
    ws.volume.buy = total_buy_volume
    ws.volume.sell = total_sell_volume
    ws.volume.delta = total_buy_volume - total_sell_volume
    ws.volume.num_trades = int(enriched.get("num_trades", 0))
    ws.mark_written("pipeline")

    # --- OrderBook ---
    ob = ob_event if isinstance(ob_event, dict) else {}
    ws.orderbook.bid_depth_usd = float(ob.get("bid_depth_usd", 0))
    ws.orderbook.ask_depth_usd = float(ob.get("ask_depth_usd", 0))
    ws.orderbook.imbalance = float(ob.get("imbalance", 0))
    ws.orderbook.spread_bps = float(ob.get("spread_bps", 0))
    ws.orderbook.is_valid = bool(ob.get("is_valid", True))
    ws.orderbook.data_source = ob.get("data_quality", {}).get("data_source", "unknown")
    ws.mark_written("orderbook")

    # --- Flow ---
    # B-P0-3: produtor emite aninhado em order_flow (flow_imbalance,
    # buy_sell_ratio{buy_sell_ratio,pressure}); leitura top-level anterior
    # retornava SEMPRE os defaults (0/1.0/NEUTRAL). Ausente => assignment
    # pulado (sem crash em None; sem fabricar observação).
    fm = flow_metrics or {}
    _cvd = _finite_or_skip(fm.get("cvd"))
    if _cvd is not None:
        ws.flow.cvd = float(_cvd)
    _of = fm.get("order_flow", {}) or {}
    _fi = _finite_or_skip(_of.get("flow_imbalance"))
    if _fi is not None:
        ws.flow.flow_imbalance = float(_fi)
    _bsr = _of.get("buy_sell_ratio", None)
    if isinstance(_bsr, dict):
        _r = _finite_or_skip(_bsr.get("buy_sell_ratio"))
        if _r is not None:
            ws.flow.buy_sell_ratio = float(_r)
        _pl = _bsr.get("pressure")
        if isinstance(_pl, str) and _pl:
            ws.flow.pressure_label = _pl
    elif _finite_or_skip(_bsr) is not None:
        # Forma legada escalar (compatibilidade com fixtures antigas).
        ws.flow.buy_sell_ratio = float(_bsr)
    # sector_flow vem de flow_analyzer.core.compute_metrics() como:
    #   {"sector_flow": {"retail": {...}, "mid": {...}, "whale": {...}}}
    _sf = fm.get("sector_flow", {}) or {}
    for sector_key in ("retail", "mid", "whale"):
        sector = _sf.get(sector_key, {})
        if isinstance(sector, dict) and sector:
            _b = _finite_or_skip(sector.get("buy"))
            _s = _finite_or_skip(sector.get("sell"))
            _d = _finite_or_skip(sector.get("delta"))
            if _b is not None:
                setattr(ws.flow, f"{sector_key}_buy", float(_b))
            if _s is not None:
                setattr(ws.flow, f"{sector_key}_sell", float(_s))
            if _d is not None:
                setattr(ws.flow, f"{sector_key}_delta", float(_d))
    ws.mark_written("flow")

    # --- Macro ---
    # B-P0-3: produtor emite UPPERCASE {"DXY": {"preco_atual":..,"source":..}};
    # leitura lowercase anterior retornava None/dicts no lugar de floats.
    ext = macro_context.get("external", {}) or {}

    def _macro_value(name: str):
        node = _ext_node(ext, name)
        return _finite_or_skip(node.get("preco_atual"))

    def _macro_source(name: str) -> str:
        node = _ext_node(ext, name)
        src = node.get("source", "")
        return src if isinstance(src, str) else ""

    _v = _macro_value("DXY")
    if _v is not None:
        ws.macro.dxy = float(_v)
        ws.macro.dxy_source = _macro_source("DXY")
    _v = _macro_value("SP500")
    if _v is not None:
        ws.macro.sp500 = float(_v)
        ws.macro.sp500_source = _macro_source("SP500")
    for _name, _attr in (("NASDAQ", "nasdaq"), ("GOLD", "gold"),
                         ("WTI", "wti"), ("VIX", "vix"), ("TNX", "tnx")):
        _v = _macro_value(_name)
        if _v is not None:
            setattr(ws.macro, _attr, float(_v))
    _fg = _ext_node(ext, "FEAR_GREED")
    _fgv = _finite_or_skip(_fg.get("preco_atual"))
    if _fgv is not None:
        try:
            ws.macro.fear_greed = int(_fgv)
        except (TypeError, ValueError):
            pass
        _fgl = _fg.get("classification", "")
        if isinstance(_fgl, str) and _fgl:
            ws.macro.fear_greed_label = _fgl
    ws.mark_written("macro")

    # --- Derivatives ---
    # B-P0-3: produtor emite por símbolo {"BTCUSDT": {...}}; leitura
    # top-level anterior retornava sempre defaults.
    deriv = macro_context.get("derivatives", {}) or {}
    for _sym, _prefix in (("BTCUSDT", "btc_"), ("ETHUSDT", "eth_")):
        _node = deriv.get(_sym, {}) or {}
        if not isinstance(_node, dict):
            continue
        _fr = _finite_or_skip(_node.get("funding_rate_percent"))
        if _fr is not None:
            setattr(ws.derivatives, f"{_prefix}funding_rate", float(_fr))
        _oi = _finite_or_skip(_node.get("open_interest"))
        if _oi is not None:
            setattr(ws.derivatives, f"{_prefix}open_interest", float(_oi))
        _lsr = _finite_or_skip(_node.get("long_short_ratio"))
        if _lsr is not None:
            setattr(ws.derivatives, f"{_prefix}long_short_ratio", float(_lsr))
    ws.mark_written("derivatives")


def _populate_window_state_indicators(
    ws, computed_features: Dict[str, Any],
    mtf_trends: Optional[Dict[str, Any]],
) -> None:
    """Popula WindowState.indicators com dados do feature_calc e multi_tf."""
    cf = computed_features or {}

    ws.indicators.rsi = float(cf.get("rsi", 50.0))
    ws.indicators.bb_upper = float(cf.get("bb_upper", 0))
    ws.indicators.bb_lower = float(cf.get("bb_lower", 0))
    ws.indicators.bb_width = float(cf.get("bb_width", 0))
    ws.indicators.atr = float(cf.get("atr", 0))

    # realized_vol: prefer multi_tf daily, fallback to computed
    rv = 0.0
    if mtf_trends and isinstance(mtf_trends, dict):
        daily = mtf_trends.get("1d", {})
        if isinstance(daily, dict):
            rv = float(daily.get("realized_vol", 0))
            if rv > 0:
                ws.indicators.realized_vol_source = "1d"
    if rv <= 0:
        rv = float(cf.get("realized_vol", 0))
    if rv > 0:
        ws.indicators.realized_vol = rv
    else:
        # Fallback mínimo para evitar validação falhar
        ws.indicators.realized_vol = 0.001
        ws.indicators.realized_vol_source = "fallback"

    # RSI source
    rsi_src = cf.get("_rsi_source", "")
    if "multi_tf" in str(rsi_src).lower():
        ws.indicators.rsi_source_tf = "15m"
    elif rsi_src:
        ws.indicators.rsi_source_tf = str(rsi_src)

    ws.mark_written("indicators")


def process_window(bot) -> None:
    """
    Corpo original de EnhancedMarketBot._process_window,
    recebendo `bot` como primeiro argumento.
    Agora com logging estruturado e tracing por janela.
    """

    if not bot.window_data or bot.should_stop:
        bot.window_data = []
        return

    window_data = [dict(trade) for trade in bot.window_data if isinstance(trade, dict)]
    close_ms = bot.window_end_ms

    try:
        process_window_snapshot(bot, window_data, close_ms)
    finally:
        bot.window_data = []


def _try_record_effort_response_shadow(
    bot: Any,
    valid_window_data: List[Dict[str, Any]],
    close_ms: int,
    enriched: Dict[str, Any],
    flow_metrics: Optional[Dict[str, Any]],
    ob_event: Optional[Dict[str, Any]],
    macro_context: Optional[Dict[str, Any]],
) -> None:
    """Hook não-bloqueante e seguro para coleta do shadow dataset de esforço vs resposta.

    Ativado somente se a feature flag EFFORT_RESPONSE_SHADOW_ENABLED for 1/true.
    Totalmente isolado com try/except; qualquer erro é logado como warning sem afetar o trading.
    """
    if os.getenv("EFFORT_RESPONSE_SHADOW_ENABLED", "0").strip().lower() not in ("1", "true", "yes"):
        return

    try:
        from flow_analyzer.effort_response_transport import (
            EffortResponseSnapshotDTO,
            ShadowAsyncTransport,
        )

        transport = ShadowAsyncTransport.get_instance()
        stats = transport.get_stats()
        if not stats.get("enabled"):
            return

        ohlc = enriched.get("ohlc", {})
        open_val = ohlc.get("open")
        high_val = ohlc.get("high")
        low_val = ohlc.get("low")
        close_val = ohlc.get("close")
        vwap_val = ohlc.get("vwap")
        poc_val = enriched.get("poc_price")

        if open_val is None or high_val is None or low_val is None or close_val is None:
            return

        # Timestamps canônicos
        causal_anchor_ms = int(close_ms)
        all_ts = [int(t["T"]) for t in valid_window_data if "T" in t]
        if not all_ts:
            return
        obs_open_ms = min(all_ts)
        obs_close_ms = max(all_ts)

        # BOUNDARY_EXCLUDED_FOR_CAUSAL_SAFETY:
        # Se por qualquer motivo de jitter de relógio o último trade for >= causal_anchor_ms,
        # rejeita o registro para evitar violação causal estrita
        if obs_close_ms >= causal_anchor_ms:
            logging.debug(
                "Shadow transport ignorou janela %s: obs_close_ms (%d) >= causal_anchor_ms (%d)",
                getattr(bot, "symbol", "UNKNOWN"),
                obs_close_ms,
                causal_anchor_ms,
            )
            return

        # Volumes e notionals
        buy_notional = 0.0
        sell_notional = 0.0
        if flow_metrics and "buy_notional_usdt" in flow_metrics and "sell_notional_usdt" in flow_metrics:
            buy_notional = float(flow_metrics["buy_notional_usdt"])
            sell_notional = float(flow_metrics["sell_notional_usdt"])
        else:
            for t in valid_window_data:
                notional = float(t.get("p", 0.0)) * float(t.get("q", 0.0))
                if t.get("m"):
                    sell_notional += notional
                else:
                    buy_notional += notional

        # Contexto whitelist
        context_data: Dict[str, Any] = {
            "symbol": getattr(bot, "symbol", "BTCUSDT"),
            "trade_count": len(valid_window_data),
        }
        if ob_event:
            context_data["spread"] = ob_event.get("spread")
            context_data["bid_depth"] = ob_event.get("bid_depth")
            context_data["ask_depth"] = ob_event.get("ask_depth")
            context_data["orderbook_imbalance"] = ob_event.get("imbalance")
            context_data["orderbook_imbalance_source_type"] = ob_event.get("source_type")

        if macro_context:
            context_data["regime_current_at_t"] = macro_context.get("regime_current_at_t")
            context_data["regime_status_at_t"] = macro_context.get("regime_status_at_t")
            context_data["regime_calibration_status_at_t"] = macro_context.get("regime_calibration_status_at_t")

        # Constrói o snapshot minimalista frozen
        dto = EffortResponseSnapshotDTO(
            symbol=getattr(bot, "symbol", "BTCUSDT"),
            causal_anchor_ms=causal_anchor_ms,
            observation_open_ms=obs_open_ms,
            observation_close_ms=obs_close_ms,
            buy_notional_usd=buy_notional,
            sell_notional_usd=sell_notional,
            open=float(open_val),
            high=float(high_val),
            low=float(low_val),
            close=float(close_val),
            window_duration_ms=causal_anchor_ms - obs_open_ms,
            vwap=float(vwap_val) if vwap_val is not None else None,
            poc=float(poc_val) if poc_val is not None else None,
            context_data=context_data,
        )

        # Enfileira sem bloqueio (DROP_NEWEST se cheio)
        transport.submit_nowait(dto)

        # Alimenta observação de preço para resolução dos alvos anteriores
        transport.on_price_observation(
            timestamp_ms=causal_anchor_ms,
            open=float(open_val),
            high=float(high_val),
            low=float(low_val),
            close=float(close_val),
            is_window=True,
            window_open_ms=obs_open_ms,
            window_close_ms=obs_close_ms,
        )

    except Exception as e_shadow:
        logging.warning("Erro ao submeter janela ao shadow transport: %s", e_shadow)


def process_window_snapshot(
    bot,
    window_data: Any,
    close_ms: Optional[int] = None,
    cancel_event: Optional[threading.Event] = None,
) -> None:
    """
    Processa uma janela a partir de um envelope imutável (ou snapshot legado).

    A qualidade NÃO é recalculada aqui: o worker consome o carimbo do close.
    """
    global last_window_processed_ts

    envelope: Optional[WindowEnvelope] = (
        window_data if isinstance(window_data, WindowEnvelope) else None
    )
    quality: Optional[ContinuityQuality] = None
    if envelope is not None:
        trades = [dict(t) for t in envelope.trades]
        close_ms = envelope.close_ms
        quality = envelope.quality
        if not trades or close_ms is None:
            return
    else:
        trades = window_data
        if not trades or close_ms is None or bot.should_stop:
            return
        # Caminho legado (testes/chamadas antigas): carimba fail-closed se
        # houver tracker; caso contrário, UNKNOWN explícito.
        tracker = getattr(bot, "continuity_tracker", None)
        if tracker is not None:
            snapshot_trades = [t for t in trades if isinstance(t, dict)]
            open_ms = int(close_ms) - int(getattr(bot, "window_ms", 60_000))
            try:
                flow_checkpoint = bot.flow_analyzer.capture_checkpoint(
                    int(close_ms),
                    connection_epoch=tracker.connection_epoch,
                    segment_id=tracker.segment_id,
                )
            except Exception:
                flow_checkpoint = None
            quality = tracker.stamp_close(
                open_ms=open_ms,
                close_ms=int(close_ms),
                trades=snapshot_trades,
                flow_checkpoint=flow_checkpoint,
            )
        else:
            quality = ContinuityQuality.unknown(
                context={"legacy_window": True, "close_ms": close_ms},
                reason="legacy_window_without_tracker",
            )
    window_data = trades

    # ----------------------------
    # Normalização dos trades
    # ----------------------------
    t_start_wall_ms = int(time.time() * 1000)
    t_start_perf = time.perf_counter()

    valid_window_data: List[Dict[str, Any]] = []
    for trade in window_data:
        if "q" in trade and "p" in trade and "T" in trade:
            try:
                trade["q"] = float(trade["q"])
                trade["p"] = float(trade["p"])
                trade["T"] = int(trade["T"])
                valid_window_data.append(trade)
            except (ValueError, TypeError):
                continue

    if len(valid_window_data) < bot.min_trades_for_pipeline:
        logging.warning(
            f"⏳ Janela com apenas {len(valid_window_data)} trades "
            f"(mín: {bot.min_trades_for_pipeline}). Aguardando mais dados..."
        )
        return

    total_volume = sum(
        float(trade.get("q", 0)) for trade in valid_window_data
    )
    if total_volume == 0:
        return

    bot.window_count += 1

    # ----------------------------
    # WindowState — Fonte Única de Verdade
    # ----------------------------
    state_mgr = StateManager.instance()
    window_state = state_mgr.new_window(
        window_number=bot.window_count,
        symbol=getattr(bot, "symbol", "BTCUSDT"),
    )

    # ----------------------------
    # Cálculo de volumes buy/sell
    # ----------------------------
    try:
        quantities = np.array(
            [t.get("q", 0) for t in valid_window_data], dtype=float
        )
        is_sell = np.array(
            [t.get("m", False) for t in valid_window_data], dtype=bool
        )

        total_sell_volume = float(quantities[is_sell].sum())
        total_buy_volume = float(quantities[~is_sell].sum())
    except Exception as e:
        logging.error(
            f"Erro ao calcular volumes com NumPy, usando fallback: {e}"
        )
        total_buy_volume = 0.0
        total_sell_volume = 0.0
        for trade in valid_window_data:
            if trade.get("m"):
                total_sell_volume += float(trade.get("q", 0))
            else:
                total_buy_volume += float(trade.get("q", 0))

    # ============================
    # Structured Logger + Tracer
    # ============================
    slog = getattr(bot, "slog", None)
    if slog is None:
        slog = StructuredLogger("enhanced_market_bot", getattr(bot, "symbol", "UNKNOWN"))

    tracer = getattr(bot, "tracer", None)
    if tracer is None:
        tracer = TracerWrapper(
            service_name="enhanced_market_bot",
            component="window_processor",
            symbol=getattr(bot, "symbol", "UNKNOWN"),
        )

    with tracer.start_span(
        "process_window",
        {
            "window_count": bot.window_count,
            "trade_count": len(valid_window_data),
            "total_volume": float(total_volume),
        },
    ):
        try:
            # Heartbeat de progresso: janela processada (estágio dedicado,
            # independente do auto-beat de "main" que só indica processo vivo)
            try:
                bot.health_monitor.heartbeat("window_processor")
            except Exception:
                pass
            last_window_processed_ts = time.time()

            # PATCH 3: cálculo robusto de dynamic_delta_threshold (NaN/Inf-safe)
            dynamic_delta_threshold = 2.0 # Default warmup (BTC)
            if len(bot.delta_history) > 10:
                try:
                    # Protege a leitura e cálculo contra mutações no bot
                    with getattr(bot, "_history_lock", threading.Lock()):
                        mean_delta = float(np.mean(bot.delta_history))
                        std_delta = float(np.std(bot.delta_history))

                    # Valida valores
                    if np.isnan(mean_delta) or np.isinf(mean_delta):
                        mean_delta = 0.0
                    if np.isnan(std_delta) or np.isinf(std_delta):
                        std_delta = 0.0

                    dynamic_delta_threshold = abs(
                        mean_delta + bot.delta_std_dev_factor * std_delta
                    )

                    # PATCH: Impor floor mínimo para não silenciar sinais (ex: BTC delta < 0.5 é insignificante)
                    dynamic_delta_threshold = max(0.5, dynamic_delta_threshold)

                    # Valida resultado
                    if np.isnan(dynamic_delta_threshold) or np.isinf(dynamic_delta_threshold):
                        dynamic_delta_threshold = 1.0  # Safe default if math fails
                        logging.warning("⚠️ Threshold calculado inválido, usando 1.0")

                except Exception as e:
                    logging.error(f"Erro ao calcular threshold: {e}")
                    dynamic_delta_threshold = 1.0

            # ----------------------------
            # Orderbook: adquirir no primeiro ponto causalmente permitido
            # após close_ms (antes de get_context/DataPipeline bloqueantes).
            # A revalidação de freshness ocorre no ponto real de consumo.
            # ----------------------------
            if _window_cancelled(cancel_event):
                logging.info(
                    f"[WindowProcessor] Janela #{bot.window_count} (close_ms={close_ms}) cancelada antes do orderbook. Abortando."
                )
                return
            ob_event = fetch_orderbook_with_retry(bot, close_ms)

            # Snapshot consistente e atômico do serviço L2 contínuo (quando presente no bot).
            # Contrato explícito (F-7 / F-9 / F-10):
            # - Uma única promoção imutável por (window_uid/close_ms, sync_epoch, invalidation_rev).
            # - Coleta experimental NÃO é elegível sem capability CONTINUOUS_L2=True.
            # - Leitura viva usa require_finalized=False (is_provisional/is_finalized explícitos)
            #   e atraso decisório monotônico medido desde envelope.detected_at_mono_ns.
            import copy as _l2_copy

            # A1: nunca substitui relógio decisório ausente por time.monotonic_ns()
            # e nunca cai em chamada sem monotônico após TypeError.
            _detected_mono_ns = (
                envelope.detected_at_mono_ns if envelope is not None else None
            )
            _detected_clock_domain = (
                getattr(envelope, "detected_at_clock_domain", None)
                if envelope is not None
                else None
            )
            _l2_window_uid = quality.window_uid if quality is not None else None
            _l2_window_key = _l2_window_uid or f"close:{int(close_ms)}"
            _l2_cache_lock = getattr(bot, "_window_l2_cache_lock", None)
            if _l2_cache_lock is None:
                _l2_cache_lock = threading.RLock()
                setattr(bot, "_window_l2_cache_lock", _l2_cache_lock)
            _l2_svc_ref = getattr(bot, "l2_service", None)
            _l2_promoted_token: Optional[Tuple[int, int]] = None
            l2_snapshot: Optional[Dict[str, Any]] = None
            l2_ofi_t10_5s: Optional[float] = None
            l2_decision_eligible: bool = False
            l2_experimental: Optional[Dict[str, Any]] = None
            try:
                if hasattr(bot, "get_l2_microstructure_payload"):
                    l2_snapshot = bot.get_l2_microstructure_payload(
                        now_ms=close_ms,
                        window_detected_mono_ns=_detected_mono_ns,
                        window_detected_clock_domain=_detected_clock_domain,
                        replay_mode="LIVE",
                    )
                elif _l2_svc_ref is not None:
                    l2_snapshot = _l2_svc_ref.get_metrics_payload(
                        now_ms=close_ms,
                        window_detected_mono_ns=_detected_mono_ns,
                        window_detected_clock_domain=_detected_clock_domain,
                        replay_mode="LIVE",
                    )
                if isinstance(l2_snapshot, dict):
                    from orderbook_core.l2_contract import (
                        annotate_l2_payload,
                        segregate_l2_diagnostic,
                    )
                    from orderbook_core.l2_runtime import extract_validated_l2_ofi

                    l2_snapshot = annotate_l2_payload(l2_snapshot) or l2_snapshot
                    _clear_cb = getattr(bot, "clear_window_l2_snapshot_cache", None)
                    if _l2_svc_ref is not None and callable(_clear_cb):
                        _l2_svc_ref.register_cache_invalidator(_clear_cb)
                    _snap_epoch = l2_snapshot.get("sync_epoch")
                    _snap_rev = l2_snapshot.get("invalidation_rev")
                    if _snap_epoch is not None and _snap_rev is not None:
                        _l2_promoted_token = (int(_snap_epoch), int(_snap_rev))
                    with _l2_cache_lock:
                        _win_l2_cache = getattr(bot, "_window_l2_snapshot_cache", None)
                        if not isinstance(_win_l2_cache, dict):
                            _win_l2_cache = {}
                            setattr(bot, "_window_l2_snapshot_cache", _win_l2_cache)
                        _prev_cache_epoch = getattr(bot, "_window_l2_cache_epoch", None)
                        _prev_cache_rev = getattr(bot, "_window_l2_cache_rev", None)
                        if (
                            l2_snapshot.get("is_synchronized") is not True
                            or (_prev_cache_epoch is not None and _snap_epoch is not None and _prev_cache_epoch != _snap_epoch)
                            or (_prev_cache_rev is not None and _snap_rev is not None and _prev_cache_rev != _snap_rev)
                        ):
                            _win_l2_cache.clear()
                            setattr(bot, "_window_l2_cache_epoch", None)
                            setattr(bot, "_window_l2_cache_rev", None)
                        if l2_snapshot.get("is_synchronized") is True:
                            _cache_key = (
                                (_l2_window_key, _snap_epoch, _snap_rev)
                                if (_snap_epoch is not None and _snap_rev is not None)
                                else int(close_ms)
                            )
                            _win_l2_cache[_cache_key] = _l2_copy.deepcopy(l2_snapshot)
                            setattr(bot, "_window_l2_cache_epoch", _snap_epoch)
                            setattr(bot, "_window_l2_cache_rev", _snap_rev)
                            while len(_win_l2_cache) > 16:
                                _win_l2_cache.pop(next(iter(_win_l2_cache)))
                    l2_decision_eligible = bool(
                        l2_snapshot.get("decision_eligible") is True
                    )
                    if l2_decision_eligible:
                        l2_ofi_t10_5s = extract_validated_l2_ofi(
                            l2_snapshot, depth=10, window="5s"
                        )
                    else:
                        l2_ofi_t10_5s = None
                        l2_experimental = segregate_l2_diagnostic(l2_snapshot)
                        if isinstance(l2_experimental, dict):
                            l2_experimental["experimental_ofi_t10_5s"] = (
                                extract_validated_l2_ofi(
                                    l2_snapshot,
                                    depth=10,
                                    window="5s",
                                    allow_experimental=True,
                                )
                            )
            except Exception as _l2_snap_err:
                logging.warning(
                    f"Falha ao obter snapshot L2 na janela {close_ms}: {_l2_snap_err}"
                )
                l2_decision_eligible = False
                l2_ofi_t10_5s = None
                try:
                    from orderbook_core.l2_contract import segregate_l2_diagnostic
                    from orderbook_core.l2_runtime import build_unavailable_l2_payload

                    l2_snapshot = build_unavailable_l2_payload(
                        getattr(bot, "symbol", "UNKNOWN"),
                        now_ms=close_ms,
                        reason="L2_SNAPSHOT_ERROR",
                    )
                    l2_experimental = segregate_l2_diagnostic(l2_snapshot)
                except Exception:
                    l2_snapshot = None
                    l2_experimental = None
                if isinstance(l2_snapshot, dict):
                    with _l2_cache_lock:
                        _win_l2_cache = getattr(bot, "_window_l2_snapshot_cache", None)
                        if not isinstance(_win_l2_cache, dict):
                            _win_l2_cache = {}
                            setattr(bot, "_window_l2_snapshot_cache", _win_l2_cache)
                        _win_l2_cache[int(close_ms)] = _l2_copy.deepcopy(l2_snapshot)
                        while len(_win_l2_cache) > 16:
                            _win_l2_cache.pop(next(iter(_win_l2_cache)))

            # ----------------------------
            # Macro contexto + VP histórico
            # ----------------------------
            macro_context = bot.context_collector.get_context()
            historical_profile = macro_context.get("historical_vp", {})

            vp_daily = historical_profile.get("daily", {})
            val = vp_daily.get("val", 0)
            vah = vp_daily.get("vah", 0)
            poc = vp_daily.get("poc", 0)

            if val == 0 or vah == 0 or poc == 0:
                if bot.last_valid_vp and (
                    time.time() - bot.last_valid_vp_time < 3600
                ):
                    age = time.time() - bot.last_valid_vp_time
                    logging.warning(
                        f"⚠️ Value Area zerada, usando cache (age={age:.0f}s)"
                    )
                    historical_profile = bot.last_valid_vp.copy()
                else:
                    # Esperado na primeira janela (VP ainda não calculado)
                    logging.info(
                        "Value Area indisponível e sem cache válido (normal no startup)"
                    )
            else:
                bot.last_valid_vp = historical_profile.copy()
                bot.last_valid_vp_time = time.time()

            # Atualiza níveis de VP
            bot.levels.update_from_vp(historical_profile)

            if _window_cancelled(cancel_event):
                logging.info(
                    f"[WindowProcessor] Janela #{bot.window_count} (close_ms={close_ms}) cancelada antes do pipeline. Abortando."
                )
                return

            # ----------------------------
            # Criação do DataPipeline
            # ----------------------------
            try:
                _cross_updater = getattr(bot, "cross_asset_updater", None)
                _cross_view = (
                    _cross_updater.read_view()
                    if _cross_updater is not None
                    else None
                )
                pipeline = DataPipeline(
                    valid_window_data,
                    bot.symbol,
                    time_manager=bot.time_manager,
                    onchain_updater=getattr(bot, "onchain_updater", None),
                    cross_asset_snapshot=_cross_view,
                )
            except ValueError as ve:
                logging.error(
                    f"❌ Erro ao criar pipeline (janela #{bot.window_count}): {ve}"
                )
                bot.window_data = []
                return

            # Métricas de fluxo (FlowAnalyzer) com overlay dos escalares
            # congelados no fechamento (flow_checkpoint). Rolling aggregates
            # usam reference_epoch_ms=close_ms; escalares CVD/whale nunca
            # leem o estado mutável posterior ao close.
            try:
                flow_metrics = bot.flow_analyzer.get_flow_metrics(
                    reference_epoch_ms=close_ms,
                    l2_ofi_normalized=l2_ofi_t10_5s,
                    l2_decision_eligible=l2_decision_eligible,
                )
            except TypeError:
                flow_metrics = bot.flow_analyzer.get_flow_metrics(
                    reference_epoch_ms=close_ms
                )
            if (
                isinstance(flow_metrics, dict)
                and isinstance(l2_snapshot, dict)
                and l2_decision_eligible
            ):
                flow_metrics["l2_microstructure"] = dict(l2_snapshot)
            if (
                isinstance(macro_context, dict)
                and isinstance(l2_snapshot, dict)
                and l2_decision_eligible
            ):
                macro_context["l2_microstructure"] = dict(l2_snapshot)
            if isinstance(flow_metrics, dict) and quality is not None:
                _cp = quality.flow_checkpoint
                if isinstance(_cp, dict):
                    if _cp.get("cvd_total") is not None:
                        flow_metrics["cvd"] = _cp["cvd_total"]
                    flow_metrics["cvd_since_segment_start"] = _cp.get(
                        "cvd_since_segment_start"
                    )
                    flow_metrics["cvd_total_crosses_gap"] = _cp.get(
                        "cvd_total_crosses_gap"
                    )
                    flow_metrics["cvd_segment_crosses_gap"] = _cp.get(
                        "cvd_segment_crosses_gap"
                    )
                    flow_metrics["cvd_reset_in_segment"] = _cp.get(
                        "cvd_reset_in_segment"
                    )
                    if _cp.get("whale_buy_volume") is not None:
                        flow_metrics["whale_buy_volume"] = _cp["whale_buy_volume"]
                    if _cp.get("whale_sell_volume") is not None:
                        flow_metrics["whale_sell_volume"] = _cp["whale_sell_volume"]
                    if _cp.get("whale_delta") is not None:
                        flow_metrics["whale_delta"] = _cp["whale_delta"]
                    if isinstance(_cp.get("flow_window_integrity"), dict):
                        flow_metrics["flow_window_integrity"] = dict(
                            _cp["flow_window_integrity"]
                        )
                flow_metrics["continuity"] = quality.to_dict()

            # Orderbook: revalidar freshness no ponto real de consumo (pós get_context/DataPipeline)
            ob_participates = isinstance(ob_event, dict) and bool(ob_event)
            ob_freshness: Optional[Dict[str, Any]] = None
            ob_for_features: Optional[Dict[str, Any]] = None
            if ob_participates:
                ob_freshness = stamp_orderbook_freshness(
                    ob_event,
                    close_ms=close_ms,
                    consumed_at_ms=int(time.time() * 1000),
                )
                if envelope is not None:
                    envelope = envelope.with_orderbook_freshness(ob_freshness)
                if ob_freshness["fresh_for_decision"]:
                    ob_for_features = ob_event
                else:
                    ob_for_features = None
                logging.info(
                    "event=orderbook_consumption symbol=%s window_close_ms=%d "
                    "source=%s age_at_consume_ms=%s fresh_for_decision=%s "
                    "stale_reason=%s decision_max_age_ms=%d",
                    getattr(bot, "symbol", "BTCUSDT"),
                    int(close_ms),
                    ob_freshness["source"],
                    ob_freshness["age_at_consume_ms"],
                    ob_freshness["fresh_for_decision"],
                    ob_freshness["stale_reason"],
                    ob_freshness["decision_max_age_ms"],
                )

            # Enriquecimento
            enriched = pipeline.enrich()

            # Contexto adicional no pipeline (nunca alimenta book stale/inválido/sintético como atual)
            pipeline.add_context(
                flow_metrics=flow_metrics,
                historical_vp=historical_profile,
                orderbook_data=ob_for_features,
                multi_tf=macro_context.get("mtf_trends", {}),
                derivatives=macro_context.get("derivatives", {}),
                market_context=macro_context.get("market_context", {}),
                market_environment=macro_context.get("market_environment", {}),
            )

            # ----------------------------
            # WindowState: popular com dados do pipeline
            # ----------------------------
            _populate_window_state(
                window_state, enriched, flow_metrics, ob_for_features,
                macro_context, total_buy_volume, total_sell_volume,
            )
            if ob_freshness is not None and not ob_freshness["fresh_for_decision"]:
                window_state.orderbook.is_valid = False
                window_state.orderbook.data_source = str(
                    ob_freshness.get("source") or "stale"
                )

            # ----------------------------
            # Shadow Dataset: Effort vs Response (P1-F)
            # ----------------------------
            _try_record_effort_response_shadow(
                bot=bot,
                valid_window_data=valid_window_data,
                close_ms=close_ms,
                enriched=enriched,
                flow_metrics=flow_metrics,
                ob_event=ob_for_features,
                macro_context=macro_context,
            )

            try:
                from ml.model_inference import predict_up_probability
            except ImportError:
                predict_up_probability = None

            # ----------------------------
            # Detecção de sinais
            # DT-02: NÃO adicionar novos detectores de alta frequência aqui sem
            # resolver a contenção de lock do FlowAnalyzer (ver
            # docs/audit/TEST_DEBT.md e config/settings.py::SUPPORTED_SYMBOLS).
            # ----------------------------
            signal_options = {}
            if os.getenv("WINDOW_SHARE_SIGNAL_DATA") == "1":
                signal_options["shared_signal_window"] = SharedSignalWindow(pipeline.df)
            signals = pipeline.detect_signals(
                absorption_detector=lambda data, sym: create_absorption_event(
                    data,
                    sym,
                    delta_threshold=dynamic_delta_threshold,
                    tz_output=bot.ny_tz,
                    flow_metrics=flow_metrics,
                    historical_profile=historical_profile,
                    time_manager=bot.time_manager,
                    event_epoch_ms=close_ms,
                    orderbook_data=ob_for_features,
                    **signal_options,
                ),
                exhaustion_detector=lambda data, sym: create_exhaustion_event(
                    data,
                    sym,
                    history_volumes=list(bot.volume_history),
                    volume_factor=config.VOL_FACTOR_EXH,
                    tz_output=bot.ny_tz,
                    flow_metrics=flow_metrics,
                    historical_profile=historical_profile,
                    time_manager=bot.time_manager,
                    event_epoch_ms=close_ms,
                    orderbook_data=ob_for_features,
                    **signal_options,
                ),
                orderbook_data=ob_for_features,
                **signal_options,
            )
            signal_options.clear()

            # ----------------------------
            # IA Quantitativa: features finais + probabilidade de alta
            # ----------------------------
            if _window_cancelled(cancel_event):
                logging.info(
                    f"[WindowProcessor] Janela #{bot.window_count} (close_ms={close_ms}) cancelada antes da inferência ML. Abortando."
                )
                return

            final_features = None
            ml_prob_up = None

            try:
                final_features = pipeline.get_final_features()
                if (
                    isinstance(final_features, dict)
                    and isinstance(l2_snapshot, dict)
                    and l2_decision_eligible
                ):
                    final_features["l2_microstructure"] = dict(l2_snapshot)
                if (
                    isinstance(final_features, dict)
                    and ob_freshness is not None
                ):
                    final_features["orderbook_freshness"] = dict(ob_freshness)
                    if not ob_freshness["fresh_for_decision"]:
                        ml_block = final_features.get("ml_features")
                        if isinstance(ml_block, dict):
                            micro = ml_block.get("microstructure")
                            if isinstance(micro, dict):
                                # Proibido fallback neutro/zero (order_book_slope=0.0) p/ book stale/inválido
                                micro.pop("order_book_slope", None)
            except Exception as e:
                logging.error(
                    f"Erro ao gerar features finais para ML: {e}",
                    exc_info=True,
                )

            _warmup_meta: dict = {}

            if final_features is not None and predict_up_probability is not None:
                try:
                    # FIX: Inicializar feature_calc com proteção contra None
                    if not hasattr(bot, 'feature_calc') or bot.feature_calc is None:
                        try:
                            from ml.feature_calculator import LiveFeatureCalculator
                            bot.feature_calc = LiveFeatureCalculator()
                            logging.debug("✅ LiveFeatureCalculator inicializado com sucesso")
                        except Exception as init_err:
                            logging.error(
                                f"❌ Erro ao inicializar LiveFeatureCalculator: {init_err}",
                                exc_info=True,
                            )
                            bot.feature_calc = None

                    # FIX: Verificar se feature_calc foi inicializado com sucesso
                    if bot.feature_calc is not None and valid_window_data:
                        try:
                            # FIX: Feed ONE price per window (the close price), not ~60 ticks.
                            # The model was trained on pct_change(1) between 1-min candle closes.
                            # Feeding individual ticks produced returns ~1e-7 (5000x too small),
                            # causing XGBoost to always predict prob_up ~96.7%.
                            # With one close per window: return_1 ~ 0.0004, matching training scale.
                            close_price = float(valid_window_data[-1].get("p", 0.0))
                            total_vol = sum(
                                float(t.get("q", 0.0)) for t in valid_window_data
                            )
                            bot.feature_calc.update(
                                price=close_price, volume=total_vol
                            )
                        except Exception as update_err:
                            logging.error(
                                f"❌ Erro ao atualizar feature_calc: {update_err}",
                                exc_info=True,
                            )
                            bot.feature_calc = None

                    # FIX: Só computar features se feature_calc existir e for válido
                    computed_features = {}
                    if bot.feature_calc is not None:
                        try:
                            computed_features = bot.feature_calc.compute(
                                multi_tf=macro_context.get("mtf_trends")
                            )
                        except Exception as compute_err:
                            logging.error(
                                f"❌ Erro ao computar features: {compute_err}",
                                exc_info=True,
                            )
                            computed_features = {}

                    # Bug 2 fix: separar metadados '_' antes de passar ao XGBoost.
                    # Antes: {**final_features, **computed_features} passava _warmup_ready etc. ao modelo.
                    _warmup_meta = {k: v for k, v in computed_features.items() if k.startswith('_')}
                    model_features_only = {k: v for k, v in computed_features.items() if not k.startswith('_')}

                    if isinstance(final_features, dict):
                        enriched_features = {**final_features, **model_features_only}
                    else:
                        enriched_features = model_features_only

                    # Injetar multi_tf para RSI fallback via FEATURE_MAP
                    mtf = macro_context.get("mtf_trends")
                    if mtf and isinstance(enriched_features, dict):
                        enriched_features.setdefault("multi_tf", mtf)

                    # FIX: Verificar se enriched_features é válido antes de chamar predict
                    if enriched_features and isinstance(enriched_features, dict):
                        ml_prob_up = predict_up_probability(enriched_features)
                    else:
                        logging.warning("⚠️ enriched_features inválido, usando fallback para ML")
                        ml_prob_up = None
                except Exception as e:
                    logging.error(
                        f"❌ Erro ao executar predição do modelo de ML (fallback ativado): {e}",
                        exc_info=True,
                    )
                    ml_prob_up = None

            if ml_prob_up is not None:
                try:
                    quant_ctx = macro_context.setdefault("quant_model", {})
                    quant_ctx["prob_up"] = float(ml_prob_up)

                    # Bug 3 fix: propagar metadados de warmup ao quant_ctx para que
                    # hybrid_decision saiba se a predição é confiável (warmup_insufficient).
                    if _warmup_meta:
                        quant_ctx["_warmup_ready"] = _warmup_meta.get("_warmup_ready", True)
                        quant_ctx["_ml_usable"] = _warmup_meta.get("_ml_usable", True)
                        quant_ctx["_features_real_count"] = _warmup_meta.get("_features_real_count", 9)
                        quant_ctx["_features_default_list"] = _warmup_meta.get("_features_default_list", [])

                    logging.info(
                        f"[QUANT] prob_up={ml_prob_up:.3f} para janela {bot.window_count}"
                    )
                except Exception as e:
                    logging.error(
                        f"Erro ao atualizar macro_context com probabilidade quantitativa: {e}",
                        exc_info=True,
                    )

            # Garantir que Timeframe esteja nos sinais — nunca injetar dados neutros falsos
            if signals:
                _mtf_real = macro_context.get("mtf_trends", {})
                for s in signals:
                    if not s.get("multi_tf") and not s.get("tf"):
                        if _mtf_real:
                            s["multi_tf"] = _mtf_real
                        # Se mtf_trends vazio, deixar sem multi_tf — melhor que dados falsos

            # ----------------------------
            # WindowState: indicadores + validação
            # ----------------------------
            _populate_window_state_indicators(
                window_state,
                locals().get("computed_features", {}),
                macro_context.get("mtf_trends"),
            )
            if _window_cancelled(cancel_event):
                logging.warning(
                    f"[WindowProcessor] Janela #{bot.window_count} (close_ms={close_ms}) expirada/cancelada antes de finalize_window. Abortando commit."
                )
                return

            ws_errors = state_mgr.finalize_window()
            if ws_errors:
                logging.warning(
                    f"[WindowState] Janela #{bot.window_count}: "
                    f"{len(ws_errors)} problemas de validacao"
                )

            if _window_cancelled(cancel_event):
                logging.warning(
                    f"[WindowProcessor] Janela #{bot.window_count} (close_ms={close_ms}) expirada/cancelada antes de process_signals. Descartando sinais."
                )
                return

            # Carimba o contrato de continuidade e freshness do book em TODOS os
            # sinais antes de qualquer publicação, sem rebaixar a continuidade dos trades.
            # F-7: antes de promover/publicar, verifica se o estado L2 foi invalidado
            # entre a captura e a promoção. Nunca relê um estado elegível novo.
            if (
                _l2_svc_ref is not None
                and _l2_promoted_token is not None
                and l2_decision_eligible
                and hasattr(_l2_svc_ref, "get_guard_token")
            ):
                _chk_epoch, _chk_rev, _chk_sync = _l2_svc_ref.get_guard_token()
                if not _chk_sync or (_chk_epoch, _chk_rev) != _l2_promoted_token:
                    from orderbook_core.l2_contract import segregate_l2_diagnostic
                    from orderbook_core.l2_runtime import (
                        build_window_invalidated_l2_payload,
                        scrub_l2_from_window_containers,
                    )

                    l2_snapshot = build_window_invalidated_l2_payload(
                        getattr(bot, "symbol", "UNKNOWN"),
                        close_ms=close_ms,
                        window_uid=_l2_window_uid,
                        sync_epoch=_chk_epoch,
                        invalidation_rev=_chk_rev,
                        decision_delay_ms=(
                            l2_snapshot.get("decision_delay_ms")
                            if isinstance(l2_snapshot, dict)
                            else None
                        ),
                    )
                    l2_decision_eligible = False
                    l2_ofi_t10_5s = None
                    l2_experimental = segregate_l2_diagnostic(l2_snapshot)
                    with _l2_cache_lock:
                        _inv_map = getattr(bot, "_invalidated_l2_window_keys", None)
                        if not isinstance(_inv_map, dict):
                            _inv_map = {}
                            setattr(bot, "_invalidated_l2_window_keys", _inv_map)
                        _inv_map[_l2_window_key] = _l2_copy.deepcopy(l2_snapshot)
                        while len(_inv_map) > 32:
                            _inv_map.pop(next(iter(_inv_map)))
                        _clear_cb2 = getattr(bot, "clear_window_l2_snapshot_cache", None)
                        if callable(_clear_cb2):
                            _clear_cb2()
                    _enriched_ref = locals().get("enriched_features")
                    scrub_l2_from_window_containers(
                        signals=signals,
                        flow_metrics=flow_metrics if isinstance(flow_metrics, dict) else None,
                        macro_context=macro_context if isinstance(macro_context, dict) else None,
                        final_features=final_features if isinstance(final_features, dict) else None,
                        enriched_features=_enriched_ref if isinstance(_enriched_ref, dict) else None,
                        invalidated_payload=l2_snapshot,
                    )

            quality_payload = quality.to_dict() if quality is not None else None
            trade_eligible = bool(
                quality.decision_eligible if quality is not None else False
            )
            ob_eligible = (
                True
                if ob_freshness is None
                else bool(ob_freshness.get("fresh_for_decision", False))
            )
            effective_eligible = trade_eligible and ob_eligible
            for _signal in signals:
                if isinstance(_signal, dict):
                    _signal["continuity"] = quality_payload
                    _signal["window_uid"] = (
                        quality.window_uid if quality is not None else None
                    )
                    if ob_freshness is not None:
                        _signal["orderbook_freshness"] = dict(ob_freshness)
                    if isinstance(l2_snapshot, dict):
                        _signal["l2_decision_eligible"] = bool(l2_decision_eligible)
                        if l2_decision_eligible:
                            _signal["l2_microstructure"] = _l2_copy.deepcopy(l2_snapshot)
                        elif isinstance(l2_experimental, dict):
                            _signal["l2_experimental"] = _l2_copy.deepcopy(l2_experimental)
                    _signal["decision_eligible"] = effective_eligible
                    if not effective_eligible:
                        _signal["publish_disposition"] = "AUDIT_ONLY"

            # Encaminha para o processador de sinais original com propagação cooperativa.
            # Quando o book não está fresh_for_decision, ob_for_features é None (evita
            # alimentar features/market_impact/walls com book stale ou fallback sintético).
            bot._process_signals(
                signals,
                pipeline,
                flow_metrics,
                historical_profile,
                macro_context,
                ob_for_features if ob_for_features is not None else {},
                enriched,
                close_ms,
                total_buy_volume,
                total_sell_volume,
                valid_window_data,
                cancel_event=cancel_event,
                continuity_quality=quality,
                orderbook_freshness=ob_freshness,
            )

            # ----------------------------
            # Persistência de features para ML / backtesting
            # ----------------------------
            try:
                feature_store = getattr(bot, "feature_store", None)
                # Salva enriched_features se disponíveis (incluem as sintéticas do LiveFeatureCalculator),
                # caso contrário usa as final_features do pipeline.
                features_to_save = locals().get('enriched_features', final_features)
                
                if not _window_cancelled(cancel_event) and feature_store is not None and features_to_save is not None:
                    _q = quality
                    window_id = (
                        _q.window_uid
                        if _q is not None and _q.window_uid
                        else f"{bot.symbol}_{close_ms}"
                    )
                    _meta = {}
                    if _q is not None:
                        _meta = {
                            "window_uid": _q.window_uid,
                            "connection_epoch": _q.connection_epoch,
                            "segment_id": _q.segment_id,
                            "quality_status": _q.status,
                            "quality_reasons": ",".join(_q.quality_reasons),
                            "decision_eligible": effective_eligible,
                            "quality_cohort": _q.quality_cohort,
                            "contamination_class": ",".join(_q.contamination_class),
                        }
                    if ob_freshness is not None:
                        _meta.update(
                            {
                                "orderbook_source": ob_freshness.get("source"),
                                "orderbook_age_at_consume_ms": ob_freshness.get("age_at_consume_ms"),
                                "orderbook_fresh_for_decision": ob_freshness.get("fresh_for_decision"),
                                "orderbook_stale_reason": ob_freshness.get("stale_reason"),
                            }
                        )
                    if isinstance(l2_snapshot, dict):
                        # A2 (before_featurestore): garante que FeatureStore também reflita
                        # qualquer invalidação ocorrida antes do commit lógico (inclusive sem
                        # sinais publicados). Se a janela já foi commitada/publicada, não
                        # reescreve o histórico consumido.
                        with _l2_cache_lock:
                            _inv_map_fs = getattr(bot, "_invalidated_l2_window_keys", None)
                            _inv_fs = (
                                _inv_map_fs.get(_l2_window_key)
                                if isinstance(_inv_map_fs, dict)
                                else None
                            )
                            _committed_map_fs = getattr(bot, "_committed_l2_windows", None)
                            _already_committed_fs = (
                                isinstance(_committed_map_fs, dict)
                                and _l2_window_key in _committed_map_fs
                            )
                        if (
                            not isinstance(_inv_fs, dict)
                            and not _already_committed_fs
                            and _l2_svc_ref is not None
                            and _l2_promoted_token is not None
                            and l2_decision_eligible
                            and hasattr(_l2_svc_ref, "get_guard_token")
                        ):
                            _fs_epoch, _fs_rev, _fs_sync = _l2_svc_ref.get_guard_token()
                            if not _fs_sync or (_fs_epoch, _fs_rev) != _l2_promoted_token:
                                from orderbook_core.l2_runtime import build_window_invalidated_l2_payload

                                _inv_fs = build_window_invalidated_l2_payload(
                                    getattr(bot, "symbol", "UNKNOWN"),
                                    close_ms=close_ms,
                                    window_uid=_l2_window_uid,
                                    sync_epoch=_fs_epoch,
                                    invalidation_rev=_fs_rev,
                                    decision_delay_ms=l2_snapshot.get("decision_delay_ms"),
                                )
                                with _l2_cache_lock:
                                    if not isinstance(_inv_map_fs, dict):
                                        _inv_map_fs = {}
                                        setattr(bot, "_invalidated_l2_window_keys", _inv_map_fs)
                                    _inv_map_fs[_l2_window_key] = _l2_copy.deepcopy(_inv_fs)
                                    while len(_inv_map_fs) > 32:
                                        _inv_map_fs.pop(next(iter(_inv_map_fs)))
                                    _clear_cb_fs = getattr(bot, "clear_window_l2_snapshot_cache", None)
                                    if callable(_clear_cb_fs):
                                        _clear_cb_fs()
                        if isinstance(_inv_fs, dict) and not _already_committed_fs:
                            from orderbook_core.l2_runtime import scrub_l2_from_window_containers

                            l2_snapshot = _l2_copy.deepcopy(_inv_fs)
                            l2_decision_eligible = False
                            scrub_l2_from_window_containers(
                                features=features_to_save if isinstance(features_to_save, dict) else None,
                                final_features=final_features if isinstance(final_features, dict) else None,
                                enriched_features=(
                                    locals().get("enriched_features")
                                    if isinstance(locals().get("enriched_features"), dict)
                                    else None
                                ),
                                features_meta=_meta,
                                invalidated_payload=l2_snapshot,
                            )
                        _l2_s = l2_snapshot.get("l2_sync") if isinstance(l2_snapshot.get("l2_sync"), dict) else {}
                        _meta.update(
                            {
                                "l2_sync_state": _l2_s.get("state"),
                                "l2_fresh_for_decision": l2_snapshot.get("fresh_for_decision"),
                                "l2_unavailable_reason": l2_snapshot.get("unavailable_reason"),
                                "l2_decision_eligible": bool(l2_decision_eligible),
                                "l2_classification": l2_snapshot.get("classification"),
                                "l2_eligibility_reason": l2_snapshot.get("eligibility_reason"),
                                "l2_capability_continuous_l2": l2_snapshot.get(
                                    "capability_continuous_l2"
                                ),
                                "l2_sync_epoch": l2_snapshot.get("sync_epoch"),
                                "l2_invalidation_rev": l2_snapshot.get("invalidation_rev"),
                                "l2_timestamp_source": l2_snapshot.get("timestamp_source"),
                                "l2_is_provisional": l2_snapshot.get("is_provisional"),
                                "l2_is_finalized": l2_snapshot.get("is_finalized"),
                                "l2_decision_delay_ms": l2_snapshot.get("decision_delay_ms"),
                                "l2_replay_mode": l2_snapshot.get("replay_mode"),
                            }
                        )
                    feature_store.save_features(
                        window_id, features_to_save, metadata=_meta
                    )
            except Exception as e:
                logging.error(
                    f"Erro ao salvar features no FeatureStore: {e}",
                    exc_info=True,
                )

            # ----------------------------
            # Log estruturado de sucesso da janela
            # ----------------------------
            t_end_wall_ms = int(time.time() * 1000)
            pipeline_processing_ms = int((time.perf_counter() - t_start_perf) * 1000)
            last_trade_epoch_ms = max(
                (int(t.get("T", 0)) for t in valid_window_data if t.get("T")),
                default=close_ms,
            )
            market_data_age_at_start_ms = max(0, t_start_wall_ms - last_trade_epoch_ms)
            market_data_age_at_end_ms = max(0, t_end_wall_ms - last_trade_epoch_ms)
            window_delivery_delay_ms = max(0, t_start_wall_ms - close_ms)
            decision_delay_ms = max(0, t_end_wall_ms - close_ms)

            flow_window_status = "unknown"
            if isinstance(flow_metrics, dict):
                integrity = flow_metrics.get("flow_window_integrity")
                if isinstance(integrity, dict):
                    status_1m = integrity.get("1m")
                    if isinstance(status_1m, dict):
                        raw_status = status_1m.get("status")
                        if raw_status:
                            flow_window_status = str(raw_status)

            ob_src = "unknown"
            if isinstance(ob_event, dict):
                dq = ob_event.get("data_quality")
                if isinstance(dq, dict):
                    raw_src = dq.get("data_source")
                    if raw_src:
                        ob_src = str(raw_src)

            logging.info(
                "event=window_latency_breakdown window_id=%s window_close_ms=%d "
                "last_trade_epoch_ms=%d processing_start_ms=%d processing_end_ms=%d "
                "payload_ready_ms=%d market_data_age_at_start_ms=%d market_data_age_at_end_ms=%d "
                "window_delivery_delay_ms=%d pipeline_processing_ms=%d decision_delay_ms=%d "
                "flow_window_status=%s orderbook_source=%s",
                f"{getattr(bot, 'symbol', 'BTCUSDT')}_{close_ms}",
                close_ms,
                last_trade_epoch_ms,
                t_start_wall_ms,
                t_end_wall_ms,
                t_end_wall_ms,
                market_data_age_at_start_ms,
                market_data_age_at_end_ms,
                window_delivery_delay_ms,
                pipeline_processing_ms,
                decision_delay_ms,
                flow_window_status,
                ob_src,
            )

            try:
                ob_evt = ob_event if isinstance(ob_event, dict) else {}
                dq = ob_evt.get("data_quality") or {}
                slog.info(
                    "window_processed",
                    window_count=bot.window_count,
                    trade_count=len(valid_window_data),
                    total_volume=float(total_volume),
                    total_buy_volume=float(total_buy_volume),
                    total_sell_volume=float(total_sell_volume),
                    dynamic_delta_threshold=float(dynamic_delta_threshold),
                    orderbook_source=dq.get("data_source"),
                    orderbook_valid=ob_evt.get("is_valid"),
                    signals_count=len(signals) if signals else 0,
                    pipeline_processing_ms=pipeline_processing_ms,
                    decision_delay_ms=decision_delay_ms,
                )
            except Exception:
                pass
            # FORENSIC-AUDIT: captura janela física 1m (observacional, seção 7)
            if not _window_cancelled(cancel_event):
                try:
                    from audit_live.hooks import on_window as _fwin

                    _ohlc = (enriched.get("ohlc", {}) or {}) if isinstance(enriched, dict) else {}
                    _Ts = [int(t.get("T", 0)) for t in valid_window_data if t.get("T")]
                    # CVD: arquitetura atual só expõe estado FINAL (flow_metrics pós-janela).
                    # NÃO inventar BEFORE: registra AFTER + null/NOT_OBSERVED (seção 3).
                    _cvd_after = (flow_metrics.get("cvd") if isinstance(flow_metrics, dict) else None)
                    _fwin({
                        "window_number": bot.window_count,
                        "symbol": getattr(bot, "symbol", "BTCUSDT"),
                        "window_start_ms": close_ms - 60000,
                        "window_end_ms": close_ms,
                        "first_normalized_T": min(_Ts) if _Ts else None,
                        "last_normalized_T": max(_Ts) if _Ts else None,
                        "raw_trade_count": None,
                        "normalized_trade_count": len(valid_window_data),
                        "open": _ohlc.get("open"),
                        "high": _ohlc.get("high"),
                        "low": _ohlc.get("low"),
                        "close": _ohlc.get("close"),
                        "buy_base": float(total_buy_volume),
                        "sell_base": float(total_sell_volume),
                        "total_base": float(total_volume),
                        "delta_base": float(total_buy_volume) - float(total_sell_volume),
                        "enriched": enriched,
                        "CVD_before": None,
                        "cvd_before_status": "NOT_OBSERVED",
                        "CVD_after": _cvd_after,
                        "flow_metrics_ref": {
                            "cvd": _cvd_after,
                            "net_flow_1m": ((flow_metrics.get("order_flow", {}) or {}).get("net_flow_1m") if isinstance(flow_metrics, dict) else None),
                        },
                        "t_end_wall_ms": t_end_wall_ms,
                        "pipeline_processing_ms": pipeline_processing_ms,
                    })
                except Exception as _fe:
                    logging.warning("FORENSIC on_window falhou: %s", _fe, exc_info=True)

        except Exception as e:
            logging.error(
                f"Erro no processamento da janela #{bot.window_count}: {e}",
                exc_info=True,
            )
            try:
                slog.error(
                    "window_process_error",
                    window_count=bot.window_count,
                    error=str(e),
                )
            except Exception:
                pass
        finally:
            try:
                if "pipeline" in locals() and hasattr(pipeline, "close"):
                    pipeline.close()
            except Exception as e:
                logging.debug(f"Falha ao fechar pipeline: {e}")
