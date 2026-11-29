# orderbook/orderbook_wrapper.py
# -*- coding: utf-8 -*-

"""
Wrapper para a lógica de análise de orderbook do EnhancedMarketBot.

Equivalente aos métodos:
- _run_orderbook_analyze
- _fetch_orderbook_with_retry
- _refresh_orderbook_async
- _orderbook_fallback

do arquivo market_orchestrator.py ORIGINAL, apenas extraídos para
funções que recebem `bot` como primeiro argumento.
"""

import time
import math
import threading
import asyncio
import logging
import copy  # PATCH W-03: deepcopy para evitar mutação acidental
from typing import Any, Dict, Optional, Tuple
from collections import deque
from concurrent.futures import Future, TimeoutError as FutureTimeoutError

import config

# ── Fallback counter (rolling window) ──────────────────────
# Registra timestamps de cada fallback para contagem por hora/dia.
_fallback_timestamps: deque = deque(maxlen=1000)
_fallback_lock = threading.Lock()
_PENDING_MAX_AGE_MS = 300_000
_PENDING_MAX_WINDOWS = 5
_PENDING_FALLBACK_INIT_LOCK = threading.Lock()
_PENDING_FALLBACK_LOCKS: Dict[int, threading.Lock] = {}
from orderbook_core.structured_logging import StructuredLogger
from orderbook_core.tracing_utils import TracerWrapper
from orderbook_core.protocols import BotProtocol  # Adicionado import do protocolo

# PATCH 6.3: Import EventFactory para emergency/error
from orderbook_core.event_factory import build_emergency_orderbook_event, build_invalid_orderbook_event


def _get_pending_registry(
    bot: Any, *, create: bool
) -> Optional[Tuple[Dict[int, Tuple[Any, float]], Any]]:
    """Retorna (dict_pendentes, lock) com fallback seguro para bots falsos de teste."""
    with _PENDING_FALLBACK_INIT_LOCK:
        pending = getattr(bot, "_pending_ob_requests", None)
        if not isinstance(pending, dict):
            if not create:
                return None
            pending = {}
            setattr(bot, "_pending_ob_requests", pending)
        lock = getattr(bot, "_pending_ob_lock", None)
        if lock is None:
            bot_id = id(bot)
            lock = _PENDING_FALLBACK_LOCKS.get(bot_id)
            if lock is None:
                lock = threading.Lock()
                _PENDING_FALLBACK_LOCKS[bot_id] = lock
            try:
                setattr(bot, "_pending_ob_lock", lock)
            except Exception:
                pass
        return pending, lock


def register_pending_orderbook(
    bot: BotProtocol,
    close_ms: int,
    future: Any,
    *,
    started_monotonic: Optional[float] = None,
) -> None:
    """Registra pedido pendente por close_ms e cancela entradas mais antigas que 5 janelas."""
    reg = _get_pending_registry(bot, create=True)
    if reg is None or future is None:
        return
    pending, lock = reg
    key = int(close_ms)
    t_started = float(started_monotonic) if started_monotonic is not None else time.monotonic()
    to_cancel: list[Any] = []
    with lock:
        prev = pending.get(key)
        if prev is not None and prev[0] is not future:
            to_cancel.append(prev[0])
        pending[key] = (future, t_started)
        cutoff = key - _PENDING_MAX_AGE_MS
        stale_keys = [k for k in pending.keys() if k <= cutoff]
        for k in stale_keys:
            entry = pending.pop(k, None)
            if entry is not None:
                to_cancel.append(entry[0])
        while len(pending) > _PENDING_MAX_WINDOWS:
            oldest_key = min(pending.keys())
            entry = pending.pop(oldest_key, None)
            if entry is not None:
                to_cancel.append(entry[0])
    for old_fut in to_cancel:
        try:
            old_fut.cancel()
        except Exception:
            pass


def cancel_pending_orderbook(bot: BotProtocol, close_ms: int) -> bool:
    """Remove e cancela o pedido pendente associado a close_ms, se existir."""
    reg = _get_pending_registry(bot, create=False)
    if reg is None:
        return False
    pending, lock = reg
    with lock:
        entry = pending.pop(int(close_ms), None)
    if entry is None:
        return False
    try:
        entry[0].cancel()
    except Exception:
        pass
    return True


def cancel_all_pending_orderbooks(bot: BotProtocol) -> int:
    """Cancela e limpa todos os pedidos pendentes de orderbook no bot."""
    reg = _get_pending_registry(bot, create=False)
    if reg is None:
        return 0
    pending, lock = reg
    with lock:
        entries = list(pending.values())
        pending.clear()
    count = 0
    for fut, _t_started in entries:
        try:
            fut.cancel()
        except Exception:
            pass
        count += 1
    return count


def _pop_pending_orderbook(bot: BotProtocol, close_ms: int) -> Optional[Tuple[Any, float]]:
    """Retira e retorna (future, t_inicio_monotonic) para close_ms, se existir."""
    reg = _get_pending_registry(bot, create=False)
    if reg is None:
        return None
    pending, lock = reg
    with lock:
        return pending.pop(int(close_ms), None)


def _schedule_orderbook_analyze(
    bot: BotProtocol,
    close_ms: int,
    timeout_sec: Optional[float],
    *,
    window_id: str,
) -> Optional[Tuple[Future, float]]:
    """Valida pre-condicoes e agenda OrderBookAnalyzer.analyze() sem bloquear."""
    if bot.should_stop or getattr(bot, "is_cleaning_up", False):
        return None

    now_ms = int(time.time() * 1000)
    if close_ms <= 0 or close_ms > now_ms + 60_000:
        logging.error(f"❌ close_ms inválido: {close_ms}")
        return None

    loop = getattr(bot, "_async_loop", None)
    if loop is None:
        logging.error("❌ Loop assíncrono não inicializado")
        return None

    if loop.is_closed():
        logging.error("❌ Loop assíncrono já foi fechado")
        return None

    if (
        not getattr(bot, "_async_loop_thread", None)
        or not bot._async_loop_thread.is_alive()
    ):
        logging.error("❌ Thread do loop assíncrono não está rodando")
        return None

    sync_timeout = timeout_sec or float(
        getattr(config, "ORDERBOOK_SYNC_TIMEOUT_SEC", 1.5)
    )

    async def _wrapped_analyze() -> Optional[Dict[str, Any]]:
        try:
            inner_coro = bot.orderbook_analyzer.analyze(
                current_snapshot=None,
                event_epoch_ms=close_ms,
                window_id=window_id,
            )

            return await asyncio.wait_for(
                inner_coro,
                timeout=sync_timeout,
            )
        except asyncio.TimeoutError:
            logging.warning(
                "⏱️ Timeout interno na coroutine de orderbook (%.1fs); usando fallback",
                sync_timeout,
            )
            return None

    future = asyncio.run_coroutine_threadsafe(
        _wrapped_analyze(),
        loop,
    )
    return future, sync_timeout


# ============================================================
# 1. EXECUTA OrderBookAnalyzer.analyze() NO LOOP ASSÍNCRONO
# ============================================================

def start_orderbook_request(
    bot: BotProtocol,
    close_ms: int,
    timeout_sec: Optional[float] = None,
) -> Optional[Future]:
    """Inicia OrderBookAnalyzer.analyze() em modo nao bloqueante e retorna Future ou None."""
    try:
        scheduled = _schedule_orderbook_analyze(
            bot,
            close_ms,
            timeout_sec,
            window_id=f"C{close_ms}",
        )
        if scheduled is None:
            return None
        return scheduled[0]
    except Exception as e:
        logging.error(
            f"❌ Erro ao iniciar pedido antecipado de orderbook: {e}",
            exc_info=True,
        )
        return None


def run_orderbook_analyze(
    bot: BotProtocol,
    close_ms: int,
    timeout_sec: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """
    Equivalente a EnhancedMarketBot._run_orderbook_analyze.

    Executa OrderBookAnalyzer.analyze() no loop asyncio dedicado,
    com timeout síncrono padrão de 1.5s.
    """
    # Valida pre-condicoes antes de abrir tracer, preservando comportamento original
    if bot.should_stop or getattr(bot, "is_cleaning_up", False):
        return None

    now_ms = int(time.time() * 1000)
    if close_ms <= 0 or close_ms > now_ms + 60_000:
        logging.error(f"❌ close_ms inválido: {close_ms}")
        return None

    loop = getattr(bot, "_async_loop", None)
    if loop is None:
        logging.error("❌ Loop assíncrono não inicializado")
        return None

    if loop.is_closed():
        logging.error("❌ Loop assíncrono já foi fechado")
        return None

    if (
        not getattr(bot, "_async_loop_thread", None)
        or not bot._async_loop_thread.is_alive()
    ):
        logging.error("❌ Thread do loop assíncrono não está rodando")
        return None

    tracer = TracerWrapper(
        service_name="orderbook_service",
        component="wrapper",
        symbol=getattr(bot, "symbol", "UNKNOWN"),
    )

    try:
        with tracer.start_span(
            "run_orderbook_analyze",
            {
                "close_ms": close_ms,
                "window_count": getattr(bot, "window_count", None),
            },
        ):
            scheduled = _schedule_orderbook_analyze(
                bot,
                close_ms,
                timeout_sec,
                window_id=f"W{bot.window_count:04d}",
            )
            if scheduled is None:
                return None
            future, sync_timeout = scheduled

            try:
                # Timeout externo ligeiramente superior para margem de escalonamento
                outer_timeout = sync_timeout + 0.5
                return future.result(timeout=outer_timeout)
            except FutureTimeoutError:
                logging.warning(
                    "⏱️ Timeout externo ao aguardar resultado síncrono do orderbook (%.1fs) - cancelando Future",
                    outer_timeout,
                )
                future.cancel()
                return None

    except Exception as e:
        logging.error(
            f"❌ Erro ao buscar orderbook (async loop): {e}",
            exc_info=True,
        )
        return None


def _await_pending_orderbook(
    future: Any,
    t_started: float,
    sync_timeout: float,
) -> Tuple[Optional[Dict[str, Any]], int]:
    """Aguarda Future pendente ate a margem restante sem ampliar o outer_timeout."""
    t_wait_start = time.monotonic()
    remaining = max(0.0, (t_started + sync_timeout + 0.5) - t_wait_start)
    ob_event: Optional[Dict[str, Any]] = None
    try:
        ob_event = future.result(timeout=remaining)
    except FutureTimeoutError:
        logging.warning(
            "⏱️ Timeout externo ao aguardar resultado pendente do orderbook (%.1fs) - cancelando Future",
            sync_timeout + 0.5,
        )
        try:
            future.cancel()
        except Exception:
            pass
    except Exception as e:
        logging.error(
            f"❌ Erro ao aguardar orderbook pendente (async loop): {e}",
            exc_info=True,
        )
        try:
            future.cancel()
        except Exception:
            pass
    espera_ms = int(round((time.monotonic() - t_wait_start) * 1000))
    return ob_event, espera_ms


def _log_ob_close_consumed(
    pending_consumed: bool,
    close_ms: int,
    espera_ms: int,
    offset_ms: Optional[int],
) -> None:
    if pending_consumed:
        logging.info(
            "[OB-CLOSE] consumido close_ms=%s espera_ms=%s offset_ms=%s",
            close_ms,
            espera_ms,
            offset_ms,
        )


# ============================================================
# 2. FETCH COM RETRY + FALLBACK (PATCH W-02A: salvar sucesso sob lock)
# ============================================================

_DEFAULT_NEGATIVE_OFFSET_TOLERANCE_MS = 500


def _get_negative_offset_tolerance_ms() -> int:
    """Lê ORDERBOOK_NEGATIVE_OFFSET_TOLERANCE_MS de config; valores inválidos caem em 500ms."""
    raw = getattr(
        config,
        "ORDERBOOK_NEGATIVE_OFFSET_TOLERANCE_MS",
        _DEFAULT_NEGATIVE_OFFSET_TOLERANCE_MS,
    )
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return _DEFAULT_NEGATIVE_OFFSET_TOLERANCE_MS
    if not math.isfinite(raw) or raw < 0:
        return _DEFAULT_NEGATIVE_OFFSET_TOLERANCE_MS
    return int(raw)


def _should_store_background_snapshot(
    evt: Any, started_ms: int, tolerance_ms: int
) -> Tuple[bool, str]:
    """Decide se o snapshot do refresh em segundo plano pode virar cache.

    Rejeita snapshot sem exchange_ms valido ou anterior ao inicio do refresh
    menos a tolerancia. Sem limite positivo. Nao altera evt.
    """
    if not isinstance(evt, dict):
        return False, "exchange_ms_ausente"
    timestamps = evt.get("timestamps")
    if not isinstance(timestamps, dict):
        return False, "exchange_ms_ausente"
    exchange_ms = timestamps.get("exchange_ms")
    if isinstance(exchange_ms, bool) or not isinstance(exchange_ms, (int, float)):
        return False, "exchange_ms_ausente"
    if not math.isfinite(exchange_ms) or exchange_ms <= 0:
        return False, "exchange_ms_ausente"
    if exchange_ms < started_ms - tolerance_ms:
        return False, "snapshot_anterior_ao_inicio"
    return True, "ok"


def fetch_orderbook_with_retry(
    bot: BotProtocol,
    close_ms: int,
    timeout_sec: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Equivalente a EnhancedMarketBot._fetch_orderbook_with_retry.
    Consome pedido antecipado pendente quando existir; senão executa fetch síncrono
    com timeout de 1.5s e, em atraso/erro/timeout, recorre a cache_bg/fallback.
    """
    sync_timeout = timeout_sec or float(getattr(config, "ORDERBOOK_SYNC_TIMEOUT_SEC", 1.5))
    pending_entry = _pop_pending_orderbook(bot, close_ms)
    pending_consumed = pending_entry is not None
    espera_ms = 0
    consumed_offset_ms: Optional[int] = None

    try:
        if pending_entry is not None:
            pending_future, t_started = pending_entry
            ob_event, espera_ms = _await_pending_orderbook(
                pending_future, t_started, sync_timeout
            )
        else:
            try:
                ob_event = run_orderbook_analyze(bot, close_ms, timeout_sec=sync_timeout)
            except TypeError:
                ob_event = run_orderbook_analyze(bot, close_ms)
        if ob_event and ob_event.get("is_valid", False):
            ob_data = ob_event.get("orderbook_data", {}) or {}
            bid_depth = float(ob_data.get("bid_depth_usd", 0.0))
            ask_depth = float(ob_data.get("ask_depth_usd", 0.0))

            min_depth = float(
                getattr(config, "ORDERBOOK_MIN_DEPTH_USD", 500.0)
            )
            if bid_depth >= min_depth or ask_depth >= min_depth:
                exchange_ms = (
                    ob_event.get("timestamps", {}).get("exchange_ms")
                    or int(time.time() * 1000)
                )
                snapshot_offset_ms = int(exchange_ms - close_ms)
                consumed_offset_ms = snapshot_offset_ms

                max_offset_ms = int(sync_timeout * 1000)
                neg_tolerance_ms = _get_negative_offset_tolerance_ms()
                offset_warning: Optional[str] = None
                if snapshot_offset_ms > max_offset_ms:
                    offset_warning = (
                        f"⏱️ Snapshot obtido com offset excessivo ({snapshot_offset_ms}ms > {max_offset_ms}ms). "
                        "Recorrendo ao cache background para conformidade com SLA de timeout."
                    )
                elif snapshot_offset_ms < -neg_tolerance_ms:
                    offset_warning = (
                        f"⏱️ Snapshot obtido com offset negativo excessivo ({snapshot_offset_ms}ms < -{neg_tolerance_ms}ms). "
                        "Recorrendo ao cache background."
                    )

                if offset_warning is not None:
                    logging.warning(offset_warning)
                    fallback = orderbook_fallback(bot, close_ms)
                    refresh_orderbook_async(bot, close_ms)
                    _log_ob_close_consumed(
                        pending_consumed, close_ms, espera_ms, consumed_offset_ms
                    )
                    return fallback

                ob_event["source_type"] = "live_sync"
                ob_event["source"] = "live_sync"
                ob_event["snapshot_offset_ms"] = snapshot_offset_ms
                ob_data["source"] = "live_sync"
                ob_data["source_type"] = "live_sync"
                ob_data["snapshot_offset_ms"] = snapshot_offset_ms
                ob_data["timestamps"] = ob_event.get("timestamps", {})
                ob_event["orderbook_data"] = ob_data

                # PATCH W-02A: Salvar sucesso sob lock
                with bot._orderbook_refresh_lock:
                    # PATCH W-03: deepcopy para isolamento total
                    bot.last_valid_orderbook = copy.deepcopy(ob_event)
                    bot.last_valid_orderbook_time = time.time()
                    bot.orderbook_fetch_failures = 0
                    # Heartbeat de progresso do estágio orderbook
                    try:
                        getattr(bot, "health_monitor", None).heartbeat("orderbook")
                    except Exception:
                        pass
                logging.debug(f"✅ Orderbook LIVE SYNC OK - Janela #{getattr(bot, 'window_count', '?')} (offset={snapshot_offset_ms}ms)")
                # FORENSIC-AUDIT: captura snapshot REST (observacional, sem mudar retorno)
                try:
                    from audit_live.hooks import on_orderbook_record as _fob

                    _fob({
                        "record_type": "REST_SNAPSHOT",
                        "close_ms": close_ms,
                        "exchange_ms": exchange_ms,
                        "snapshot_offset_ms": snapshot_offset_ms,
                        "bid_depth_usd": bid_depth,
                        "ask_depth_usd": ask_depth,
                        "source": "live_sync",
                        "requested_at_ms": close_ms,
                        "received_at_ms": int(time.time() * 1000),
                    })
                except Exception as _fe:
                    logging.warning("FORENSIC orderbook hook falhou: %s", _fe, exc_info=True)

                # Logger estruturado
                slog = StructuredLogger("orderbook_wrapper", getattr(bot, "symbol", "UNKNOWN"))
                try:
                    slog.info(
                        "orderbook_ok",
                        window_id=getattr(bot, "window_count", 0),
                        bid_depth_usd=bid_depth,
                        ask_depth_usd=ask_depth,
                        min_depth_usd=min_depth,
                        source="live_sync",
                        snapshot_offset_ms=snapshot_offset_ms,
                    )
                except Exception:
                    pass

                _log_ob_close_consumed(
                    pending_consumed, close_ms, espera_ms, consumed_offset_ms
                )
                return ob_event
            else:
                logging.warning(
                    "⚠️ Orderbook com liquidez baixa (best-effort)"
                )
    except Exception as e:
        logging.error(
            f"❌ Erro ao buscar orderbook síncrono (timeout={sync_timeout}s): {e}"
        )

    # fallback + async background refresh
    fallback = orderbook_fallback(bot, close_ms)
    refresh_orderbook_async(bot, close_ms)
    _log_ob_close_consumed(
        pending_consumed,
        close_ms,
        espera_ms,
        consumed_offset_ms if consumed_offset_ms is not None else fallback.get("snapshot_offset_ms"),
    )
    return fallback


# ============================================================
# 3. CARREGAMENTO EM SEGUNDO PLANO (PATCH 1 - THREAD SAFETY)
# ============================================================

def refresh_orderbook_async(bot: BotProtocol, close_ms: int) -> None:
    if not getattr(bot, "_orderbook_background_refresh", False):
        return

    now = time.time()

    # Tudo dentro do lock para evitar race conditions
    with bot._orderbook_refresh_lock:
        if now - bot._last_async_ob_refresh < bot._orderbook_bg_min_interval:
            return

        thr = getattr(bot, "_orderbook_refresh_thread", None)
        if thr and thr.is_alive():
            return

        bot._last_async_ob_refresh = now

        def _worker() -> None:
            try:
                started_ms = int(time.time() * 1000)
                evt = run_orderbook_analyze(bot, close_ms)
                if evt and evt.get("is_valid", False):
                    store_ok, store_reason = _should_store_background_snapshot(
                        evt, started_ms, _get_negative_offset_tolerance_ms()
                    )
                    if not store_ok:
                        logging.warning(
                            f"Orderbook background descartado (motivo={store_reason}); cache anterior mantido"
                        )
                        return
                    # Protege escrita do estado compartilhado
                    with bot._orderbook_refresh_lock:
                        # PATCH W-03: deepcopy para isolamento total
                        bot.last_valid_orderbook = copy.deepcopy(evt)
                        bot.last_valid_orderbook_time = time.time()
                        bot.orderbook_fetch_failures = 0
                        # Heartbeat de progresso do estágio orderbook
                        try:
                            getattr(bot, "health_monitor", None).heartbeat("orderbook")
                        except Exception:
                            pass
                    logging.info("♻️ Orderbook cache atualizado em background")
            except Exception as e:
                logging.debug(f"Falha na atualização assíncrona do orderbook: {e}")

        bot._orderbook_refresh_thread = threading.Thread(
            target=_worker,
            daemon=True,
            name=f"OB_Refresh_{getattr(bot, 'window_count', 0):04d}",
        )
        bot._orderbook_refresh_thread.start()


# ============================================================
# 4. FALLBACK DO ORDERBOOK (PATCH W-01, W-02B, W-03, 19)
# ============================================================

def orderbook_fallback(
    bot: BotProtocol,
    close_ms: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Equivalente a EnhancedMarketBot._orderbook_fallback.
    Usa cache de segundo plano com source='cache_bg' e calcula snapshot_offset_ms.
    """

    slog = StructuredLogger("orderbook_wrapper", getattr(bot, "symbol", "UNKNOWN"))

    fallback_max_age = getattr(config, "ORDERBOOK_FALLBACK_MAX_AGE", 600)

    # PATCH W-02B: Capturar estado sob lock
    with bot._orderbook_refresh_lock:
        bot.orderbook_fetch_failures += 1
        failures = bot.orderbook_fetch_failures
        last_evt = bot.last_valid_orderbook
        last_time = bot.last_valid_orderbook_time

    # PATCH W-01: Obter schema_version corretamente
    schema_version = "2.1.0"
    if last_evt and isinstance(last_evt, dict):
        schema_version = last_evt.get("schema_version", "2.1.0")

    # usar cache se não estiver muito velho
    if last_evt and (time.time() - last_time < fallback_max_age):
        age = time.time() - last_time

        # ── Registrar fallback no rolling counter ──
        now = time.time()
        with _fallback_lock:
            _fallback_timestamps.append(now)
            # Contar fallbacks na última hora e nas últimas 24h
            cutoff_1h = now - 3600
            cutoff_24h = now - 86400
            count_1h = sum(1 for t in _fallback_timestamps if t >= cutoff_1h)
            count_24h = sum(1 for t in _fallback_timestamps if t >= cutoff_24h)

        ref_close = close_ms if close_ms and close_ms > 0 else int(now * 1000)
        exchange_ms = (
            last_evt.get("timestamps", {}).get("exchange_ms")
            or int(last_time * 1000)
        )
        # Harmonização de semântica: defasagem temporal positiva do snapshot em relação ao corte
        snapshot_offset_ms = int(abs(ref_close - exchange_ms))
        cache_age_ms = snapshot_offset_ms

        logging.warning(
            f"Usando orderbook em cache background (source=cache_bg, age={age:.1f}s, offset={snapshot_offset_ms}ms) "
            f"após {failures} falhas | fallbacks: {count_1h}/1h, {count_24h}/24h"
        )

        # PATCH W-03: deepcopy para evitar mutação acidental
        ob_event = copy.deepcopy(last_evt)
        ob_event["source_type"] = "cache_bg"
        ob_event["source"] = "cache_bg"
        ob_event["snapshot_offset_ms"] = snapshot_offset_ms
        ob_event["cache_age_ms"] = cache_age_ms

        ob_data = ob_event.setdefault("orderbook_data", {})
        ob_data["source"] = "cache_bg"
        ob_data["source_type"] = "cache_bg"
        ob_data["snapshot_offset_ms"] = snapshot_offset_ms
        ob_data["cache_age_ms"] = cache_age_ms
        ob_data["timestamps"] = ob_event.get("timestamps", {})

        ob_event["data_quality"] = {
            "is_valid": True,
            "data_source": "cache",
            "age_seconds": round(age, 2),
            "fallbacks_1h": count_1h,
            "fallbacks_24h": count_24h,
            "emergency_mode": False,
        }

        try:
            slog.warning(
                "orderbook_fallback_cache",
                age_seconds=age,
                failures=failures,
                fallbacks_1h=count_1h,
                fallbacks_24h=count_24h,
                source="cache_bg",
                snapshot_offset_ms=snapshot_offset_ms,
            )
        except Exception:
            pass

        return ob_event

    # modo emergência
    if getattr(bot, "orderbook_emergency_mode", True):
        logging.warning(
            f"🚨 MODO EMERGÊNCIA: Orderbook indisponível "
            f"(falhas: {failures})"
        )

        symbol = getattr(bot, "symbol", None) or getattr(bot, "market_symbol", None) or "UNKNOWN"
        
        # PATCH 6.3.2: Usar EventFactory para emergency
        thresholds = {
            "ORDERBOOK_CRITICAL_IMBALANCE": getattr(config, "ORDERBOOK_CRITICAL_IMBALANCE", 0.95),
            "ORDERBOOK_MIN_DOMINANT_USD": getattr(config, "ORDERBOOK_MIN_DOMINANT_USD", 2_000_000.0),
            "ORDERBOOK_MIN_RATIO_DOM": getattr(config, "ORDERBOOK_MIN_RATIO_DOM", 20.0),
        }

        engine_version = None
        try:
            if last_evt and isinstance(last_evt, dict):
                engine_version = last_evt.get("engine_version")
        except Exception:
            engine_version = None

        try:
            slog.error(
                "orderbook_emergency_mode",
                failures=failures,
            )
        except Exception:
            pass

        return build_emergency_orderbook_event(
            symbol=symbol,
            schema_version=schema_version,
            engine_version=engine_version,
            ts_ms=int(time.time() * 1000),
            failures=failures,
            bid_depth_usd=1000.0,
            ask_depth_usd=1000.0,
            top_n=getattr(bot, "orderbook_top_n", 20),
            ob_limit=getattr(bot, "orderbook_limit", 100),
            thresholds=thresholds,
            health_stats={
                "emergency_uses": failures,
            },
        )

    # indisponível total → retorna inválido
    logging.error(
        f"❌ Orderbook totalmente indisponível "
        f"(falhas consecutivas: {failures})"
    )

    symbol = getattr(bot, "symbol", None) or getattr(bot, "market_symbol", None) or "UNKNOWN"
    
    # PATCH 6.3.3: Usar EventFactory para indisponibilidade total
    thresholds = {
        "ORDERBOOK_CRITICAL_IMBALANCE": getattr(config, "ORDERBOOK_CRITICAL_IMBALANCE", 0.95),
        "ORDERBOOK_MIN_DOMINANT_USD": getattr(config, "ORDERBOOK_MIN_DOMINANT_USD", 2_000_000.0),
        "ORDERBOOK_MIN_RATIO_DOM": getattr(config, "ORDERBOOK_MIN_RATIO_DOM", 20.0),
    }

    engine_version = None
    try:
        if last_evt and isinstance(last_evt, dict):
            engine_version = last_evt.get("engine_version")
    except Exception:
        engine_version = None

    try:
        slog.error(
            "orderbook_fallback_error",
            failures=failures,
        )
    except Exception:
        pass

    return build_invalid_orderbook_event(
        symbol=symbol,
        schema_version=schema_version,
        engine_version=engine_version,
        ts_ms=int(time.time() * 1000),
        error_msg="Failed after max retries",
        severity="ERROR",
        top_n=getattr(bot, "orderbook_top_n", 20),
        ob_limit=getattr(bot, "orderbook_limit", 100),
        thresholds=thresholds,
        health_stats={
            "emergency_uses": 0,
        },
    )
