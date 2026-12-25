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
from typing import Any, Dict, List, Optional
from collections import deque
from concurrent.futures import TimeoutError as FutureTimeoutError

import config

# ── Fallback counter (rolling window) ──────────────────────
# Registra timestamps de cada fallback para contagem por hora/dia.
_fallback_timestamps: deque = deque(maxlen=1000)
_fallback_lock = threading.Lock()
from orderbook_core.structured_logging import StructuredLogger
from orderbook_core.tracing_utils import TracerWrapper
from orderbook_core.protocols import BotProtocol  # Adicionado import do protocolo

# PATCH 6.3: Import EventFactory para emergency/error
from orderbook_core.event_factory import build_emergency_orderbook_event, build_invalid_orderbook_event

DEFAULT_ORDERBOOK_DECISION_MAX_AGE_SEC: float = 15.0


def get_orderbook_decision_max_age_ms() -> int:
    """Retorna o limite explícito de freshness (ms) para decisões dependentes de orderbook.

    Distinto do SLA de offset do fetch síncrono (ORDERBOOK_SYNC_TIMEOUT_SEC = 1.5s)
    e da retenção operacional de fallback (ORDERBOOK_FALLBACK_MAX_AGE).
    """
    explicit_ms = getattr(config, "ORDERBOOK_DECISION_MAX_AGE_MS", None)
    if isinstance(explicit_ms, (int, float)) and not isinstance(explicit_ms, bool):
        if math.isfinite(float(explicit_ms)) and float(explicit_ms) > 0:
            return int(round(float(explicit_ms)))
    raw_sec = getattr(
        config,
        "ORDERBOOK_DECISION_MAX_AGE_SEC",
        getattr(config, "ORDERBOOK_CACHE_TTL", DEFAULT_ORDERBOOK_DECISION_MAX_AGE_SEC),
    )
    try:
        sec = float(raw_sec)
        if math.isfinite(sec) and sec > 0:
            return int(round(sec * 1000.0))
    except (TypeError, ValueError):
        pass
    return int(round(DEFAULT_ORDERBOOK_DECISION_MAX_AGE_SEC * 1000.0))


def _extract_valid_exchange_ms(ob_event: Optional[Dict[str, Any]]) -> Optional[int]:
    """Extrai timestamps.exchange_ms bruto sem fabricar relógio local."""
    if not isinstance(ob_event, dict):
        return None
    ts_block = ob_event.get("timestamps")
    if not isinstance(ts_block, dict):
        ob_inner = ob_event.get("orderbook_data")
        if isinstance(ob_inner, dict) and isinstance(ob_inner.get("timestamps"), dict):
            ts_block = ob_inner["timestamps"]
        else:
            return None
    raw_ex = ts_block.get("exchange_ms")
    if isinstance(raw_ex, (int, float)) and not isinstance(raw_ex, bool):
        if math.isfinite(float(raw_ex)) and int(raw_ex) > 0:
            return int(raw_ex)
    return None


def _has_structurally_valid_depth(ob_event: Dict[str, Any]) -> bool:
    """Valida presença estrutural de book real (sem zeros/neutros sintéticos)."""
    ob_data = (
        ob_event.get("orderbook_data")
        if isinstance(ob_event.get("orderbook_data"), dict)
        else ob_event
    )
    if not isinstance(ob_data, dict) or not ob_data:
        return False
    bid_d = ob_data.get("bid_depth_usd")
    ask_d = ob_data.get("ask_depth_usd")
    has_numeric_depth = False
    if bid_d is not None or ask_d is not None:
        try:
            bd = float(bid_d) if bid_d is not None else 0.0
            ad = float(ask_d) if ask_d is not None else 0.0
        except (TypeError, ValueError):
            return False
        if not (math.isfinite(bd) and math.isfinite(ad)) or bd < 0.0 or ad < 0.0:
            return False
        has_numeric_depth = (bd > 0.0) or (ad > 0.0)
    bids = ob_data.get("bids")
    asks = ob_data.get("asks")
    has_levels = bool(
        (isinstance(bids, list) and len(bids) > 0)
        or (isinstance(asks, list) and len(asks) > 0)
    )
    return has_numeric_depth or has_levels


def evaluate_orderbook_freshness(
    ob_event: Optional[Dict[str, Any]],
    *,
    close_ms: Optional[int] = None,
    consumed_at_ms: Optional[int] = None,
    decision_max_age_ms: Optional[int] = None,
    fetch_rejected_reason: Optional[str] = None,
) -> Dict[str, Any]:
    """Avalia freshness para decisão separadamente da validade estrutural do snapshot.

    Fail-closed: book ausente, inválido, emergency ou com idade desconhecida retorna
    ``fresh_for_decision=False`` com ``stale_reason`` explícito, sem alterar timestamps brutos.
    """
    max_age_ms = (
        get_orderbook_decision_max_age_ms()
        if decision_max_age_ms is None
        else max(0, int(decision_max_age_ms))
    )
    if not ob_event or not isinstance(ob_event, dict):
        return {
            "consumed": False,
            "source": "unavailable",
            "is_structurally_valid": False,
            "age_at_consume_ms": None,
            "decision_max_age_ms": max_age_ms,
            "fresh_for_decision": False,
            "stale_reason": "ORDERBOOK_UNAVAILABLE",
        }

    dq = ob_event.get("data_quality") if isinstance(ob_event.get("data_quality"), dict) else {}
    raw_src = ob_event.get("source")
    raw_src_type = ob_event.get("source_type")
    raw_dq_src = dq.get("data_source")
    if isinstance(raw_src, str) and raw_src.strip():
        source = raw_src.strip()
    elif isinstance(raw_src_type, str) and raw_src_type.strip():
        source = raw_src_type.strip()
    elif isinstance(raw_dq_src, str) and raw_dq_src.strip():
        source = raw_dq_src.strip()
    else:
        source = "unknown"

    emergency = bool(
        ob_event.get("emergency_mode", False)
        or dq.get("emergency_mode", False)
        or source == "emergency"
        or raw_dq_src == "emergency"
    )
    if emergency:
        return {
            "consumed": True,
            "source": "emergency",
            "is_structurally_valid": False,
            "age_at_consume_ms": None,
            "decision_max_age_ms": max_age_ms,
            "fresh_for_decision": False,
            "stale_reason": "ORDERBOOK_UNAVAILABLE",
        }

    is_valid_flag = bool(ob_event.get("is_valid", False))
    should_skip = bool(ob_event.get("should_skip", False))
    if (
        not is_valid_flag
        or should_skip
        or source in ("invalid", "error", "unavailable")
        or raw_dq_src in ("error", "invalid", "unavailable")
    ):
        norm_src = source if source != "unknown" else str(raw_dq_src or "invalid")
        reason = "ORDERBOOK_UNAVAILABLE" if norm_src == "unavailable" else "ORDERBOOK_INVALID"
        return {
            "consumed": True,
            "source": norm_src,
            "is_structurally_valid": False,
            "age_at_consume_ms": None,
            "decision_max_age_ms": max_age_ms,
            "fresh_for_decision": False,
            "stale_reason": reason,
        }

    if not _has_structurally_valid_depth(ob_event):
        return {
            "consumed": True,
            "source": source,
            "is_structurally_valid": False,
            "age_at_consume_ms": None,
            "decision_max_age_ms": max_age_ms,
            "fresh_for_decision": False,
            "stale_reason": "ORDERBOOK_INVALID",
        }

    ex_ms = _extract_valid_exchange_ms(ob_event)
    if ex_ms is None:
        return {
            "consumed": True,
            "source": source,
            "is_structurally_valid": True,
            "age_at_consume_ms": None,
            "decision_max_age_ms": max_age_ms,
            "fresh_for_decision": False,
            "stale_reason": "ORDERBOOK_AGE_UNKNOWN",
        }

    close_i = (
        int(close_ms)
        if isinstance(close_ms, (int, float))
        and not isinstance(close_ms, bool)
        and int(close_ms) > 0
        else None
    )
    age_ms: Optional[int] = None

    use_consumed_clock = False
    if (
        consumed_at_ms is not None
        and isinstance(consumed_at_ms, (int, float))
        and not isinstance(consumed_at_ms, bool)
        and int(consumed_at_ms) > 0
    ):
        c_ms = int(consumed_at_ms)
        # Se close_ms e ex_ms são históricos (ex.: replay/fixture) e c_ms é wall-clock atual
        # deslocado por >1h de ambos, não envenenar a idade com o relógio de replay.
        if not (
            close_i is not None
            and abs(c_ms - close_i) > 3_600_000
            and abs(c_ms - ex_ms) > 3_600_000
        ):
            use_consumed_clock = True
            if c_ms < ex_ms - 5_000:
                return {
                    "consumed": True,
                    "source": source,
                    "is_structurally_valid": True,
                    "age_at_consume_ms": None,
                    "decision_max_age_ms": max_age_ms,
                    "fresh_for_decision": False,
                    "stale_reason": "ORDERBOOK_AGE_UNKNOWN",
                }
            age_ms = max(0, c_ms - ex_ms)
            if close_i is not None and close_i > ex_ms:
                age_ms = max(age_ms, close_i - ex_ms)

    if not use_consumed_clock:
        existing_age = ob_event.get("age_at_consume_ms")
        if (
            isinstance(existing_age, (int, float))
            and not isinstance(existing_age, bool)
            and math.isfinite(float(existing_age))
            and float(existing_age) >= 0.0
        ):
            age_ms = int(round(float(existing_age)))
            if close_i is not None and close_i > ex_ms:
                age_ms = max(age_ms, close_i - ex_ms)
        else:
            candidates: List[int] = []
            ts_block = ob_event.get("timestamps") if isinstance(ob_event.get("timestamps"), dict) else {}
            recv_ms = ts_block.get("received_ms")
            if (
                isinstance(recv_ms, (int, float))
                and not isinstance(recv_ms, bool)
                and int(recv_ms) >= ex_ms
            ):
                candidates.append(int(recv_ms) - ex_ms)
            if close_i is not None:
                if ex_ms <= close_i:
                    candidates.append(close_i - ex_ms)
                elif not candidates:
                    candidates.append(ex_ms - close_i)
            c_age = ob_event.get("cache_age_ms")
            if (
                isinstance(c_age, (int, float))
                and not isinstance(c_age, bool)
                and math.isfinite(float(c_age))
                and float(c_age) >= 0.0
            ):
                candidates.append(int(round(float(c_age))))
            dq_age = dq.get("age_seconds")
            if (
                isinstance(dq_age, (int, float))
                and not isinstance(dq_age, bool)
                and math.isfinite(float(dq_age))
                and float(dq_age) > 0.0
            ):
                candidates.append(int(round(float(dq_age) * 1000.0)))
            if candidates:
                age_ms = max(candidates)

    if age_ms is None:
        return {
            "consumed": True,
            "source": source,
            "is_structurally_valid": True,
            "age_at_consume_ms": None,
            "decision_max_age_ms": max_age_ms,
            "fresh_for_decision": False,
            "stale_reason": "ORDERBOOK_AGE_UNKNOWN",
        }

    prior_reject = fetch_rejected_reason or ob_event.get("fetch_rejected_reason")
    if age_ms <= max_age_ms:
        fresh = True
        stale_reason = None
    else:
        fresh = False
        if isinstance(prior_reject, str) and prior_reject:
            stale_reason = f"{prior_reject}_CACHE_STALE"
        elif "cache" in source or raw_dq_src == "cache":
            stale_reason = "ORDERBOOK_CACHE_STALE"
        else:
            stale_reason = "ORDERBOOK_SNAPSHOT_STALE"

    return {
        "consumed": True,
        "source": source,
        "is_structurally_valid": True,
        "age_at_consume_ms": int(age_ms),
        "decision_max_age_ms": max_age_ms,
        "fresh_for_decision": fresh,
        "stale_reason": stale_reason,
    }


def stamp_orderbook_freshness(
    ob_event: Dict[str, Any],
    *,
    close_ms: Optional[int] = None,
    consumed_at_ms: Optional[int] = None,
    decision_max_age_ms: Optional[int] = None,
    fetch_rejected_reason: Optional[str] = None,
) -> Dict[str, Any]:
    """Carimba metadados explícitos de freshness no snapshot sem alterar timestamps brutos."""
    freshness = evaluate_orderbook_freshness(
        ob_event,
        close_ms=close_ms,
        consumed_at_ms=consumed_at_ms,
        decision_max_age_ms=decision_max_age_ms,
        fetch_rejected_reason=fetch_rejected_reason,
    )
    if isinstance(ob_event, dict):
        ob_event["orderbook_freshness"] = dict(freshness)
        ob_event["age_at_consume_ms"] = freshness["age_at_consume_ms"]
        ob_event["fresh_for_decision"] = freshness["fresh_for_decision"]
        ob_event["stale_reason"] = freshness["stale_reason"]
        ob_event["decision_max_age_ms"] = freshness["decision_max_age_ms"]
        if fetch_rejected_reason and not ob_event.get("fetch_rejected_reason"):
            ob_event["fetch_rejected_reason"] = fetch_rejected_reason
        dq = ob_event.get("data_quality")
        if isinstance(dq, dict):
            dq["age_at_consume_ms"] = freshness["age_at_consume_ms"]
            dq["fresh_for_decision"] = freshness["fresh_for_decision"]
            dq["stale_reason"] = freshness["stale_reason"]
            dq["decision_max_age_ms"] = freshness["decision_max_age_ms"]
        ob_data = ob_event.get("orderbook_data")
        if isinstance(ob_data, dict) and ob_data:
            ob_data["age_at_consume_ms"] = freshness["age_at_consume_ms"]
            ob_data["fresh_for_decision"] = freshness["fresh_for_decision"]
            ob_data["stale_reason"] = freshness["stale_reason"]
    return freshness


# ============================================================
# 1. EXECUTA OrderBookAnalyzer.analyze() NO LOOP ASSÍNCRONO
# ============================================================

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

    # Se o bot está em processo de shutdown, não agendar novas corotinas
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

    # Verifica se loop está rodando
    if loop.is_closed():
        logging.error("❌ Loop assíncrono já foi fechado")
        return None

    # Verifica se thread do loop está viva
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
            # Wrapper assíncrono com timeout interno via asyncio.wait_for
            sync_timeout = timeout_sec or float(
                getattr(config, "ORDERBOOK_SYNC_TIMEOUT_SEC", 1.5)
            )

            async def _wrapped_analyze() -> Optional[Dict[str, Any]]:
                try:
                    inner_coro = bot.orderbook_analyzer.analyze(
                        current_snapshot=None,
                        event_epoch_ms=close_ms,
                        window_id=f"W{bot.window_count:04d}",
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

            # Envia a coroutine wrapper para o loop assíncrono dedicado (em outra thread)
            future = asyncio.run_coroutine_threadsafe(
                _wrapped_analyze(),
                loop,
            )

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


# ============================================================
# 2. FETCH COM RETRY + FALLBACK (PATCH W-02A: salvar sucesso sob lock)
# ============================================================

def fetch_orderbook_with_retry(
    bot: BotProtocol,
    close_ms: int,
    timeout_sec: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Equivalente a EnhancedMarketBot._fetch_orderbook_with_retry.
    Executa fetch síncrono com timeout de 1.5s; se timeout, recorre a cache_bg.
    """
    sync_timeout = timeout_sec or float(getattr(config, "ORDERBOOK_SYNC_TIMEOUT_SEC", 1.5))
    reject_reason: Optional[str] = None
    try:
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
                exchange_ms = _extract_valid_exchange_ms(ob_event)
                snapshot_offset_ms = (
                    int(exchange_ms - close_ms) if exchange_ms is not None else None
                )

                max_offset_ms = int(sync_timeout * 1000)
                if snapshot_offset_ms is not None and snapshot_offset_ms > max_offset_ms:
                    logging.warning(
                        f"⏱️ Snapshot obtido com offset excessivo ({snapshot_offset_ms}ms > {max_offset_ms}ms). "
                        "Recorrendo ao cache background para conformidade com SLA de timeout."
                    )
                    fallback = orderbook_fallback(
                        bot,
                        close_ms,
                        fetch_rejected_reason="FETCH_OFFSET_EXCEEDED",
                    )
                    refresh_orderbook_async(bot, close_ms)
                    return fallback

                consumed_at_ms = int(time.time() * 1000)
                ob_event["source_type"] = "live_sync"
                ob_event["source"] = "live_sync"
                ob_event["snapshot_offset_ms"] = snapshot_offset_ms
                ob_data["source"] = "live_sync"
                ob_data["source_type"] = "live_sync"
                ob_data["snapshot_offset_ms"] = snapshot_offset_ms
                if "timestamps" in ob_event and isinstance(ob_event.get("timestamps"), dict):
                    ob_data["timestamps"] = ob_event["timestamps"]
                else:
                    ob_data.setdefault("timestamps", {})
                ob_event["orderbook_data"] = ob_data
                freshness = stamp_orderbook_freshness(
                    ob_event,
                    close_ms=close_ms,
                    consumed_at_ms=consumed_at_ms,
                )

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
                logging.debug(
                    f"✅ Orderbook LIVE SYNC OK - Janela #{getattr(bot, 'window_count', '?')} "
                    f"(offset={snapshot_offset_ms}ms, age_at_consume_ms={freshness['age_at_consume_ms']}, "
                    f"fresh_for_decision={freshness['fresh_for_decision']})"
                )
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
                        "received_at_ms": consumed_at_ms,
                        "age_at_consume_ms": freshness["age_at_consume_ms"],
                        "fresh_for_decision": freshness["fresh_for_decision"],
                        "stale_reason": freshness["stale_reason"],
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
                        age_at_consume_ms=freshness["age_at_consume_ms"],
                        fresh_for_decision=freshness["fresh_for_decision"],
                        stale_reason=freshness["stale_reason"],
                    )
                except Exception:
                    pass

                return ob_event
            else:
                reject_reason = "FETCH_LOW_DEPTH"
                logging.warning(
                    "⚠️ Orderbook com liquidez baixa (best-effort)"
                )
        elif ob_event is not None:
            reject_reason = "FETCH_INVALID"
    except Exception as e:
        reject_reason = "FETCH_EXCEPTION"
        logging.error(
            f"❌ Erro ao buscar orderbook síncrono (timeout={sync_timeout}s): {e}"
        )

    # fallback + async background refresh
    fallback = orderbook_fallback(
        bot,
        close_ms,
        fetch_rejected_reason=reject_reason,
    )
    refresh_orderbook_async(bot, close_ms)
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
                evt = run_orderbook_analyze(bot, close_ms)
                if evt and evt.get("is_valid", False):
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

def _strip_synthetic_orderbook_metrics(evt: Dict[str, Any]) -> None:
    """Remove métricas numéricas sintéticas/neutras de eventos emergency/invalid."""
    if not isinstance(evt, dict):
        return
    ts_block = evt.get("timestamps")
    if isinstance(ts_block, dict):
        ts_block["exchange_ms"] = None
    evt["orderbook_data"] = {}
    evt["spread_metrics"] = {}
    evt["imbalance"] = None
    evt["volume_ratio"] = None
    evt["pressure"] = None
    evt["market_impact_buy"] = {}
    evt["market_impact_sell"] = {}


def orderbook_fallback(
    bot: BotProtocol,
    close_ms: Optional[int] = None,
    *,
    fetch_rejected_reason: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Equivalente a EnhancedMarketBot._orderbook_fallback.
    Usa cache de segundo plano com source='cache_bg' e avalia fresh_for_decision
    separadamente de ORDERBOOK_FALLBACK_MAX_AGE (retenção operacional).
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

    # usar cache se não estiver fora da retenção operacional; elegibilidade de
    # decisão é avaliada separadamente via stamp_orderbook_freshness.
    if last_evt and (time.time() - last_time < fallback_max_age):
        now = time.time()
        age = max(0.0, now - last_time)

        # ── Registrar fallback no rolling counter ──
        with _fallback_lock:
            _fallback_timestamps.append(now)
            # Contar fallbacks na última hora e nas últimas 24h
            cutoff_1h = now - 3600
            cutoff_24h = now - 86400
            count_1h = sum(1 for t in _fallback_timestamps if t >= cutoff_1h)
            count_24h = sum(1 for t in _fallback_timestamps if t >= cutoff_24h)

        consumed_at_ms = int(now * 1000)
        ref_close = close_ms if close_ms and close_ms > 0 else consumed_at_ms
        exchange_ms = _extract_valid_exchange_ms(last_evt)
        # Harmonização de semântica: defasagem temporal positiva do snapshot em relação ao corte,
        # sem fabricar exchange_ms quando o timestamp bruto estiver ausente.
        snapshot_offset_ms = (
            int(abs(ref_close - exchange_ms)) if exchange_ms is not None else None
        )
        cache_age_ms = snapshot_offset_ms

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
        if "timestamps" in ob_event and isinstance(ob_event.get("timestamps"), dict):
            ob_data["timestamps"] = ob_event["timestamps"]
        else:
            ob_data.setdefault("timestamps", {})

        ob_event["data_quality"] = {
            "is_valid": True,
            "data_source": "cache",
            "age_seconds": round(age, 2),
            "fallbacks_1h": count_1h,
            "fallbacks_24h": count_24h,
            "emergency_mode": False,
        }
        freshness = stamp_orderbook_freshness(
            ob_event,
            close_ms=close_ms,
            consumed_at_ms=consumed_at_ms,
            fetch_rejected_reason=fetch_rejected_reason,
        )

        logging.warning(
            f"Usando orderbook em cache background (source=cache_bg, age={age:.1f}s, "
            f"offset={snapshot_offset_ms}ms, age_at_consume_ms={freshness['age_at_consume_ms']}, "
            f"fresh_for_decision={freshness['fresh_for_decision']}, stale_reason={freshness['stale_reason']}) "
            f"após {failures} falhas | fallbacks: {count_1h}/1h, {count_24h}/24h"
        )

        try:
            slog.warning(
                "orderbook_fallback_cache",
                age_seconds=age,
                failures=failures,
                fallbacks_1h=count_1h,
                fallbacks_24h=count_24h,
                source="cache_bg",
                snapshot_offset_ms=snapshot_offset_ms,
                age_at_consume_ms=freshness["age_at_consume_ms"],
                fresh_for_decision=freshness["fresh_for_decision"],
                stale_reason=freshness["stale_reason"],
            )
        except Exception:
            pass

        return ob_event

    # modo emergência (sem fallback sintético para zeros/neutros 1000.0)
    if getattr(bot, "orderbook_emergency_mode", True):
        logging.warning(
            f"🚨 MODO EMERGÊNCIA: Orderbook indisponível "
            f"(falhas: {failures})"
        )

        symbol = getattr(bot, "symbol", None) or getattr(bot, "market_symbol", None) or "UNKNOWN"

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

        evt = build_emergency_orderbook_event(
            symbol=symbol,
            schema_version=schema_version,
            engine_version=engine_version,
            ts_ms=0,
            failures=failures,
            bid_depth_usd=0.0,
            ask_depth_usd=0.0,
            top_n=getattr(bot, "orderbook_top_n", 20),
            ob_limit=getattr(bot, "orderbook_limit", 100),
            thresholds=thresholds,
            health_stats={
                "emergency_uses": failures,
            },
        )
        _strip_synthetic_orderbook_metrics(evt)
        stamp_orderbook_freshness(
            evt,
            close_ms=close_ms,
            fetch_rejected_reason=fetch_rejected_reason,
        )
        return evt

    # indisponível total → retorna inválido sem métricas neutras sintéticas
    logging.error(
        f"❌ Orderbook totalmente indisponível "
        f"(falhas consecutivas: {failures})"
    )

    symbol = getattr(bot, "symbol", None) or getattr(bot, "market_symbol", None) or "UNKNOWN"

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

    evt = build_invalid_orderbook_event(
        symbol=symbol,
        schema_version=schema_version,
        engine_version=engine_version,
        ts_ms=0,
        error_msg="Failed after max retries",
        severity="ERROR",
        top_n=getattr(bot, "orderbook_top_n", 20),
        ob_limit=getattr(bot, "orderbook_limit", 100),
        thresholds=thresholds,
        health_stats={
            "emergency_uses": 0,
        },
    )
    _strip_synthetic_orderbook_metrics(evt)
    stamp_orderbook_freshness(
        evt,
        close_ms=close_ms,
        fetch_rejected_reason=fetch_rejected_reason,
    )
    return evt
