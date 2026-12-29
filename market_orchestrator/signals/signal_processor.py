# signals/signal_processor.py
# -*- coding: utf-8 -*-

"""
Processamento de sinais do EnhancedMarketBot.

CÓPIA FIEL do método EnhancedMarketBot._process_signals do arquivo
market_orchestrator.py original, apenas movido para este módulo e
trocando `self` por `bot`.

Nenhuma lógica foi alterada.
"""

import logging
import threading
from typing import Any, Dict, List, Optional

import pandas as pd

import config
from data_pipeline import DataPipeline
from data_processing.enrichment_integrator import enrich_analysis_trigger_event, build_analysis_trigger_event

# imports opcionais, como no arquivo original
try:
    import support_resistance as _sr
    detect_support_resistance = getattr(_sr, "detect_support_resistance", None)
    defense_zones = getattr(_sr, "defense_zones", None)
except Exception:
    detect_support_resistance = None
    defense_zones = None

try:
    from market_analysis.pattern_recognition import recognize_patterns
except Exception:
    recognize_patterns = None


def process_signals(
    bot,
    signals: List[Dict[str, Any]],
    pipeline: DataPipeline,
    flow_metrics: Dict[str, Any],
    historical_profile: Dict[str, Any],
    macro_context: Dict[str, Any],
    ob_event: Dict[str, Any],
    enriched: Dict[str, Any],
    close_ms: int,
    total_buy_volume: float,
    total_sell_volume: float,
    valid_window_data: List[Dict[str, Any]],
    cancel_event: Optional[threading.Event] = None,
    continuity_quality: Optional[Any] = None,
    orderbook_freshness: Optional[Dict[str, Any]] = None,
) -> None:
    """
    Equivalente ao método EnhancedMarketBot._process_signals original.
    """
    ob_fresh_ok = (
        True
        if orderbook_freshness is None
        else bool(orderbook_freshness.get("fresh_for_decision", False))
    )
    ob_for_signal = ob_event if (ob_fresh_ok and isinstance(ob_event, dict)) else {}

    # --------------------------------------------------------
    # Garante que exista pelo menos um ANALYSIS_TRIGGER
    # --------------------------------------------------------
    has_real_signal = any(
        s.get("tipo_evento") not in ("ANALYSIS_TRIGGER", "OrderBook")
        for s in signals
    )

    if not signals or not has_real_signal:
        # Evento de análise automática
        # FIX achado 3: incluir dados contextuais no raw_event (mesmas chaves
        # do pipeline.py:553-557) — sem eles enrich_event_with_advanced_analysis
        # cai no fallback current_volatility=0.03 (94% das janelas sem sinal real).
        raw_event_data = {
            "delta": enriched.get("delta_fechamento", 0.0),
            "volume_total": enriched.get("volume_total", 0.0),
            "volume_compra": enriched.get("volume_compra", 0.0) or total_buy_volume,
            "volume_venda": enriched.get("volume_venda", 0.0) or total_sell_volume,
            "preco_fechamento": enriched.get("ohlc", {}).get("close", 0.0),
            "multi_tf": macro_context.get("mtf_trends", {}),
            "historical_vp": historical_profile,
            "orderbook_data": ob_for_signal,
        }
        trigger_signal = build_analysis_trigger_event(bot.symbol, raw_event_data)
        
        # Adicionar campos específicos do contexto
        trigger_signal.update({
            "timestamp": bot.time_manager.now_utc_iso(timespec="seconds"),
            "epoch_ms": close_ms,
            "ml_features": pipeline.get_final_features().get("ml_features", {}),
            "orderbook_data": ob_for_signal,
            "historical_vp": historical_profile,
            "multi_tf": macro_context.get("mtf_trends", {}),
            "data_context": "real_time",
        })
        _macro_l2 = macro_context.get("l2_microstructure")
        if isinstance(_macro_l2, dict):
            from orderbook_core.l2_contract import (
                annotate_l2_payload,
                is_l2_decision_eligible,
                segregate_l2_diagnostic,
            )

            _macro_l2_ann = annotate_l2_payload(_macro_l2) or dict(_macro_l2)
            if is_l2_decision_eligible(_macro_l2_ann):
                trigger_signal["l2_microstructure"] = _macro_l2_ann
                trigger_signal["l2_decision_eligible"] = True
            else:
                trigger_signal["l2_decision_eligible"] = False
                _seg_l2 = segregate_l2_diagnostic(_macro_l2_ann)
                if isinstance(_seg_l2, dict):
                    trigger_signal["l2_experimental"] = _seg_l2

        if not signals:
            signals.append(trigger_signal)
        elif not has_real_signal:
            signals = [
                s
                for s in signals
                if s.get("tipo_evento") != "ANALYSIS_TRIGGER"
            ]
            signals.append(trigger_signal)

    # ------------------------------------------------------------------
    # Carimbo único de continuidade e freshness do book em TODOS os sinais da
    # janela, inclusive no ANALYSIS_TRIGGER recém-criado. A continuidade dos
    # trades não é rebaixada por book stale, mas decision_eligible reflete ambos.
    # ------------------------------------------------------------------
    if continuity_quality is not None:
        payload = (
            continuity_quality.to_dict()
            if hasattr(continuity_quality, "to_dict")
            else continuity_quality
        )
        if isinstance(payload, dict):
            window_uid = payload.get("window_uid")
            eligible = bool(payload.get("decision_eligible")) and ob_fresh_ok
            for signal in signals:
                if isinstance(signal, dict):
                    signal["continuity"] = payload
                    signal["window_uid"] = window_uid
                    if orderbook_freshness is not None:
                        signal["orderbook_freshness"] = dict(orderbook_freshness)
                    signal["decision_eligible"] = eligible
                    if not eligible:
                        signal["publish_disposition"] = "AUDIT_ONLY"
    elif orderbook_freshness is not None:
        for signal in signals:
            if isinstance(signal, dict):
                signal["orderbook_freshness"] = dict(orderbook_freshness)
                if not ob_fresh_ok:
                    signal["decision_eligible"] = False
                    signal["publish_disposition"] = "AUDIT_ONLY"

    # 🔧 ENRICHMENT: Adiciona análise avançada aos ANALYSIS_TRIGGER
    config_dict = {k: v for k, v in vars(config).items() if not k.startswith("__")}
    for signal in signals:
        if signal.get("tipo_evento") == "ANALYSIS_TRIGGER":
            signal = enrich_analysis_trigger_event(
                signal,
                config_dict,
                onchain_updater=getattr(bot, "onchain_updater", None),
            )

    # --------------------------------------------------------
    # Log do heatmap de liquidez (igual ao original)
    # --------------------------------------------------------
    bot._log_liquidity_heatmap(flow_metrics)

    # --------------------------------------------------------
    # Features finais (persistência única no WindowProcessor, com qualidade)
    # --------------------------------------------------------
    features = pipeline.get_final_features()

    ml_payload = features.get("ml_features", {}) or {}
    enriched_snapshot = features.get("enriched", {}) or {}
    contextual_snapshot = features.get("contextual", {}) or {}

    derivatives_context = macro_context.get("derivatives", {})

    # --------------------------------------------------------
    # PATTERN RECOGNITION & PRICE TARGETS
    # --------------------------------------------------------
    pattern_recognition_data: Dict[str, Any] = {}
    price_targets: Dict[str, Any] = {}

    if recognize_patterns is not None:
        try:
            current_ohlc = enriched_snapshot.get("ohlc") or {}
            bars: List[Dict[str, float]] = list(bot.pattern_ohlc_history)

            if current_ohlc:
                bars.append(
                    {
                        "open": float(current_ohlc.get("open", current_ohlc.get("close", 0.0))),
                        "high": float(current_ohlc.get("high", 0.0)),
                        "low": float(current_ohlc.get("low", 0.0)),
                        "close": float(current_ohlc.get("close", 0.0)),
                    }
                )

            if len(bars) >= 3:
                df_patterns = pd.DataFrame(bars)
                pattern_recognition_data = recognize_patterns(df_patterns) or {}

                last_price = float(current_ohlc.get("close", 0.0)) if current_ohlc else 0.0
                price_targets = bot._build_price_targets(
                    pattern_recognition_data,
                    last_price,
                )
        except Exception as e:
            logging.debug(f"Falha em pattern_recognition: {e}")

    # --------------------------------------------------------
    # SUPORTE / RESISTÊNCIA E DEFENSE ZONES
    # --------------------------------------------------------
    support_resistance: Dict[str, Any] = {}
    defense_zones_data: Dict[str, Any] = {}

    if detect_support_resistance is not None:
        try:
            price_series = (
                pipeline.df["p"]
                if hasattr(pipeline, "df") and pipeline.df is not None
                else None
            )
            if price_series is not None:
                support_resistance = detect_support_resistance(
                    price_series, num_levels=3
                )
                if defense_zones is not None:
                    defense_zones_data = defense_zones(
                        support_resistance
                    )
        except Exception as e:
            logging.debug(
                f"Falha ao calcular suporte/resistência: {e}"
            )

    # ─── Sincronizar dados ricos do sinal real → ANALYSIS_TRIGGER ─────
    # Fase 1 (pré-enrichment): multi_tf e historical_vp
    _real_sig = next(
        (s for s in signals
         if s.get("tipo_evento") not in ("ANALYSIS_TRIGGER", "OrderBook")),
        None,
    )
    for _s in signals:
        if _s.get("tipo_evento") != "ANALYSIS_TRIGGER":
            continue
        # multi_tf: preferir sinal real → macro_context, nunca deixar vazio se há dados
        _has_rich = lambda tf: isinstance(tf, dict) and any(
            isinstance(v, dict) and (v.get("rsi_short") or v.get("tendencia"))
            for v in tf.values()
        )
        if not _has_rich(_s.get("multi_tf", {})):
            if _real_sig and _has_rich(_real_sig.get("multi_tf", {})):
                _s["multi_tf"] = _real_sig["multi_tf"]
            else:
                _mtf = macro_context.get("mtf_trends", {})
                if _mtf:
                    _s["multi_tf"] = _mtf
        # historical_vp: garantir VP completo (com HVN/LVN nodes)
        if not _s.get("historical_vp") and _real_sig and _real_sig.get("historical_vp"):
            _s["historical_vp"] = _real_sig["historical_vp"]
        elif not _s.get("historical_vp") and historical_profile:
            _s["historical_vp"] = historical_profile
    # ──────────────────────────────────────────────────────────────────

    # --------------------------------------------------------
    # LOG DE SINAIS DA JANELA
    # --------------------------------------------------------
    logging.info(
        f"📊 JANELA #{bot.window_count} - "
        f"Processando {len(signals)} sinal(is):"
    )
    for i, sig in enumerate(signals, 1):
        logging.info(
            f"  {i}. {sig.get('tipo_evento')} / "
            f"{sig.get('resultado_da_batalha', 'N/A')} | "
            f"delta={sig.get('delta', 0):.2f} | "
            f"volume={sig.get('volume_total', 0):.2f}"
        )

    # --------------------------------------------------------
    # ENRIQUECIMENTO DE CADA SINAL
    # --------------------------------------------------------
    for signal in signals:
        if signal.get("is_signal", False):
            # Anexa patterns/targets no próprio sinal
            if pattern_recognition_data:
                signal["pattern_recognition"] = pattern_recognition_data
            if price_targets:
                signal["price_targets"] = price_targets

            if cancel_event is not None and cancel_event.is_set():
                logging.warning(
                    f"⚠️ Janela {close_ms} cancelada/expirada. Descartando publicação do sinal {signal.get('tipo_evento')}."
                )
                return

            bot._enrich_signal(
                signal,
                derivatives_context,
                flow_metrics,
                total_buy_volume,
                total_sell_volume,
                macro_context,
                close_ms,
                ml_payload,
                enriched_snapshot,
                contextual_snapshot,
                ob_for_signal,
                valid_window_data,
                support_resistance,
                defense_zones_data,
                cancel_event=cancel_event,
            )

    # ─── Fase 2 (pós-enrichment): propagar dados que o institutional enricher
    # adiciona ao sinal real, mas pode falhar no ANALYSIS_TRIGGER por falta
    # de multi_tf rico no momento do cálculo.
    if _real_sig is not None:
        for _s in signals:
            if _s.get("tipo_evento") != "ANALYSIS_TRIGGER":
                continue
            # technical_indicators_extended (CCI, Stoch, Williams, GARCH)
            if not _s.get("technical_indicators_extended") and \
               _real_sig.get("technical_indicators_extended"):
                _s["technical_indicators_extended"] = _real_sig["technical_indicators_extended"]
            # alerts — substituir apenas se ANALYSIS_TRIGGER está sem alertas reais
            _at_sev = _s.get("alerts", {}).get("max_severity", "NONE")
            _re_sev = _real_sig.get("alerts", {}).get("max_severity", "NONE")
            if _at_sev in ("NONE", None) and _re_sev not in ("NONE", None):
                _s["alerts"] = _real_sig["alerts"]
            # institutional_analytics: sr_analysis e defense_zones
            _re_inst = _real_sig.get("institutional_analytics", {})
            if _re_inst:
                _at_inst = _s.setdefault("institutional_analytics", {})
                for _k in ("sr_analysis", "defense_zones", "sr_strength"):
                    if _k not in _at_inst and _k in _re_inst:
                        _at_inst[_k] = _re_inst[_k]
    # ──────────────────────────────────────────────────────────────────

    # --------------------------------------------------------
    # PÓS-PROCESSAMENTO (históricos, alerts, logs)
    # --------------------------------------------------------
    if cancel_event is not None and cancel_event.is_set():
        logging.warning(
            f"⚠️ Janela {close_ms} cancelada/expirada antes de pós-processamento. Abortando históricos e alertas."
        )
        return

    bot._check_zone_touches(enriched, signals)
    # Captura volumes anteriores antes de _update_histories inserir a janela atual.
    prior_volume_history = list(bot.volume_history)
    try:
        from orderbook_core.l2_contract import is_l2_decision_eligible
        from orderbook_core.l2_runtime import extract_validated_l2_ofi

        _hist_l2 = macro_context.get("l2_microstructure")
        _hist_l2_eligible = is_l2_decision_eligible(_hist_l2)
        _hist_ofi = (
            extract_validated_l2_ofi(_hist_l2, depth=10, window="5s")
            if _hist_l2_eligible
            else None
        )
        bot._update_histories(
            enriched,
            ml_payload,
            buy_volume=total_buy_volume,
            sell_volume=total_sell_volume,
            ofi_normalized=_hist_ofi,
            l2_decision_eligible=bool(_hist_l2_eligible and _hist_ofi is not None),
        )
    except TypeError:
        bot._update_histories(enriched, ml_payload)
    bot._log_ml_features(ml_payload)
    # Alertas acionáveis só para janelas elegíveis; warmup/parcial/unknown
    # continuam auditáveis via signal_audit, mas nunca geram alerta/paper.
    _alerts_eligible = ob_fresh_ok
    if continuity_quality is not None:
        try:
            _alerts_eligible = ob_fresh_ok and bool(
                continuity_quality.decision_eligible
                if hasattr(continuity_quality, "decision_eligible")
                else continuity_quality.get("decision_eligible")
            )
        except Exception:
            _alerts_eligible = False
    if _alerts_eligible:
        bot._process_institutional_alerts(
            enriched, pipeline, prior_volumes=prior_volume_history
        )
    bot._log_health_check()
    bot._log_window_summary(enriched, historical_profile, macro_context)
    # FORENSIC-AUDIT: captura triggers + constrói payload futuro SEM transmitir à IA
    # (seções 13-14; llm_transmitted=false; ativo só se FORENSIC_CAPTURE=1)
    if cancel_event is not None and cancel_event.is_set():
        return

    try:
        from audit_live.hooks import on_trigger as _ftrig

        for _sig in signals:
            try:
                _ftrig(_sig)
            except Exception as _fe2:
                import logging as _lg

                _lg.warning("FORENSIC on_trigger item falhou: %s", _fe2, exc_info=True)
        try:
            from audit_live.forensic_payload import build_and_capture_future_payload as _fpay

            for _sig in signals:
                try:
                    _fpay(_sig)
                except Exception as _fe3:
                    import logging as _lg2

                    _lg2.warning("FORENSIC build payload falhou: %s", _fe3, exc_info=True)
        except Exception as _fe:
            import logging as _lg3

            _lg3.warning("FORENSIC payload stage falhou: %s", _fe, exc_info=True)
    except Exception as _fe0:
        import logging as _lg0

        _lg0.warning("FORENSIC trigger/payload hook falhou: %s", _fe0, exc_info=True)