"""
Institutional Analytics Engine — Coordenador dos 23 módulos de análise.

Centraliza todas as chamadas aos módulos implementados nos Dias 1-5.
Chamado UMA VEZ por janela de processamento.
Retorna resultado unificado para enriquecimento de sinais e payload IA.

Uso:
    engine = InstitutionalAnalyticsEngine(symbol="BTCUSDT")
    result = engine.compute_all(
        current_price=64892,
        flow_metrics={...},
        vp_data={...},
        orderbook_data={...},
        candles_df=df,
        macro_context={...},
        derivatives_data={...},
    )
"""

import logging
import time
import traceback
from typing import Any, Dict, List, Optional

import pandas as pd

logger = logging.getLogger(__name__)


class InstitutionalAnalyticsEngine:
    """
    Motor de análise institucional.
    
    Mantém estado dos trackers que precisam de histórico:
      - SpreadTracker (spread percentile)
      - AbsorptionZoneMapper (zonas de absorção)
      - WhaleAccumulationCalculator (score de acumulação)
      - ReferencePrices (closes anteriores)
    
    Os outros módulos são stateless e chamados diretamente.
    """

    def __init__(self, symbol: str = "BTCUSDT"):
        self.symbol = symbol
        self._initialized = False
        self._init_errors: List[str] = []

        # #19 — Data Quality Validator (stateless, init once)
        try:
            from data_processing.data_quality_validator import DataQualityValidator
            self._data_quality_validator = DataQualityValidator()
        except Exception as e:
            self._data_quality_validator = None
            self._init_errors.append(f"DataQualityValidator: {e}")

        # ═══════════════════════════════════════
        # Módulos STATEFUL (mantêm histórico)
        # ═══════════════════════════════════════

        # #20 — Spread Percentile Tracker
        try:
            from orderbook_analyzer.spread_tracker import SpreadTracker
            self.spread_tracker = SpreadTracker(window_minutes=1440)
        except Exception as e:
            self.spread_tracker = None
            self._init_errors.append(f"SpreadTracker: {e}")

        # #17 — Absorption Zone Mapper
        try:
            from flow_analyzer.absorption import AbsorptionZoneMapper
            self.absorption_mapper = AbsorptionZoneMapper(
                zone_tolerance_pct=0.15,
                max_history_hours=24,
            )
        except Exception as e:
            self.absorption_mapper = None
            self._init_errors.append(f"AbsorptionZoneMapper: {e}")

        # #16 — Whale Accumulation Calculator
        try:
            from flow_analyzer.whale_score import WhaleAccumulationCalculator
            self.whale_calculator = WhaleAccumulationCalculator(history_window=30)
        except Exception as e:
            self.whale_calculator = None
            self._init_errors.append(f"WhaleAccumulationCalculator: {e}")

        # #2 — Reference Prices
        try:
            from support_resistance.reference_prices import ReferencePrices
            self.reference_prices = ReferencePrices()
        except Exception as e:
            self.reference_prices = None
            self._init_errors.append(f"ReferencePrices: {e}")

        # Fase P1.2 — Canonical Session VWAP Tracker (UTC 00:00)
        try:
            from institutional.session_vwap import SessionVWAPTracker
            self.session_vwap_tracker = SessionVWAPTracker(symbol=symbol)
        except Exception as e:
            self.session_vwap_tracker = None
            self._init_errors.append(f"SessionVWAPTracker: {e}")

        # Fase P1.3C — Canonical Market Structure Detector (BOS & Liquidity Sweep)
        try:
            from institutional.market_structure import MarketStructureDetector
            self.structure_detector = MarketStructureDetector(left_bars=2, right_bars=2, timeframe="1m", symbol=symbol)
        except Exception as e:
            self.structure_detector = None
            self._init_errors.append(f"MarketStructureDetector: {e}")

        # ═══════════════════════════════════════
        # Módulos STATELESS (importar para uso)
        # ═══════════════════════════════════════
        self._modules = {}

        # #4 — S/R Strength
        try:
            from support_resistance.sr_strength import SRStrengthScorer
            self._modules["sr_strength"] = SRStrengthScorer()
        except Exception as e:
            self._init_errors.append(f"SRStrengthScorer: {e}")

        # #5 — Defense Zones
        try:
            from support_resistance.defense_zones import DefenseZoneDetector
            self._modules["defense_zones"] = DefenseZoneDetector()
        except Exception as e:
            self._init_errors.append(f"DefenseZoneDetector: {e}")

        # Log de inicialização
        if self._init_errors:
            for err in self._init_errors:
                logger.warning(f"InstitutionalAnalytics init warning: {err}")
        
        self._initialized = True
        logger.info(
            f"InstitutionalAnalyticsEngine initialized for {symbol} "
            f"({len(self._init_errors)} warnings)"
        )

    def compute_all(
        self,
        current_price: float,
        flow_metrics: Optional[Dict[str, Any]] = None,
        vp_data: Optional[Dict[str, Any]] = None,
        orderbook_data: Optional[Dict[str, Any]] = None,
        candles_df: Optional[pd.DataFrame] = None,
        trades_df: Optional[pd.DataFrame] = None,
        macro_context: Optional[Dict[str, Any]] = None,
        derivatives_data: Optional[Dict[str, Any]] = None,
        onchain_data: Optional[Dict[str, Any]] = None,
        absorption_data: Optional[Dict[str, Any]] = None,
        pivot_data: Optional[Dict[str, Any]] = None,
        ema_values: Optional[Dict[str, Any]] = None,
        weekly_vp: Optional[Dict[str, Any]] = None,
        monthly_vp: Optional[Dict[str, Any]] = None,
        window_close_ms: Optional[int] = None,
        time_manager: Optional[Any] = None,
        positioning_data: Optional[Dict[str, Any]] = None,
        current_closed_candle: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Calcula TODOS os indicadores institucionais de uma vez.
        
        Retorna dict organizado por seção. Cada seção pode falhar
        independentemente sem afetar as outras.
        """
        _t_start = time.monotonic()
        result = {
            "status": "ok",
            "computed_at_ms": int(time.time() * 1000),
            "errors": [],
        }
        # FORENSIC-AUDIT: registra inputs dos indicadores para provar lag (seção 11)
        try:
            import os as _os

            if _os.getenv("FORENSIC_CAPTURE", "0") == "1":
                from audit_live.hooks import on_indicator_inputs as _find

                try:
                    _closes = None
                    _last_hist = None
                    _last_hist_ts = None
                    try:
                        if candles_df is not None and hasattr(candles_df, "empty") and not candles_df.empty:
                            _close_col = None
                            for _c in list(candles_df.columns):
                                _cl = str(_c).lower()
                                if _cl in ("close", "c"):
                                    _close_col = _c
                                    break
                            if _close_col is not None:
                                _closes = candles_df[_close_col].tolist()
                                _last_hist = float(_closes[-1]) if _closes else None
                    except Exception:
                        _last_hist = None
                    _find({
                        "window_close_ms": window_close_ms,
                        "current_market_price": current_price,
                        "input_last_price": _last_hist,
                        "history_last_close": _last_hist,
                        "candles_len": len(candles_df) if candles_df is not None and hasattr(candles_df, "__len__") else None,
                    })
                except Exception as _fe:
                    logger.warning("FORENSIC indicator inputs falhou: %s", _fe, exc_info=True)
        except Exception as _fe0:
            logger.warning("FORENSIC indicator hook outer falhou: %s", _fe0, exc_info=True)

        # ═══════════════════════════════════════
        # SEÇÃO 1: INDICADORES TÉCNICOS EXTRAS
        # (#8 StochRSI, #9 Williams%R, #3 TWAP)
        # ═══════════════════════════════════════
        _t0 = time.monotonic()
        result["technical_extras"] = self._compute_technical_extras(
            candles_df, current_price, flow_metrics
        )
        logger.debug("[TIMING] technical_extras: %.0fms", (time.monotonic() - _t0) * 1000)

        # ═══════════════════════════════════════
        # SEÇÃO 2: VOLUME PROFILE AVANÇADO
        # (#7 Poor H/L, #11 Shape, #12 VA%,
        #  #6 No-Man's Land, #13 HVN/LVN Strength)
        # ═══════════════════════════════════════
        _t0 = time.monotonic()
        result["profile_analysis"] = self._compute_profile_analysis(
            trades_df, vp_data, current_price, weekly_vp, monthly_vp
        )
        logger.debug("[TIMING] profile_analysis: %.0fms", (time.monotonic() - _t0) * 1000)

        # ═══════════════════════════════════════
        # SEÇÃO 3: FLOW AVANÇADO
        # (#14 Passive/Aggressive, #15 Buy/Sell Ratio,
        #  #16 Whale Score, #17 Absorption Zones)
        # ═══════════════════════════════════════
        _t0 = time.monotonic()
        result["flow_analysis"] = self._compute_flow_analysis(
            flow_metrics, orderbook_data, absorption_data,
            derivatives_data, onchain_data
        )
        logger.debug("[TIMING] flow_analysis: %.0fms", (time.monotonic() - _t0) * 1000)

        # ═══════════════════════════════════════
        # SEÇÃO 4: S/R AVANÇADO
        # (#4 S/R Strength, #5 Defense Zones,
        #  #2 Reference Prices)
        # ═══════════════════════════════════════
        _t0 = time.monotonic()
        result["sr_analysis"] = self._compute_sr_analysis(
            current_price, vp_data, pivot_data, ema_values,
            candles_df, weekly_vp, monthly_vp, orderbook_data,
            absorption_data
        )
        logger.debug("[TIMING] sr_analysis: %.0fms", (time.monotonic() - _t0) * 1000)

        # ═══════════════════════════════════════
        # SEÇÃO 5: QUALIDADE E INFRAESTRUTURA
        # (#18 Completeness, #19 Anomaly,
        #  #20 Spread %, #21 Latency, #22 Calendar)
        # ═══════════════════════════════════════
        _t0 = time.monotonic()
        result["quality"] = self._compute_quality(
            current_price, orderbook_data, flow_metrics,
            window_close_ms, time_manager
        )
        logger.debug("[TIMING] quality: %.0fms", (time.monotonic() - _t0) * 1000)

        # ═══════════════════════════════════════
        # SEÇÃO 6: CANDLESTICK PATTERNS
        # (#23 — já integrado via recognize_patterns)
        # ═══════════════════════════════════════
        # FIX 7A: Only include candlestick_patterns if patterns were detected
        _t0 = time.monotonic()
        _cp = self._compute_candlestick(candles_df)
        if _cp.get("patterns_detected", 0) > 0:
            result["candlestick_patterns"] = _cp
        logger.debug("[TIMING] candlestick: %.0fms", (time.monotonic() - _t0) * 1000)

        # ═══════════════════════════════════════
        # SEÇÃO 7: POSITIONING & CRYPTO COT (FASE P1.1 - CONTEXT-ONLY)
        # ═══════════════════════════════════════
        _t0 = time.monotonic()
        result["positioning"] = self._compute_positioning_analysis(
            positioning_data, derivatives_data
        )
        logger.debug("[TIMING] positioning: %.0fms", (time.monotonic() - _t0) * 1000)

        # ═══════════════════════════════════════
        # SEÇÃO 8: SESSION VWAP ANCORADO EM UTC (FASE P1.2 - CONTEXT-ONLY)
        # ═══════════════════════════════════════
        _t0 = time.monotonic()
        result["session_vwap"] = self._compute_session_vwap(
            candles_df, current_price
        )
        logger.debug("[TIMING] session_vwap: %.0fms", (time.monotonic() - _t0) * 1000)

        # ═══════════════════════════════════════
        # SEÇÃO 9: MARKET STRUCTURE — BOS & LIQUIDITY SWEEP (FASE P1.3 - CONTEXT-ONLY)
        # ═══════════════════════════════════════
        _t0 = time.monotonic()
        result["market_structure"] = self._compute_market_structure(
            candles_df, current_closed_candle=current_closed_candle
        )
        logger.debug("[TIMING] market_structure: %.0fms", (time.monotonic() - _t0) * 1000)

        # ═══════════════════════════════════════
        # SEÇÃO 10: MICROPRICE DYNAMICS (L2 CONTINUO — SOMENTE QUANDO ELEGIVEL)
        # ═══════════════════════════════════════
        _mp_dyn = self._compute_microprice_metrics(flow_metrics)
        if _mp_dyn is not None:
            result["microprice_dynamics"] = _mp_dyn

        logger.info("[TIMING] institutional_analytics.compute_all total: %.0fms",
                    (time.monotonic() - _t_start) * 1000)
        result["computed_at_ms"] = int(time.time() * 1000)  # atualiza ao final (mais preciso)
        return result

    # ═══════════════════════════════════════════════════════════
    # SEÇÃO 1: INDICADORES TÉCNICOS EXTRAS
    # ═══════════════════════════════════════════════════════════
    def _compute_technical_extras(
        self, candles_df, current_price, flow_metrics
    ) -> dict:
        extras = {}

        try:
            if candles_df is not None and len(candles_df) >= 14:
                from common.technical_indicators import stochastic_rsi, williams_r, twap_vwap_analysis

                # Detectar colunas
                close_col = None
                high_col = None
                low_col = None
                vol_col = None
                for c in candles_df.columns:
                    cl = c.lower()
                    if cl in ("close", "c"):
                        close_col = c
                    elif cl in ("high", "h"):
                        high_col = c
                    elif cl in ("low", "l"):
                        low_col = c
                    elif cl in ("volume", "v", "q"):
                        vol_col = c

                if close_col:
                    closes = candles_df[close_col].astype(float)

                    # #8 — Stochastic RSI
                    try:
                        k, d = stochastic_rsi(closes)
                        k_val = float(k.iloc[-1]) if not pd.isna(k.iloc[-1]) else 50.0
                        d_val = float(d.iloc[-1]) if not pd.isna(d.iloc[-1]) else 50.0
                        extras["stoch_rsi"] = {
                            "k": round(k_val, 2),
                            "d": round(d_val, 2),
                            "overbought": k_val > 80,
                            "oversold": k_val < 20,
                            "crossover": (
                                "bullish" if len(k) >= 2 and k.iloc[-1] > d.iloc[-1] and k.iloc[-2] <= d.iloc[-2]
                                else "bearish" if len(k) >= 2 and k.iloc[-1] < d.iloc[-1] and k.iloc[-2] >= d.iloc[-2]
                                else "none"
                            ),
                        }
                    except Exception as e:
                        extras["stoch_rsi"] = {"error": str(e)}

                    # #9 — Williams %R
                    if high_col and low_col:
                        try:
                            highs = candles_df[high_col].astype(float)
                            lows = candles_df[low_col].astype(float)
                            wr = williams_r(highs, lows, closes)
                            wr_val = float(wr.iloc[-1]) if not pd.isna(wr.iloc[-1]) else -50.0
                            extras["williams_r"] = {
                                "value": round(wr_val, 2),
                                "overbought": wr_val > -20,
                                "oversold": wr_val < -80,
                                "zone": (
                                    "overbought" if wr_val > -20
                                    else "oversold" if wr_val < -80
                                    else "neutral"
                                ),
                            }
                        except Exception as e:
                            extras["williams_r"] = {"error": str(e)}

                    # #3 — TWAP vs VWAP
                    if vol_col:
                        try:
                            volumes = candles_df[vol_col].astype(float)
                            vwap_ref = None
                            if flow_metrics and isinstance(flow_metrics, dict):
                                of = flow_metrics.get("order_flow", {})
                                if isinstance(of, dict):
                                    vwap_ref = of.get("vwap")

                            twap_result = twap_vwap_analysis(closes, volumes, vwap_ref)
                            extras["twap_analysis"] = twap_result
                        except Exception as e:
                            extras["twap_analysis"] = {"error": str(e)}

                    # ── MÉTODOS AVANÇADOS (#23, #24, #25, #26, #27, #28, #18) ──
                    from common.technical_indicators import (
                        hurst_exponent, shannon_entropy, simple_kalman_filter,
                        regression_channel, dominant_cycles, fractal_dimension,
                        monte_carlo_forecast,
                    )
                    prices_list = closes.tolist()
                    try:
                        ret_list = list(closes.pct_change().dropna())
                        log_ret = list((closes / closes.shift()).apply(
                            lambda r: __import__("math").log(r) if r > 0 else 0.0
                        ).dropna())
                    except Exception:
                        ret_list, log_ret = [], []

                    # #23 — Hurst Exponent
                    try:
                        extras["hurst_exponent"] = hurst_exponent(prices_list)
                    except Exception:
                        extras["hurst_exponent"] = None

                    # #25 — Shannon Entropy
                    try:
                        extras["shannon_entropy"] = shannon_entropy(log_ret or ret_list)
                    except Exception:
                        extras["shannon_entropy"] = None

                    # #27 — Kalman Filter
                    try:
                        extras["kalman_filter"] = simple_kalman_filter(prices_list)
                    except Exception:
                        extras["kalman_filter"] = None

                    # #28 — Regression Channel
                    try:
                        extras["regression_channel"] = regression_channel(prices_list)
                    except Exception:
                        extras["regression_channel"] = None

                    # #26 — Dominant Cycles (Fourier)
                    try:
                        extras["dominant_cycles"] = dominant_cycles(prices_list)
                    except Exception:
                        extras["dominant_cycles"] = None

                    # #24 — Fractal Dimension
                    try:
                        extras["fractal_dimension"] = fractal_dimension(prices_list)
                    except Exception:
                        extras["fractal_dimension"] = None

                    # #18 — Monte Carlo Forecast
                    try:
                        extras["monte_carlo"] = monte_carlo_forecast(
                            log_ret or ret_list, current_price
                        )
                    except Exception:
                        extras["monte_carlo"] = None

                    # #48/#50 — Smart Money Concepts (FVG + BOS)
                    if high_col and low_col:
                        try:
                            from market_analysis.pattern_recognition import (
                                detect_fair_value_gaps, detect_market_structure,
                            )
                            candles_list = [
                                {
                                    "high": float(candles_df[high_col].iloc[i]),
                                    "low": float(candles_df[low_col].iloc[i]),
                                    "close": float(closes.iloc[i]),
                                }
                                for i in range(len(candles_df))
                            ]
                            extras["fair_value_gaps"] = detect_fair_value_gaps(candles_list)
                            extras["market_structure"] = detect_market_structure(candles_list)
                        except Exception:
                            pass

        except Exception as e:
            extras["_error"] = str(e)

        return extras

    # ═══════════════════════════════════════════════════════════
    # SEÇÃO 2: VOLUME PROFILE AVANÇADO
    # ═══════════════════════════════════════════════════════════
    def _compute_profile_analysis(
        self, trades_df, vp_data, current_price, weekly_vp, monthly_vp
    ) -> dict:
        profile = {}

        # #7 — Poor High/Low e #11 — Profile Shape
        if trades_df is not None and len(trades_df) > 20:
            try:
                from market_analysis.dynamic_volume_profile import DynamicVolumeProfile
                dvp = DynamicVolumeProfile(self.symbol)

                # #7
                try:
                    profile["poor_extremes"] = dvp.detect_poor_extremes(trades_df, vp_data)
                except Exception as e:
                    profile["poor_extremes"] = {"status": "error", "error": str(e)}

                # #11
                try:
                    profile["profile_shape"] = dvp.classify_profile_shape(trades_df, vp_data)
                except Exception as e:
                    profile["profile_shape"] = {"status": "error", "error": str(e)}

            except Exception as e:
                profile["_dvp_error"] = str(e)

        # #6, #12, #13 — Precisam do VolumeProfileAnalyzer
        if vp_data and isinstance(vp_data, dict):
            try:
                from support_resistance.volume_profile import VolumeProfileAnalyzer

                # Construir profile dict no formato esperado
                vp_profile = {
                    "poc": {"price": vp_data.get("poc", 0), "volume": 0, "percent_of_total": 0},
                    "value_area": {
                        "low": vp_data.get("val", 0),
                        "high": vp_data.get("vah", 0),
                    },
                    "volume_nodes": {
                        "hvn": vp_data.get("hvns", []),
                        "lvn": vp_data.get("lvns", []),
                        "hvn_levels": vp_data.get("hvn_levels", []),
                    },
                    "price_bins": vp_data.get("price_bins") or [],
                    "volume_per_bin": vp_data.get("volume_per_bin") or [],
                    "current_position": {"price": current_price},
                }

                # #6 — No-Man's Land
                try:
                    dummy_prices = pd.Series([current_price])
                    dummy_vols = pd.Series([1.0])
                    vpa = VolumeProfileAnalyzer(dummy_prices, dummy_vols)
                    _nml = vpa.detect_no_mans_land(
                        vp_profile, current_price
                    )
                    # FIX 7A: Only include if it has useful data
                    if _nml.get("status") not in ("insufficient_hvns", "insufficient_data", "error"):
                        profile["no_mans_land"] = _nml
                except Exception as e:
                    logger.debug("no_mans_land error (non-critical): %s", e)

                # #12 — Value Area Volume %
                try:
                    if not hasattr(self, '_vpa_instance'):
                        dummy_prices = pd.Series([current_price])
                        dummy_vols = pd.Series([1.0])
                        vpa = VolumeProfileAnalyzer(dummy_prices, dummy_vols)
                    _va = vpa.calculate_value_area_volume_pct(vp_profile)
                    profile["va_volume_pct"] = _va  # sempre inclui, mesmo com 0
                except Exception as e:
                    logger.debug("va_volume_pct error (non-critical): %s", e)

                # #13 — HVN/LVN Strength
                try:
                    weekly_nodes = None
                    monthly_nodes = None
                    if weekly_vp and isinstance(weekly_vp, dict):
                        weekly_nodes = {
                            "hvn": weekly_vp.get("hvns", []),
                            "lvn": weekly_vp.get("lvns", []),
                        }
                    if monthly_vp and isinstance(monthly_vp, dict):
                        monthly_nodes = {
                            "hvn": monthly_vp.get("hvns", []),
                            "lvn": monthly_vp.get("lvns", []),
                        }
                    _vns = vpa.score_volume_nodes(
                        vp_profile, current_price, weekly_nodes, monthly_nodes
                    )
                    # FIX 7A: Only include if there are actual nodes
                    if _vns.get("total_hvns", 0) > 0 or _vns.get("total_lvns", 0) > 0:
                        profile["volume_node_strength"] = _vns
                except Exception as e:
                    logger.debug("volume_node_strength error (non-critical): %s", e)

            except Exception as e:
                profile["_vpa_error"] = str(e)

        return profile

    # ═══════════════════════════════════════════════════════════
    # SEÇÃO 3: FLOW AVANÇADO
    # ═══════════════════════════════════════════════════════════
    def _compute_flow_analysis(
        self, flow_metrics, orderbook_data, absorption_data,
        derivatives_data, onchain_data
    ) -> dict:
        flow = {}

        if not flow_metrics or not isinstance(flow_metrics, dict):
            return flow

        order_flow = flow_metrics.get("order_flow", {})
        sector_flow = flow_metrics.get("sector_flow", {})

        # #14 — Passive/Aggressive Flow
        try:
            from flow_analyzer.aggregates import analyze_passive_aggressive_flow
            # P1-B: propaga ausência/status honestamente (sem .get 50).
            flow_input = {
                "aggressive_buy_pct": order_flow.get("aggressive_buy_pct"),
                "aggressive_sell_pct": order_flow.get("aggressive_sell_pct"),
                "aggressive_status": order_flow.get("aggressive_status"),
                "aggressive_sample_count": order_flow.get("aggressive_sample_count"),
                "buy_volume_btc": order_flow.get("buy_volume_btc", 0),
                "sell_volume_btc": order_flow.get("sell_volume_btc", 0),
                "flow_imbalance": order_flow.get("flow_imbalance", 0),
            }
            flow["passive_aggressive"] = analyze_passive_aggressive_flow(
                flow_input, orderbook_data
            )
        except Exception as e:
            flow["passive_aggressive"] = {"status": "error", "error": str(e)}

        # #15 — Buy/Sell Ratio
        # FIX 3.2: REMOVIDO — buy_sell_ratio já existe em
        # fluxo_continuo.order_flow.buy_sell_ratio (fonte canônica, calculado em flow_analyzer/core.py)
        # Duplicar aqui inflava o payload e podia divergir.

        # #16 — Whale Accumulation Score
        if self.whale_calculator:
            try:
                cvd = flow_metrics.get("cvd", 0)
                flow["whale_accumulation"] = self.whale_calculator.calculate(
                    sector_flow=sector_flow,
                    orderbook_data=orderbook_data,
                    absorption_data=absorption_data,
                    derivatives_data=derivatives_data,
                    onchain_data=onchain_data,
                    cvd=cvd,
                )
            except Exception as e:
                flow["whale_accumulation"] = {"status": "error", "error": str(e)}

        # #17 — Absorption Zones
        if self.absorption_mapper:
            try:
                # Registrar evento de absorção atual (se houver e for calibrado para decisão)
                if absorption_data and isinstance(absorption_data, dict):
                    abs_inner = absorption_data.get("current_absorption", absorption_data)
                    _abs_l2_ok = True
                    if isinstance(abs_inner, dict) and abs_inner.get("l2_evidence_used") is True:
                        try:
                            from orderbook_core.l2_contract import (
                                continuous_l2_capability_enabled,
                            )

                            _abs_l2_ok = continuous_l2_capability_enabled()
                        except Exception:
                            _abs_l2_ok = False
                    # Fail-closed: ausência explícita de usable_for_decision NÃO valida zona.
                    if (
                        isinstance(abs_inner, dict)
                        and abs_inner.get("usable_for_decision") is True
                        and _abs_l2_ok
                    ):
                        classification = abs_inner.get("label", abs_inner.get("classification", ""))
                        index = abs_inner.get("index", 0)
                        if index > 0.1 and "Neutra" not in str(classification):
                            # Precisamos do preço — extrair do flow_metrics
                            price = 0
                            if order_flow:
                                price = order_flow.get("last_price", 0)
                            if price <= 0 and flow_metrics:
                                price = flow_metrics.get("last_price", 0)
                            
                            if price > 0:
                                self.absorption_mapper.record_event(
                                    price=price,
                                    classification=str(classification),
                                    index=float(index),
                                    buyer_strength=float(abs_inner.get("buyer_strength", 0)),
                                    seller_exhaustion=float(abs_inner.get("seller_exhaustion", 0)),
                                    volume_usd=float(abs_inner.get("total_volume_usd", 0)),
                                )

                flow["absorption_zones"] = self.absorption_mapper.get_zones(
                    current_price=order_flow.get("last_price", 0) if order_flow else 0
                )
            except Exception as e:
                flow["absorption_zones"] = {"status": "error", "error": str(e)}

        return flow

    # ═══════════════════════════════════════════════════════════
    # SEÇÃO 4: S/R AVANÇADO
    # ═══════════════════════════════════════════════════════════
    def _compute_sr_analysis(
        self, current_price, vp_data, pivot_data, ema_values,
        candles_df, weekly_vp, monthly_vp, orderbook_data,
        absorption_data
    ) -> dict:
        sr = {}

        # #2 — Reference Prices
        if self.reference_prices:
            try:
                _ref = self.reference_prices.get_context(
                    self.symbol, current_price
                )
                # FIX 7A: Only include if it has actual data
                if _ref.get("status") not in ("no_data", "error"):
                    sr["reference_prices"] = _ref
            except Exception as e:
                logger.debug("reference_prices error (non-critical): %s", e)

        # #4 — S/R Strength (computado para alimentar defense_zones, mas NÃO incluído no output)
        # FIX 3.5: sr_strength removido do payload — defense_zones é a fonte canônica
        _sr_levels_for_defense = []
        sr_scorer = self._modules.get("sr_strength")
        if sr_scorer and current_price > 0:
            try:
                _sr_result = sr_scorer.score_levels(
                    current_price=current_price,
                    vp_data=vp_data,
                    pivot_data=pivot_data,
                    ema_values=ema_values,
                    recent_candles=candles_df,
                    weekly_vp=weekly_vp,
                    monthly_vp=monthly_vp,
                )
                _sr_levels_for_defense = _sr_result.get("levels", [])
            except Exception as e:
                logger.debug("sr_strength scoring error (non-critical): %s", e)

        # #5 — Defense Zones (fonte canônica de S/R)
        defense_detector = self._modules.get("defense_zones")
        if defense_detector and current_price > 0:
            try:
                abs_events = []
                if self.absorption_mapper:
                    zones = self.absorption_mapper.get_zones(current_price)
                    if zones.get("zones"):
                        for z in zones["zones"]:
                            abs_events.append({
                                "price": z["center"],
                                "type": f"Absorção de {'Compra' if z['dominant_side'] == 'buy_defense' else 'Venda'}",
                                "strength": z["avg_strength"],
                            })

                sr["defense_zones"] = defense_detector.detect(
                    current_price=current_price,
                    orderbook_data=orderbook_data,
                    vp_data=vp_data,
                    sr_levels=_sr_levels_for_defense,
                    absorption_events=abs_events,
                    pivot_data=pivot_data,
                    ema_values=ema_values,
                )
            except Exception as e:
                sr["defense_zones"] = {"status": "error", "error": str(e)}

        return sr

    # ═══════════════════════════════════════════════════════════
    # SEÇÃO 5: QUALIDADE E INFRAESTRUTURA
    # ═══════════════════════════════════════════════════════════
    def _compute_quality(
        self, current_price, orderbook_data, flow_metrics,
        window_close_ms, time_manager
    ) -> dict:
        quality = {}

        # #22 — Holiday Calendar
        if time_manager and hasattr(time_manager, 'get_market_calendar_context'):
            try:
                quality["calendar"] = time_manager.get_market_calendar_context()
            except Exception as e:
                quality["calendar"] = {"error": str(e)}

        # #21 — Latency Tracking
        if time_manager and window_close_ms and hasattr(time_manager, 'track_data_latency'):
            try:
                lat_dict = time_manager.track_data_latency(window_close_ms)
                if isinstance(lat_dict, dict) and "latency_ms" in lat_dict and "pipeline_lag_ms" not in lat_dict:
                    lat_dict["pipeline_lag_ms"] = lat_dict["latency_ms"]
                quality["latency"] = lat_dict
            except Exception as e:
                quality["latency"] = {"error": str(e)}

        # #20 — Spread Percentile
        if self.spread_tracker and orderbook_data:
            try:
                spread = orderbook_data.get("spread", 0)
                if spread and spread > 0:
                    self.spread_tracker.update(spread)
                    quality["spread_percentile"] = self.spread_tracker.get_metrics(spread)
            except Exception as e:
                quality["spread_percentile"] = {"error": str(e)}

        # #19 — Anomaly Detection
        try:
            dqv = self._data_quality_validator
            if dqv is None:
                raise RuntimeError("DataQualityValidator not initialized")

            anomaly_data = {}
            if flow_metrics and isinstance(flow_metrics, dict):
                of = flow_metrics.get("order_flow", {})
                anomaly_data.update({
                    "volume_total": of.get("total_volume_btc", 0),
                    "flow_imbalance": of.get("flow_imbalance", 0),
                    "trades_per_second": flow_metrics.get("trades_per_second", 0),
                })
            if orderbook_data and isinstance(orderbook_data, dict):
                anomaly_data.update({
                    "spread": orderbook_data.get("spread", 0),
                    "bid_depth_usd": orderbook_data.get("bid_depth_usd", 0),
                    "ask_depth_usd": orderbook_data.get("ask_depth_usd", 0),
                })
            anomaly_data["close"] = current_price

            quality["anomalies"] = dqv.detect_anomalies(anomaly_data)
        except Exception as e:
            quality["anomalies"] = {"error": str(e)}

        return quality

    # ═══════════════════════════════════════════════════════════
    # SEÇÃO 6: CANDLESTICK PATTERNS
    # ═══════════════════════════════════════════════════════════
    def _compute_candlestick(self, candles_df) -> dict:
        if candles_df is None or len(candles_df) < 3:
            return {"patterns_detected": 0, "patterns": []}

        try:
            from market_analysis.pattern_recognition import detect_candlestick_patterns
            return detect_candlestick_patterns(candles_df)
        except Exception as e:
            return {"patterns_detected": 0, "patterns": [], "error": str(e)}

    # ═══════════════════════════════════════════════════════════
    # SEÇÃO 7: POSITIONING & CRYPTO COT (FASE P1.1 - CONTEXT-ONLY)
    # ═══════════════════════════════════════════════════════════
    def _compute_positioning_analysis(
        self, positioning_data: Optional[Any], derivatives_data: Optional[dict] = None
    ) -> dict:
        """
        Interpreta dados de posicionamento institucional (Crypto COT) de forma CONTEXT-ONLY.
        """
        try:
            from institutional.crypto_cot import CryptoCOT
            cot = CryptoCOT()
            funding_rate = None
            if derivatives_data and isinstance(derivatives_data, dict):
                btc_d = derivatives_data.get("BTCUSDT", {})
                if isinstance(btc_d, dict):
                    fr_val = btc_d.get("funding_rate")
                    if fr_val is None and btc_d.get("funding_rate_percent") is not None:
                        try:
                            fr_val = float(btc_d["funding_rate_percent"]) / 100.0
                        except (ValueError, TypeError):
                            pass
                    funding_rate = fr_val

            analysis = cot.analyze(positioning_data, funding_rate=funding_rate, symbol=self.symbol)
            return analysis.to_dict()
        except Exception as e:
            logger.warning(f"Erro ao processar positioning_analysis: {e}")
            return {
                "regime": "UNKNOWN",
                "reasons": [f"Erro interno: {e}"],
                "is_available": False,
                "is_stale": False,
            }

    # ═══════════════════════════════════════════════════════════
    # SEÇÃO 8: SESSION VWAP ANCORADO EM UTC (FASE P1.2 - CONTEXT-ONLY)
    # ═══════════════════════════════════════════════════════════
    def _compute_session_vwap(
        self, candles_df: Optional[pd.DataFrame], current_price: float
    ) -> dict:
        """
        Calcula e atualiza o Session VWAP diário ancorado em UTC 00:00:00.
        """
        if self.session_vwap_tracker is None:
            return {"status": "ERROR", "is_valid": False, "error": "session_vwap_tracker_not_init"}

        try:
            if candles_df is not None and isinstance(candles_df, pd.DataFrame) and not candles_df.empty:
                # Detectar nomes de colunas de forma flexível
                t_col = next((c for c in ["open_time", "timestamp", "t", "T"] if c in candles_df.columns), None)
                h_col = next((c for c in ["high", "h", "High"] if c in candles_df.columns), None)
                l_col = next((c for c in ["low", "l", "Low"] if c in candles_df.columns), None)
                c_col = next((c for c in ["close", "c", "Close"] if c in candles_df.columns), None)
                v_col = next((c for c in ["volume", "v", "Volume", "q"] if c in candles_df.columns), None)

                if t_col and h_col and l_col and c_col and v_col:
                    for _, row in candles_df.iterrows():
                        try:
                            ts = int(row[t_col])
                            h = float(row[h_col])
                            l = float(row[l_col])
                            close = float(row[c_col])
                            v = float(row[v_col])
                            self.session_vwap_tracker.update_candle(ts, h, l, close, v)
                        except (ValueError, TypeError):
                            continue

            snap = self.session_vwap_tracker.get_snapshot(current_price)
            return snap.to_dict()
        except Exception as e:
            logger.warning(f"Erro ao processar session_vwap: {e}")
            return {"status": "ERROR", "is_valid": False, "error": str(e)}

    # ═══════════════════════════════════════════════════════════
    # SEÇÃO 9: MARKET STRUCTURE — BOS & LIQUIDITY SWEEP (FASE P1.3 - CONTEXT-ONLY)
    # ═══════════════════════════════════════════════════════════
    def _compute_market_structure(
        self,
        candles_df: Optional[pd.DataFrame],
        current_closed_candle: Optional[Dict[str, Any]] = None,
    ) -> dict:
        """
        Calcula Break of Structure (BOS) e Liquidity Sweep via detector canônico.
        """
        if self.structure_detector is None:
            return {"status": "ERROR", "error": "structure_detector_not_init"}

        try:
            candles_list: List[Dict[str, Any]] = []
            if candles_df is not None and isinstance(candles_df, pd.DataFrame) and not candles_df.empty:
                candles_list = candles_df.to_dict(orient="records")

            if isinstance(current_closed_candle, dict) and current_closed_candle.get("close", 0) > 0:
                curr_ts = int(
                    current_closed_candle.get("open_time")
                    or current_closed_candle.get("timestamp")
                    or 0
                )
                last_ts = -1
                if candles_list:
                    last_c = candles_list[-1]
                    last_ts = int(last_c.get("open_time") or last_c.get("timestamp") or last_c.get("t") or 0)
                if not candles_list or (curr_ts > 0 and curr_ts > last_ts):
                    candles_list = list(candles_list) + [dict(current_closed_candle)]

            if not candles_list:
                return {"status": "INSUFFICIENT_DATA"}

            res = self.structure_detector.analyze_candles(candles_list)
            return res.to_dict()
        except Exception as e:
            logger.warning(f"Erro ao processar market_structure: {e}")
            return {"status": "ERROR", "error": str(e)}

    # ═══════════════════════════════════════════════════════════
    # MÉTODOS AUXILIARES
    # ═══════════════════════════════════════════════════════════
    async def update_reference_prices(self, client) -> bool:
        """Atualiza preços de referência via API Binance."""
        if self.reference_prices:
            try:
                return await self.reference_prices.update(self.symbol, client)
            except Exception as e:
                logger.warning(f"Failed to update reference prices: {e}")
        return False

    def update_reference_prices_from_candles(self, candles: dict) -> None:
        """Atualiza preços de referência de candles já disponíveis."""
        if self.reference_prices:
            try:
                self.reference_prices.update_from_candles(self.symbol, candles)
            except Exception as e:
                logger.warning(f"Failed to update reference prices from candles: {e}")

    def _compute_microprice_metrics(
        self, flow_metrics: Optional[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """Consome ``microprice_series`` somente quando o payload L2 é decisoriamente elegível.

        Fail-closed: com ``CONTINUOUS_L2=False``, dessincronizado, stale, erro ou
        dados inválidos/ausentes, retorna ``None`` sem alterar o payload quantitativo.
        """
        if not isinstance(flow_metrics, dict):
            return None
        l2_payload = flow_metrics.get("l2_microstructure")
        if not isinstance(l2_payload, dict):
            return None
        try:
            from orderbook_core.l2_contract import is_l2_decision_eligible

            if not is_l2_decision_eligible(l2_payload):
                return None
        except Exception:
            return None

        series = l2_payload.get("microprice_series")
        if not isinstance(series, list) or not series:
            return None

        import math as _math

        valid_pts = []
        for pt in series:
            if not isinstance(pt, dict):
                continue
            ts_raw = pt.get("ts_ms")
            mp_raw = pt.get("microprice")
            mid_raw = pt.get("mid_price")
            dev_raw = pt.get("dev_bps")
            if (
                ts_raw is None
                or mp_raw is None
                or mid_raw is None
                or dev_raw is None
                or isinstance(ts_raw, bool)
                or isinstance(mp_raw, bool)
                or isinstance(mid_raw, bool)
                or isinstance(dev_raw, bool)
            ):
                continue
            try:
                ts_val = int(ts_raw)
                mp_val = float(mp_raw)
                mid_val = float(mid_raw)
                dev_val = float(dev_raw)
            except (TypeError, ValueError):
                continue
            if (
                ts_val <= 0
                or mp_val <= 0.0
                or mid_val <= 0.0
                or not (
                    _math.isfinite(mp_val)
                    and _math.isfinite(mid_val)
                    and _math.isfinite(dev_val)
                )
            ):
                continue
            valid_pts.append((ts_val, mp_val, mid_val, dev_val))

        if not valid_pts:
            return None

        valid_pts.sort(key=lambda item: item[0])
        first_ts, _, _, first_dev = valid_pts[0]
        last_ts, last_mp, last_mid, last_dev = valid_pts[-1]
        devs = [item[3] for item in valid_pts]
        return {
            "count": len(valid_pts),
            "latest_microprice": last_mp,
            "latest_mid_price": last_mid,
            "latest_dev_bps": last_dev,
            "mean_dev_bps": sum(devs) / len(devs),
            "slope_dev_bps": last_dev - first_dev,
            "max_abs_dev_bps": max(abs(d) for d in devs),
            "span_ms": max(0, last_ts - first_ts),
            "timestamp_ms": last_ts,
            "unit": "usd_and_bps",
            "source": str(l2_payload.get("source") or "binance_futures_l2_ws"),
            "decision_eligible": True,
        }

    def record_absorption_event(
        self, price: float, classification: str, index: float, **kwargs
    ) -> None:
        """Registra evento de absorção no mapper."""
        if self.absorption_mapper and price > 0 and index > 0.05:
            try:
                self.absorption_mapper.record_event(
                    price=price,
                    classification=classification,
                    index=index,
                    **kwargs,
                )
            except Exception as e:
                logger.debug(f"Failed to record absorption: {e}")

    def update_spread(self, spread: float) -> None:
        """Atualiza spread no tracker."""
        if self.spread_tracker and spread > 0:
            try:
                self.spread_tracker.update(spread)
            except Exception:
                pass

    def get_status(self) -> dict:
        """Retorna status do engine para health check."""
        return {
            "initialized": self._initialized,
            "init_errors": self._init_errors,
            "spread_tracker": self.spread_tracker is not None,
            "absorption_mapper": self.absorption_mapper is not None,
            "whale_calculator": self.whale_calculator is not None,
            "reference_prices": self.reference_prices is not None,
            "sr_strength": "sr_strength" in self._modules,
            "defense_zones": "defense_zones" in self._modules,
        }
