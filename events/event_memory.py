# event_memory.py
"""
Memória de eventos com probabilidade histórica REAL.

v2.0: Usa OutcomeTracker para calcular probabilidades baseadas em outcomes
reais dos sinais passados (não mais hardcoded).
"""

from collections import deque
from pathlib import Path
from typing import Any, List, Dict, Optional
import logging
import threading

from common.signal_direction import infer_signal_side

logger = logging.getLogger("EventMemory")

# Memória global de eventos (em memória — para produção, use Redis, SQLite, etc.)
_event_memory: deque = deque(maxlen=1000)  # Somente eventos limpos/elegíveis
_contaminated_event_memory: deque = deque(maxlen=1000)  # Eventos contaminados/warmup/unknown (separados)

# Outcome tracker para probabilidades reais
try:
    from trading.outcome_tracker import OutcomeTracker
    _TRACKER_IMPORT_ERROR: Optional[BaseException] = None
    _TRACKER_OK = False
except ImportError as e:
    OutcomeTracker = None
    _TRACKER_IMPORT_ERROR = e
    _TRACKER_OK = False
    logger.warning(
        "OutcomeTracker indisponível, usando probabilidades base | "
        f"erro={type(e).__name__}: {e}"
    )

_outcome_tracker: Optional[Any] = None
_TRACKER_INITIALIZED = _TRACKER_IMPORT_ERROR is not None
_TRACKER_ERROR: Optional[BaseException] = _TRACKER_IMPORT_ERROR
_TRACKER_LOCK = threading.Lock()


def _get_outcome_tracker() -> Optional[Any]:
    """
    Retorna o OutcomeTracker, inicializando-o na primeira necessidade.

    A inicialização é serializada para evitar duas instâncias concorrentes.
    Falhas de importação são convertidas em indisponibilidade explícita;
    falhas inesperadas de construção não são capturadas e propagam para o
    chamador, evitando mascarar erro de persistência.
    """
    global _outcome_tracker, _TRACKER_OK, _TRACKER_INITIALIZED, _TRACKER_ERROR

    if _TRACKER_INITIALIZED:
        return _outcome_tracker

    with _TRACKER_LOCK:
        if _TRACKER_INITIALIZED:
            return _outcome_tracker

        if OutcomeTracker is None:
            _TRACKER_OK = False
            _TRACKER_ERROR = _TRACKER_IMPORT_ERROR
            _TRACKER_INITIALIZED = True
            return None

        Path("dados").mkdir(exist_ok=True)
        _outcome_tracker = OutcomeTracker()
        _TRACKER_OK = True
        _TRACKER_ERROR = None
        _TRACKER_INITIALIZED = True
        return _outcome_tracker


def obter_memoria_eventos(n: int = 5) -> List[Dict]:
    """
    Retorna os últimos 'n' eventos limpos armazenados.
    """
    return list(_event_memory)[-n:]


def obter_memoria_eventos_contaminados(n: int = 5) -> List[Dict]:
    """
    Retorna os últimos 'n' eventos contaminados/audit-only armazenados separadamente.
    """
    return list(_contaminated_event_memory)[-n:]


def adicionar_memoria_evento(evento: Dict, continuity: Optional[Any] = None):
    """
    Adiciona um evento ao histórico de memória separando coorte limpa e contaminada.
    Também registra no OutcomeTracker para tracking de resultados (com quality_cohort).
    """
    if isinstance(evento, dict) and "timestamp" in evento:
        cont_raw = continuity if continuity is not None else evento.get("continuity")
        is_contaminated = False
        if cont_raw is not None:
            from common.continuity_quality import ContinuityQuality

            cq = (
                cont_raw
                if isinstance(cont_raw, ContinuityQuality)
                else ContinuityQuality.from_dict(cont_raw)
            )
            is_contaminated = not cq.decision_eligible or cq.quality_cohort != "CLEAN"
            if "continuity" not in evento:
                evento = dict(evento)
                evento["continuity"] = cq.to_dict()

        if is_contaminated:
            _contaminated_event_memory.append(evento)
        else:
            _event_memory.append(evento)

        # Registrar sinal para tracking de outcome (preservando quality_cohort)
        tipo = evento.get("tipo_evento", "")
        if tipo in ("Absorção", "Exaustão", "AbsorÃ§Ã£o"):
            tracker = _get_outcome_tracker()
            if tracker is not None:
                tracker.register_signal(evento)
    else:
        logger.warning("Tentativa de adicionar evento inválido à memória.")


def avaliar_outcomes_pendentes(preco_atual: float, epoch_ms: int):
    """
    Avalia outcomes pendentes com o preço atual.
    Chamado a cada janela de 5 minutos.
    """
    tracker = _get_outcome_tracker()
    if tracker is not None:
        tracker.evaluate_pending_outcomes(preco_atual, epoch_ms)


def calcular_probabilidade_historica(evento: Dict) -> Dict:
    """
    Calcula probabilidades históricas REAIS baseadas em outcomes passados.
    Usa OutcomeTracker (SQLite) quando disponível, senão fallback conservador.
    """
    tipo = evento.get("tipo_evento", "")
    resultado = evento.get("resultado_da_batalha", "")
    side = evento.get("side", evento.get("absorption_side"))
    signal_side = infer_signal_side(event_type=tipo, battle_result=resultado, explicit_side=side)

    # Tentar probabilidade real do OutcomeTracker
    tracker = _get_outcome_tracker()
    if tracker is not None:
        confidence = tracker.get_confidence_for_event(evento)
        if confidence.get("has_data"):
            # Usar janela de 15m como referência principal
            w15 = confidence.get("windows", {}).get("15m", {})
            if w15:
                prob_up = w15.get("prob_up", 0.33)
                prob_down = w15.get("prob_down", 0.33)
                prob_flat = w15.get("prob_flat", max(0.0, 1.0 - prob_up - prob_down))
                return {
                    "long_prob": round(prob_up, 4),
                    "short_prob": round(prob_down, 4),
                    "neutral_prob": round(max(0.0, prob_flat), 4),
                    "prob_win": w15.get("prob_win"),
                    "prob_loss": w15.get("prob_loss"),
                    "win_rate": w15.get("win_rate"),
                    "directional_win_rate": w15.get("directional_win_rate"),
                    "signal_side": w15.get("signal_side", signal_side),
                    "samples": w15.get("samples", 0),
                    "avg_return_pct": w15.get("avg_return_pct", 0),
                    "is_real_data": True,
                    "source": "outcome_tracker_15m",
                }

    # Fallback conservador (sem dados históricos suficientes)
    base = {
        "long_prob": 0.33,
        "short_prob": 0.33,
        "neutral_prob": 0.34,
        "prob_win": None,
        "prob_loss": None,
        "win_rate": None,
        "directional_win_rate": None,
        "signal_side": signal_side,
        "is_real_data": False,
        "source": "fallback_base",
    }

    if signal_side == "LONG":
        base.update({"long_prob": 0.45, "short_prob": 0.25, "neutral_prob": 0.30, "win_rate": 45.0})
    elif signal_side == "SHORT":
        base.update({"long_prob": 0.25, "short_prob": 0.45, "neutral_prob": 0.30, "win_rate": 45.0})
    elif signal_side in ("NEUTRAL", "UNKNOWN"):
        base.update({"long_prob": 0.33, "short_prob": 0.33, "neutral_prob": 0.34, "win_rate": None})

    return base