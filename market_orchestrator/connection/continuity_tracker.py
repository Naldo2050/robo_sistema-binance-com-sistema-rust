"""Re-exportação pública do ContinuityTracker conforme design/03_PONTOS_DE_MODIFICACAO.md §0.2."""

from market_orchestrator.continuity import (
    FLUSH_RECONNECT,
    FLUSH_SHUTDOWN,
    WARMUP_INITIAL,
    WARMUP_RECONNECT,
    ContinuityTracker,
    TickContinuity,
)

__all__ = [
    "ContinuityTracker",
    "TickContinuity",
    "FLUSH_RECONNECT",
    "FLUSH_SHUTDOWN",
    "WARMUP_INITIAL",
    "WARMUP_RECONNECT",
]
