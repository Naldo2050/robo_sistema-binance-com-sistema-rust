"""Re-exportação pública do WindowEnvelope conforme design/03_PONTOS_DE_MODIFICACAO.md §0.3."""

from market_orchestrator.continuity import WindowEnvelope, build_envelope

__all__ = ["WindowEnvelope", "build_envelope"]
