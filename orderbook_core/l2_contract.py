# orderbook_core/l2_contract.py
# -*- coding: utf-8 -*-
"""
Contrato explícito L2: coleta experimental x evidência elegível para decisão.

A coleta contínua de L2 pode existir como opt-in experimental, mas seus dados
SÓ podem alimentar consumidores decisórios (absorção, zonas, sweep, features
quantitativas e payload da IA) quando TODAS as condições abaixo forem
verdadeiras:

1. payload é um dicionário;
2. ``enabled is True``;
3. capability arquitetural ``CONTINUOUS_L2 is True`` (lida dinamicamente);
4. ``is_synchronized is True``;
5. ``fresh_for_decision is True``;
6. ``unavailable_reason`` ausente/``None``;
7. payload não está marcado como ``diagnostic_only``.

Falha em qualquer condição resulta em ``decision_eligible=False`` com motivo
explícito. Não há fallback para ``True``.
"""

from __future__ import annotations

from typing import Any, Dict, Optional

L2_CLASSIFICATION_DISABLED = "DISABLED"
L2_CLASSIFICATION_EXPERIMENTAL_NON_ELIGIBLE = "EXPERIMENTAL_NON_ELIGIBLE"
L2_CLASSIFICATION_DECISION_ELIGIBLE = "DECISION_ELIGIBLE"
L2_CLASSIFICATION_RESEARCH_FINAL = "RESEARCH_FINAL"


def continuous_l2_capability_enabled() -> bool:
    """Lê ``market_orchestrator.capabilities.CONTINUOUS_L2`` dinamicamente."""
    try:
        from market_orchestrator import capabilities as _cap

        return bool(getattr(_cap, "CONTINUOUS_L2", False))
    except Exception:
        return False


def classify_l2_payload(
    payload: Optional[Dict[str, Any]],
    *,
    capability_continuous_l2: Optional[bool] = None,
) -> Dict[str, Any]:
    """Classifica um payload L2 quanto à elegibilidade decisória.

    A capability é lida dinamicamente por padrão para impedir que um opt-in
    de coleta (``ENABLE_CONTINUOUS_L2``) seja confundido com a capability de
    decisão (``CONTINUOUS_L2``).
    """
    capability = (
        bool(capability_continuous_l2)
        if capability_continuous_l2 is not None
        else continuous_l2_capability_enabled()
    )

    base: Dict[str, Any] = {
        "classification": L2_CLASSIFICATION_DISABLED,
        "decision_eligible": False,
        "eligibility_reason": "L2_PAYLOAD_MISSING",
        "capability_continuous_l2": capability,
    }

    if not isinstance(payload, dict):
        return base

    reason = payload.get("unavailable_reason")
    reason_str = str(reason) if reason else None

    if payload.get("enabled") is not True:
        return {
            **base,
            "classification": L2_CLASSIFICATION_DISABLED,
            "decision_eligible": False,
            "eligibility_reason": reason_str
            or payload.get("eligibility_reason")
            or "L2_DISABLED",
        }

    if payload.get("research_only") is True or payload.get("replay_mode") == "RESEARCH_FINAL":
        return {
            **base,
            "classification": L2_CLASSIFICATION_RESEARCH_FINAL,
            "decision_eligible": False,
            "eligibility_reason": reason_str or "L2_RESEARCH_FINAL_NOT_LIVE_DECISION",
        }

    if payload.get("diagnostic_only") is True:
        return {
            **base,
            "classification": L2_CLASSIFICATION_EXPERIMENTAL_NON_ELIGIBLE,
            "decision_eligible": False,
            "eligibility_reason": "L2_DIAGNOSTIC_ONLY",
        }

    if payload.get("is_synchronized") is not True:
        return {
            **base,
            "classification": L2_CLASSIFICATION_EXPERIMENTAL_NON_ELIGIBLE,
            "decision_eligible": False,
            "eligibility_reason": reason_str or "L2_NOT_SYNCHRONIZED",
        }

    if payload.get("fresh_for_decision") is not True:
        return {
            **base,
            "classification": L2_CLASSIFICATION_EXPERIMENTAL_NON_ELIGIBLE,
            "decision_eligible": False,
            "eligibility_reason": reason_str or "L2_NOT_FRESH",
        }

    if reason_str:
        return {
            **base,
            "classification": L2_CLASSIFICATION_EXPERIMENTAL_NON_ELIGIBLE,
            "decision_eligible": False,
            "eligibility_reason": reason_str,
        }

    if not capability:
        return {
            **base,
            "classification": L2_CLASSIFICATION_EXPERIMENTAL_NON_ELIGIBLE,
            "decision_eligible": False,
            "eligibility_reason": "CAPABILITY_CONTINUOUS_L2_FALSE",
        }

    return {
        **base,
        "classification": L2_CLASSIFICATION_DECISION_ELIGIBLE,
        "decision_eligible": True,
        "eligibility_reason": None,
    }


def annotate_l2_payload(
    payload: Optional[Dict[str, Any]],
    *,
    capability_continuous_l2: Optional[bool] = None,
) -> Optional[Dict[str, Any]]:
    """Retorna cópia do payload com metadados explícitos do contrato L2."""
    if not isinstance(payload, dict):
        return None
    contract = classify_l2_payload(
        payload, capability_continuous_l2=capability_continuous_l2
    )
    annotated = dict(payload)
    annotated.update(
        {
            "decision_eligible": contract["decision_eligible"],
            "classification": contract["classification"],
            "eligibility_reason": contract["eligibility_reason"],
            "capability_continuous_l2": contract["capability_continuous_l2"],
        }
    )
    return annotated


def is_l2_decision_eligible(payload: Optional[Dict[str, Any]]) -> bool:
    """Atalho booleano fail-closed para elegibilidade decisória L2."""
    return bool(classify_l2_payload(payload).get("decision_eligible") is True)


def segregate_l2_diagnostic(
    payload: Optional[Dict[str, Any]],
    *,
    capability_continuous_l2: Optional[bool] = None,
) -> Optional[Dict[str, Any]]:
    """Cria cópia explicitamente segregada para diagnóstico (nunca elegível)."""
    annotated = annotate_l2_payload(
        payload, capability_continuous_l2=capability_continuous_l2
    )
    if annotated is None:
        return None
    annotated["diagnostic_only"] = True
    if annotated.get("classification") not in (
        L2_CLASSIFICATION_DISABLED,
        L2_CLASSIFICATION_RESEARCH_FINAL,
    ):
        annotated["classification"] = L2_CLASSIFICATION_EXPERIMENTAL_NON_ELIGIBLE
        annotated["eligibility_reason"] = (
            annotated.get("eligibility_reason") or "L2_DIAGNOSTIC_ONLY"
        )
    annotated["decision_eligible"] = False
    return annotated
