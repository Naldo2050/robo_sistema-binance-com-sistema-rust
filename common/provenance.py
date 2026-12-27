# common/provenance.py
"""Contrato de proveniência de dados de mercado (E14.1).

Define os tipos canônicos de mercado, a estrutura de proveniência por
componente e a validação fail-closed para elegibilidade de decisão/treino.

Regras:
- ``market_type`` aceita apenas: ``usdm_futures``, ``spot``, ``external``, ``unknown``.
- Dados ausentes, inválidos ou legados nunca são promovidos para ``usdm_futures``.
- O chamador declara explicitamente os componentes obrigatórios.
- Lista de obrigatórios vazia, componente ausente, ``unknown``, ``spot``,
  ``external`` em componente obrigatório ou ``source_stream`` incompatível
  tornam o evento NÃO elegível, sempre com motivo explícito.
- ``external`` é aceito somente como contexto observacional (não obrigatório).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, FrozenSet, Iterable, Mapping, Tuple

EXCHANGE_BINANCE = "binance"
EXCHANGE_UNKNOWN = "unknown"

MARKET_USDM_FUTURES = "usdm_futures"
MARKET_SPOT = "spot"
MARKET_EXTERNAL = "external"
MARKET_UNKNOWN = "unknown"

VALID_MARKET_TYPES: FrozenSet[str] = frozenset(
    {
        MARKET_USDM_FUTURES,
        MARKET_SPOT,
        MARKET_EXTERNAL,
        MARKET_UNKNOWN,
    }
)

# Streams compatíveis com USD-M Futures (Binance fapi / fstream).
FUTURES_SOURCE_STREAMS: FrozenSet[str] = frozenset(
    {
        "aggTrade",
        "rest_depth",
        "diff_depth",
        "forceOrder",
        "fapi_klines",
        "fapi_derivatives",
        "fapi_time",
        "fapi_ticker_price",
        "fapi_positioning",
        "fapi_funding",
    }
)

# Streams explicitamente Spot (nunca compatíveis com usdm_futures).
SPOT_SOURCE_STREAMS: FrozenSet[str] = frozenset(
    {
        "spot_aggTrade",
        "spot_trade",
        "spot_depth",
        "spot_klines",
        "spot_time",
        "macro_binance_spot_24hr",
    }
)


@dataclass(frozen=True)
class ComponentProvenance:
    """Proveniência explícita de um componente de dados."""

    market_type: str = MARKET_UNKNOWN
    exchange: str = EXCHANGE_UNKNOWN
    source_stream: str = MARKET_UNKNOWN

    def to_dict(self) -> dict[str, str]:
        return {
            "market_type": self.market_type,
            "exchange": self.exchange,
            "source_stream": self.source_stream,
        }


@dataclass(frozen=True)
class ProvenanceCheckResult:
    """Resultado explícito da validação fail-closed de proveniência."""

    eligible: bool
    reasons: Tuple[str, ...]
    observational_external: Tuple[str, ...] = ()

    @property
    def reason(self) -> str | None:
        return self.reasons[0] if self.reasons else None


def _normalize_token(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    return value.strip()


def _coerce_component(raw: Any) -> ComponentProvenance | None:
    if isinstance(raw, ComponentProvenance):
        return raw
    if not isinstance(raw, Mapping):
        return None
    market_type = _normalize_token(raw.get("market_type"))
    exchange = _normalize_token(raw.get("exchange"))
    source_stream = _normalize_token(raw.get("source_stream"))
    if not market_type or not exchange or not source_stream:
        return None
    return ComponentProvenance(
        market_type=market_type,
        exchange=exchange,
        source_stream=source_stream,
    )


def infer_market_type_from_url(url: Any) -> str:
    """Deriva ``market_type`` da URL/endpoint real.

    Retorna ``unknown`` para qualquer valor ausente ou não reconhecido;
    nunca assume ``usdm_futures`` por suposição.
    """
    if not isinstance(url, str):
        return MARKET_UNKNOWN
    lower = url.strip().lower()
    if not lower:
        return MARKET_UNKNOWN
    if "fstream.binance.com" in lower or "fapi.binance.com" in lower:
        return MARKET_USDM_FUTURES
    if "stream.binance.com" in lower or "api.binance.com" in lower:
        return MARKET_SPOT
    if lower.startswith("http://") or lower.startswith("https://"):
        return MARKET_EXTERNAL
    return MARKET_UNKNOWN


def is_stream_compatible(market_type: str, source_stream: str) -> bool:
    """Verifica compatibilidade entre ``market_type`` e ``source_stream``."""
    stream = _normalize_token(source_stream)
    if not stream or stream == MARKET_UNKNOWN:
        return False
    if market_type == MARKET_USDM_FUTURES:
        return stream in FUTURES_SOURCE_STREAMS
    if market_type == MARKET_SPOT:
        return stream in SPOT_SOURCE_STREAMS
    if market_type == MARKET_EXTERNAL:
        return stream not in FUTURES_SOURCE_STREAMS and stream not in SPOT_SOURCE_STREAMS
    return False


def validate_provenance(
    components: Mapping[str, Any] | None,
    required_components: Iterable[str] | None,
    *,
    required_exchange: str = EXCHANGE_BINANCE,
) -> ProvenanceCheckResult:
    """Valida proveniência por componente em modo fail-closed.

    O chamador deve declarar explicitamente ``required_components``.
    Qualquer falha retorna ``eligible=False`` com motivo(s) explícito(s).
    """
    if required_components is None:
        return ProvenanceCheckResult(
            eligible=False,
            reasons=("required_components_missing",),
        )

    required = tuple(
        name.strip()
        for name in required_components
        if isinstance(name, str) and name.strip()
    )
    if not required:
        return ProvenanceCheckResult(
            eligible=False,
            reasons=("required_components_empty",),
        )

    if not isinstance(components, Mapping):
        return ProvenanceCheckResult(
            eligible=False,
            reasons=("components_missing_or_invalid",),
        )

    reasons: list[str] = []
    observational_external: list[str] = []
    required_set = set(required)

    for comp_name in required:
        if comp_name not in components:
            reasons.append(f"missing_component:{comp_name}")
            continue
        comp = _coerce_component(components[comp_name])
        if comp is None:
            reasons.append(f"invalid_component_provenance:{comp_name}")
            continue
        if comp.market_type not in VALID_MARKET_TYPES:
            reasons.append(f"invalid_market_type:{comp_name}:{comp.market_type}")
            continue
        if comp.market_type != MARKET_USDM_FUTURES:
            reasons.append(f"non_futures_required:{comp_name}:{comp.market_type}")
            continue
        if comp.exchange != required_exchange:
            reasons.append(f"unexpected_exchange:{comp_name}:{comp.exchange}")
            continue
        if not is_stream_compatible(comp.market_type, comp.source_stream):
            reasons.append(
                f"incompatible_source_stream:{comp_name}:{comp.source_stream}"
            )

    for comp_name, raw_comp in components.items():
        if comp_name in required_set:
            continue
        comp = _coerce_component(raw_comp)
        if comp is not None and comp.market_type == MARKET_EXTERNAL:
            if is_stream_compatible(comp.market_type, comp.source_stream):
                observational_external.append(comp_name)
            else:
                reasons.append(
                    f"incompatible_observational_stream:{comp_name}:{comp.source_stream}"
                )

    return ProvenanceCheckResult(
        eligible=not reasons,
        reasons=tuple(reasons),
        observational_external=tuple(sorted(observational_external)),
    )
