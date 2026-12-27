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
from urllib.parse import urlsplit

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

VALID_URL_SCHEMES: FrozenSet[str] = frozenset({"http", "https", "ws", "wss"})
FUTURES_HOSTNAMES: FrozenSet[str] = frozenset({"fapi.binance.com", "fstream.binance.com"})
SPOT_HOSTNAMES: FrozenSet[str] = frozenset({"api.binance.com", "stream.binance.com"})
BINANCE_DOMAIN_SUFFIXES: Tuple[str, ...] = (
    "binance.com",
    "binancefuture.com",
    "binance.vision",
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
    warnings: Tuple[str, ...] = ()

    @property
    def reason(self) -> str | None:
        return self.reasons[0] if self.reasons else None


def _normalize_token(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    return value.strip()


def _coerce_component(raw: Any) -> ComponentProvenance | None:
    if isinstance(raw, ComponentProvenance):
        market_type = _normalize_token(raw.market_type)
        exchange = _normalize_token(raw.exchange)
        source_stream = _normalize_token(raw.source_stream)
    elif isinstance(raw, Mapping):
        market_type = _normalize_token(raw.get("market_type"))
        exchange = _normalize_token(raw.get("exchange"))
        source_stream = _normalize_token(raw.get("source_stream"))
    else:
        return None
    if not market_type or not exchange or not source_stream:
        return None
    return ComponentProvenance(
        market_type=market_type,
        exchange=exchange,
        source_stream=source_stream,
    )


def _is_binance_host(hostname: str) -> bool:
    return any(
        hostname == suffix or hostname.endswith(f".{suffix}")
        for suffix in BINANCE_DOMAIN_SUFFIXES
    )


def infer_market_type_from_url(url: Any) -> str:
    """Deriva ``market_type`` do hostname exato da URL/endpoint real.

    Aceita apenas os esquemas ``http``, ``https``, ``ws`` e ``wss``.
    Rejeita (retorna ``unknown``) URLs malformadas, sem host válido ou
    contendo credenciais/userinfo (``usuario@host``).
    Nunca assume ``usdm_futures`` por suposição.
    """
    if not isinstance(url, str):
        return MARKET_UNKNOWN
    raw = url.strip()
    if not raw or any(ch.isspace() for ch in raw):
        return MARKET_UNKNOWN
    try:
        parsed = urlsplit(raw)
        scheme = parsed.scheme.lower()
        if scheme not in VALID_URL_SCHEMES:
            return MARKET_UNKNOWN
        if parsed.username is not None or parsed.password is not None:
            return MARKET_UNKNOWN
        if "@" in parsed.netloc:
            return MARKET_UNKNOWN
        # Valida porta quando presente (urlsplit só checa ao acessar .port).
        _ = parsed.port
        hostname = parsed.hostname
    except ValueError:
        return MARKET_UNKNOWN
    if not hostname:
        return MARKET_UNKNOWN
    host = hostname.lower().rstrip(".")
    if not host:
        return MARKET_UNKNOWN
    if host in FUTURES_HOSTNAMES:
        return MARKET_USDM_FUTURES
    if host in SPOT_HOSTNAMES:
        return MARKET_SPOT
    if _is_binance_host(host):
        return MARKET_UNKNOWN
    return MARKET_EXTERNAL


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
    if required_components is None or isinstance(required_components, (str, bytes)):
        return ProvenanceCheckResult(
            eligible=False,
            reasons=("required_components_missing",),
        )

    try:
        raw_required = list(required_components)
    except TypeError:
        return ProvenanceCheckResult(
            eligible=False,
            reasons=("required_components_invalid",),
        )

    reasons: list[str] = []
    warnings: list[str] = []
    observational_external: list[str] = []

    required_dedup: list[str] = []
    seen_required: set[str] = set()
    for item in raw_required:
        if not isinstance(item, str) or not item.strip():
            reasons.append("invalid_required_component")
            continue
        clean = item.strip()
        if clean not in seen_required:
            seen_required.add(clean)
            required_dedup.append(clean)

    if not required_dedup and not reasons:
        return ProvenanceCheckResult(
            eligible=False,
            reasons=("required_components_empty",),
        )

    if not isinstance(components, Mapping):
        reasons.append("components_missing_or_invalid")
        return ProvenanceCheckResult(
            eligible=False,
            reasons=tuple(reasons),
        )

    required = tuple(required_dedup)
    required_set = seen_required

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
        if comp is None:
            warnings.append(f"invalid_optional_component:{comp_name}")
            continue
        if comp.market_type not in VALID_MARKET_TYPES:
            warnings.append(
                f"invalid_optional_market_type:{comp_name}:{comp.market_type}"
            )
            continue
        if comp.market_type in (MARKET_SPOT, MARKET_UNKNOWN):
            warnings.append(
                f"non_futures_optional_component:{comp_name}:{comp.market_type}"
            )
            continue
        if comp.market_type == MARKET_EXTERNAL:
            if is_stream_compatible(comp.market_type, comp.source_stream):
                observational_external.append(comp_name)
            else:
                reasons.append(
                    f"incompatible_observational_stream:{comp_name}:{comp.source_stream}"
                )
            continue
        if comp.exchange != required_exchange:
            warnings.append(
                f"unexpected_optional_exchange:{comp_name}:{comp.exchange}"
            )
        elif not is_stream_compatible(comp.market_type, comp.source_stream):
            warnings.append(
                f"incompatible_optional_stream:{comp_name}:{comp.source_stream}"
            )

    return ProvenanceCheckResult(
        eligible=not reasons,
        reasons=tuple(reasons),
        observational_external=tuple(sorted(observational_external)),
        warnings=tuple(warnings),
    )
