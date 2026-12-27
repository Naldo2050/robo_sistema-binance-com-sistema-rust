# tests/unit/test_provenance_contract.py
"""Testes unitários do contrato de proveniência (E14.1)."""

from __future__ import annotations

import pytest

from common.provenance import (
    EXCHANGE_BINANCE,
    MARKET_EXTERNAL,
    MARKET_SPOT,
    MARKET_UNKNOWN,
    MARKET_USDM_FUTURES,
    ComponentProvenance,
    infer_market_type_from_url,
    is_stream_compatible,
    validate_provenance,
)


def _valid_futures_components() -> dict[str, ComponentProvenance]:
    return {
        "trades": ComponentProvenance(
            market_type=MARKET_USDM_FUTURES,
            exchange=EXCHANGE_BINANCE,
            source_stream="aggTrade",
        ),
        "orderbook": ComponentProvenance(
            market_type=MARKET_USDM_FUTURES,
            exchange=EXCHANGE_BINANCE,
            source_stream="rest_depth",
        ),
        "clock": ComponentProvenance(
            market_type=MARKET_USDM_FUTURES,
            exchange=EXCHANGE_BINANCE,
            source_stream="fapi_time",
        ),
    }


def test_valid_futures_with_external_observational_is_eligible() -> None:
    comps = _valid_futures_components()
    comps["macro"] = ComponentProvenance(
        market_type=MARKET_EXTERNAL,
        exchange="coingecko",
        source_stream="macro_coingecko",
    )
    res = validate_provenance(comps, required_components=("trades", "orderbook", "clock"))
    assert res.eligible is True
    assert res.reasons == ()
    assert res.reason is None
    assert res.observational_external == ("macro",)


def test_empty_or_missing_required_components_fails_closed() -> None:
    comps = _valid_futures_components()
    res_empty = validate_provenance(comps, required_components=())
    assert res_empty.eligible is False
    assert "required_components_empty" in res_empty.reasons

    res_none = validate_provenance(comps, required_components=None)
    assert res_none.eligible is False
    assert "required_components_missing" in res_none.reasons


def test_missing_components_mapping_fails_closed() -> None:
    res = validate_provenance(None, required_components=("trades",))
    assert res.eligible is False
    assert "components_missing_or_invalid" in res.reasons


def test_missing_required_component_fails_closed() -> None:
    comps = _valid_futures_components()
    comps.pop("orderbook")
    res = validate_provenance(comps, required_components=("trades", "orderbook", "clock"))
    assert res.eligible is False
    assert "missing_component:orderbook" in res.reasons


@pytest.mark.parametrize(
    "bad_market",
    [MARKET_UNKNOWN, MARKET_SPOT, MARKET_EXTERNAL],
)
def test_non_futures_required_component_fails_closed(bad_market: str) -> None:
    comps = _valid_futures_components()
    comps["trades"] = ComponentProvenance(
        market_type=bad_market,
        exchange=EXCHANGE_BINANCE,
        source_stream="aggTrade",
    )
    res = validate_provenance(comps, required_components=("trades", "orderbook", "clock"))
    assert res.eligible is False
    assert f"non_futures_required:trades:{bad_market}" in res.reasons


def test_invalid_market_type_fails_closed() -> None:
    comps = _valid_futures_components()
    comps["trades"] = ComponentProvenance(
        market_type="coinm_futures",
        exchange=EXCHANGE_BINANCE,
        source_stream="aggTrade",
    )
    res = validate_provenance(comps, required_components=("trades",))
    assert res.eligible is False
    assert "invalid_market_type:trades:coinm_futures" in res.reasons


def test_incompatible_source_stream_fails_closed() -> None:
    comps = _valid_futures_components()
    comps["trades"] = ComponentProvenance(
        market_type=MARKET_USDM_FUTURES,
        exchange=EXCHANGE_BINANCE,
        source_stream="macro_binance_spot_24hr",
    )
    res = validate_provenance(comps, required_components=("trades",))
    assert res.eligible is False
    assert "incompatible_source_stream:trades:macro_binance_spot_24hr" in res.reasons


def test_unexpected_exchange_fails_closed() -> None:
    comps = _valid_futures_components()
    comps["orderbook"] = ComponentProvenance(
        market_type=MARKET_USDM_FUTURES,
        exchange="other_exchange",
        source_stream="rest_depth",
    )
    res = validate_provenance(comps, required_components=("orderbook",))
    assert res.eligible is False
    assert "unexpected_exchange:orderbook:other_exchange" in res.reasons


def test_legacy_incomplete_dict_fails_closed() -> None:
    comps = {"trades": {"source_stream": "aggTrade"}}
    res = validate_provenance(comps, required_components=("trades",))
    assert res.eligible is False
    assert "invalid_component_provenance:trades" in res.reasons


def test_external_with_futures_stream_is_rejected() -> None:
    comps = _valid_futures_components()
    comps["macro"] = ComponentProvenance(
        market_type=MARKET_EXTERNAL,
        exchange="other",
        source_stream="aggTrade",
    )
    res = validate_provenance(comps, required_components=("trades",))
    assert res.eligible is False
    assert "incompatible_observational_stream:macro:aggTrade" in res.reasons


def test_dict_input_and_to_dict_roundtrip() -> None:
    raw = {
        "trades": ComponentProvenance(
            market_type=MARKET_USDM_FUTURES,
            exchange=EXCHANGE_BINANCE,
            source_stream="aggTrade",
        ).to_dict()
    }
    res = validate_provenance(raw, required_components=("trades",))
    assert res.eligible is True


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("wss://fstream.binance.com/market/ws/btcusdt@aggTrade", MARKET_USDM_FUTURES),
        ("https://fapi.binance.com/fapi/v1/depth", MARKET_USDM_FUTURES),
        ("https://api.binance.com/api/v3/ticker/24hr", MARKET_SPOT),
        ("wss://stream.binance.com:9443/ws/btcusdt@trade", MARKET_SPOT),
        ("https://api.coingecko.com/api/v3/global", MARKET_EXTERNAL),
        ("", MARKET_UNKNOWN),
        (None, MARKET_UNKNOWN),
        ("not-a-url", MARKET_UNKNOWN),
    ],
)
def test_infer_market_type_from_url(url: str | None, expected: str) -> None:
    assert infer_market_type_from_url(url) == expected


def test_is_stream_compatible_matrix() -> None:
    assert is_stream_compatible(MARKET_USDM_FUTURES, "aggTrade") is True
    assert is_stream_compatible(MARKET_USDM_FUTURES, "spot_trade") is False
    assert is_stream_compatible(MARKET_SPOT, "macro_binance_spot_24hr") is True
    assert is_stream_compatible(MARKET_SPOT, "aggTrade") is False
    assert is_stream_compatible(MARKET_EXTERNAL, "macro_coingecko") is True
    assert is_stream_compatible(MARKET_UNKNOWN, "aggTrade") is False
