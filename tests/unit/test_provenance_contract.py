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
        ("https://fapi.binance.com:443/fapi/v1/depth", MARKET_USDM_FUTURES),
        ("https://api.binance.com/api/v3/ticker/24hr", MARKET_SPOT),
        ("wss://stream.binance.com:9443/ws/btcusdt@trade", MARKET_SPOT),
        ("https://api.coingecko.com/api/v3/global", MARKET_EXTERNAL),
        ("https://fapi.binance.com.exemplo.net/fapi/v1/depth", MARKET_EXTERNAL),
        ("https://example.com/?url=https://fapi.binance.com/fapi/v1/depth", MARKET_EXTERNAL),
        ("https://fapi.binance.com@evil.example/fapi/v1/depth", MARKET_UNKNOWN),
        ("https://user@fapi.binance.com/fapi/v1/depth", MARKET_UNKNOWN),
        ("https://testnet.binancefuture.com/fapi/v1/depth", MARKET_UNKNOWN),
        ("wss://stream.binancefuture.com/ws/btcusdt@aggTrade", MARKET_UNKNOWN),
        ("https://dapi.binance.com/dapi/v1/depth", MARKET_UNKNOWN),
        ("https://testnet.binance.vision/api/v3/time", MARKET_UNKNOWN),
        ("ftp://fapi.binance.com/fapi/v1/depth", MARKET_UNKNOWN),
        ("https://fapi.binance.com:99999/fapi/v1/depth", MARKET_UNKNOWN),
        ("https://fapi.binance.com /path", MARKET_UNKNOWN),
        ("", MARKET_UNKNOWN),
        (None, MARKET_UNKNOWN),
        ("not-a-url", MARKET_UNKNOWN),
    ],
)
def test_infer_market_type_from_url(url: str | None, expected: str) -> None:
    assert infer_market_type_from_url(url) == expected


def test_direct_component_invalid_types_rejected_without_exception() -> None:
    comps = {
        "trades": ComponentProvenance(
            market_type=123,  # type: ignore[arg-type]
            exchange=EXCHANGE_BINANCE,
            source_stream="aggTrade",
        ),
        "orderbook": ComponentProvenance(
            market_type=MARKET_USDM_FUTURES,
            exchange=None,  # type: ignore[arg-type]
            source_stream="rest_depth",
        ),
        "clock": ComponentProvenance(
            market_type=MARKET_USDM_FUTURES,
            exchange=EXCHANGE_BINANCE,
            source_stream="   ",
        ),
    }
    res = validate_provenance(comps, required_components=("trades", "orderbook", "clock"))
    assert res.eligible is False
    assert "invalid_component_provenance:trades" in res.reasons
    assert "invalid_component_provenance:orderbook" in res.reasons
    assert "invalid_component_provenance:clock" in res.reasons


@pytest.mark.parametrize(
    "bad_required",
    [
        ("trades", 123),
        ("trades", ""),
        ("trades", "   "),
        ("trades", None),
        "trades",
        123,
    ],
)
def test_invalid_required_component_entry_fails_closed(bad_required: object) -> None:
    comps = _valid_futures_components()
    res = validate_provenance(comps, required_components=bad_required)  # type: ignore[arg-type]
    assert res.eligible is False
    assert len(res.reasons) >= 1


def test_duplicate_required_components_are_deduplicated() -> None:
    comps = _valid_futures_components()
    comps["trades"] = ComponentProvenance(
        market_type=MARKET_SPOT,
        exchange=EXCHANGE_BINANCE,
        source_stream="spot_trade",
    )
    res = validate_provenance(comps, required_components=("trades", "trades", " trades "))
    assert res.eligible is False
    assert res.reasons == ("non_futures_required:trades:spot",)


def test_case_and_whitespace_handling() -> None:
    comps = {
        "trades": ComponentProvenance(
            market_type="USDM_FUTURES",
            exchange=EXCHANGE_BINANCE,
            source_stream="aggTrade",
        ),
        "orderbook": ComponentProvenance(
            market_type=MARKET_USDM_FUTURES,
            exchange=EXCHANGE_BINANCE,
            source_stream="aggtrade",
        ),
        "clock": ComponentProvenance(
            market_type=f" {MARKET_USDM_FUTURES} ",
            exchange=f" {EXCHANGE_BINANCE} ",
            source_stream=" fapi_time ",
        ),
    }
    res = validate_provenance(comps, required_components=("trades", "orderbook", "clock"))
    assert res.eligible is False
    assert "invalid_market_type:trades:USDM_FUTURES" in res.reasons
    assert "incompatible_source_stream:orderbook:aggtrade" in res.reasons
    assert not any("clock" in r for r in res.reasons)


def test_optional_spot_unknown_and_invalid_emit_warnings_without_blocking() -> None:
    comps = _valid_futures_components()
    comps["aux_spot"] = ComponentProvenance(
        market_type=MARKET_SPOT,
        exchange=EXCHANGE_BINANCE,
        source_stream="macro_binance_spot_24hr",
    )
    comps["aux_unknown"] = ComponentProvenance(
        market_type=MARKET_UNKNOWN,
        exchange=EXCHANGE_BINANCE,
        source_stream="unknown",
    )
    comps["aux_invalid_dict"] = {"market_type": 999}
    comps["aux_invalid_direct"] = ComponentProvenance(
        market_type=None,  # type: ignore[arg-type]
        exchange=EXCHANGE_BINANCE,
        source_stream="x",
    )
    res = validate_provenance(comps, required_components=("trades", "orderbook", "clock"))
    assert res.eligible is True
    assert res.reasons == ()
    assert "non_futures_optional_component:aux_spot:spot" in res.warnings
    assert "non_futures_optional_component:aux_unknown:unknown" in res.warnings
    assert "invalid_optional_component:aux_invalid_dict" in res.warnings
    assert "invalid_optional_component:aux_invalid_direct" in res.warnings


def test_is_stream_compatible_matrix() -> None:
    assert is_stream_compatible(MARKET_USDM_FUTURES, "aggTrade") is True
    assert is_stream_compatible(MARKET_USDM_FUTURES, "spot_trade") is False
    assert is_stream_compatible(MARKET_SPOT, "macro_binance_spot_24hr") is True
    assert is_stream_compatible(MARKET_SPOT, "aggTrade") is False
    assert is_stream_compatible(MARKET_EXTERNAL, "macro_coingecko") is True
    assert is_stream_compatible(MARKET_UNKNOWN, "aggTrade") is False
