"""Differential coverage for the window-scoped signal preparation."""

import struct
from copy import deepcopy
from unittest.mock import Mock, patch

import pandas as pd
import pytest

from data_pipeline.pipeline import DataPipeline
from data_processing import data_handler
from tests.golden.conftest import FakeClock

EPOCH_MS = 1_790_000_000_000
SYMBOL = "BTCUSDT"


def _trade(price, quantity, offset=0, side=None):
    return {"p": price, "q": quantity, "T": EPOCH_MS + offset, "m": side}


def _mixed_trades():
    return [
        _trade("101.125", "0.25", 1500),
        _trade("100.0", "1.200000001", 0, True),
        _trade("100.5", "1.125", 0, False),
        _trade(100.75, 0.25, 250),
        _trade(101.25, "0", 500),
        _trade(float("inf"), 10, 500),
        _trade(100.0, float("inf"), 750),
        _trade(102.0, "bad quantity", 1000),
    ]


def _assert_exact(left, right):
    assert type(left) is type(right)
    if isinstance(left, dict):
        assert list(left) == list(right)
        for key in left:
            _assert_exact(left[key], right[key])
    elif isinstance(left, (list, tuple)):
        assert len(left) == len(right)
        for first, second in zip(left, right, strict=True):
            _assert_exact(first, second)
    elif isinstance(left, float):
        assert struct.pack("!d", left) == struct.pack("!d", right)
    else:
        assert left == right


def _events(frame, shared=None, exhaustion_flow=None, history=None):
    default_flow = {"cvd": -0.1875, "whale_buy_volume": 0.25, "whale_sell_volume": 0.125}
    common = {"time_manager": FakeClock(), "event_epoch_ms": EPOCH_MS + 5_000}
    if shared is not None:
        common["shared_signal_window"] = shared
    absorption_records = frame.to_dict("records") if shared is None else shared.records(frame)
    absorption = data_handler.create_absorption_event(
        absorption_records, SYMBOL, flow_metrics=deepcopy(default_flow), **common
    )
    exhaustion_records = frame.to_dict("records") if shared is None else shared.records(frame)
    exhaustion = data_handler.create_exhaustion_event(
        exhaustion_records,
        SYMBOL,
        flow_metrics=deepcopy(default_flow if exhaustion_flow is None else exhaustion_flow),
        history_volumes=[0.125, 0.25, 0.375] if history is None else history,
        **common,
    )
    return absorption, exhaustion


@pytest.mark.parametrize(
    "trades,valid_count",
    [
        pytest.param(_mixed_trades(), 4, id="missing-side-duplicate-and-unordered-times"),
        pytest.param(
            [_trade(100.0, 0.0), _trade(101.0, 0.125, 250, False)],
            1,
            id="one-survivor-after-sanity-mask",
        ),
        pytest.param(
            [_trade(100.0, 0.0), _trade(101.0, 0.0, 250, True)],
            None,
            id="empty-after-quantity-mask",
        ),
        pytest.param(
            [_trade(100.0, 0.5), {"q": 1.0, "T": EPOCH_MS}],
            None,
            id="missing-price-insufficient-valid-trades",
        ),
        pytest.param(
            [_trade(100.0, 0.5), {**_trade(101.0, 0.5), "T": 2**63}],
            None,
            id="timestamp-overflow",
        ),
    ],
)
def test_shared_records_preserve_event_values_types_and_order(trades, valid_count):
    frame = pd.DataFrame(trades)
    expected = _events(frame)
    shared = data_handler.SharedSignalWindow(frame)

    with patch.object(frame, "to_dict", wraps=frame.to_dict) as convert:
        actual = _events(frame, shared)
        convert.assert_called_once()

    _assert_exact(expected, actual)
    for event in actual:
        if valid_count is None:
            assert event["is_signal"] is False
            assert "event_id" not in event
        else:
            assert event["trades_count"] == valid_count
            assert event["event_id"]
    if valid_count == 4:
        # The open price preserves the original order of the two equal timestamps.
        assert all(event["ohlc"]["open"] == 100.0 for event in actual)
        assert all(event["ohlc"]["close"] == 101.125 for event in actual)


def _successful_profile():
    return {
        "status": "success",
        "poc_price": 100.5,
        "vah": 101.0,
        "val": 100.0,
        "hvns": [100.0, 101.0, 100.0],
        "lvns": [],
        "params_used": {"dynamic_bins": 20},
    }


def test_equal_profile_inputs_reuse_calculation_and_preserve_payload_ownership():
    frame = pd.DataFrame(_mixed_trades())
    with (
        patch.object(
            data_handler.DynamicVolumeProfile,
            "calculate",
            side_effect=lambda *args, **kwargs: _successful_profile(),
        ) as calculate,
        patch.object(
            data_handler, "validate_window_data", wraps=data_handler.validate_window_data
        ) as validate,
    ):
        expected = _events(frame)
        assert calculate.call_count == 2
        assert validate.call_count == 2
        calculate.reset_mock()
        validate.reset_mock()
        actual = _events(frame, data_handler.SharedSignalWindow(frame))
        calculate.assert_called_once()
        validate.assert_called_once()

    _assert_exact(expected, actual)
    assert actual[0]["vpd_params"] is not actual[1]["vpd_params"]
    actual[0]["vpd_params"]["dynamic_bins"] = 99
    assert actual[1]["vpd_params"]["dynamic_bins"] == 20


def test_a_different_frame_does_not_reuse_trades_or_profile():
    original = pd.DataFrame(_mixed_trades())
    shared = data_handler.SharedSignalWindow(original)
    initial = _events(original, shared)
    changed = original.copy()
    changed.loc[1, "q"] = "2.200000001"

    expected = _events(changed)
    actual = _events(changed, shared)

    _assert_exact(expected, actual)
    assert actual[0]["delta"] != initial[0]["delta"]
    assert actual[1]["event_id"] != initial[1]["event_id"]


def test_different_flow_inputs_recalculate_profile():
    frame = pd.DataFrame(_mixed_trades())
    changed = {"cvd": 0.5, "whale_buy_volume": 0.25, "whale_sell_volume": 0.125}
    original = data_handler.DynamicVolumeProfile.calculate
    calls = []

    def calculate(self, data, **kwargs):
        calls.append(kwargs["cvd"])
        return original(self, data, **kwargs)

    with patch.object(data_handler.DynamicVolumeProfile, "calculate", calculate):
        expected = _events(frame, exhaustion_flow=changed)
        calls.clear()
        actual = _events(
            frame, data_handler.SharedSignalWindow(frame), exhaustion_flow=changed
        )

    assert calls == [-0.1875, 0.5]
    _assert_exact(expected, actual)


@pytest.mark.parametrize("failure", [{"status": "warning"}, {"status": "error"}, RuntimeError("VPD")])
def test_failed_profile_preserves_detector_local_fallback_and_retry(failure):
    frame = pd.DataFrame(_mixed_trades())
    with patch.object(
        data_handler.DynamicVolumeProfile, "calculate", side_effect=[failure, _successful_profile()]
    ) as calculate:
        expected = _events(frame)
        assert calculate.call_count == 2

    with patch.object(
        data_handler.DynamicVolumeProfile, "calculate", side_effect=[failure, _successful_profile()]
    ) as calculate:
        actual = _events(frame, data_handler.SharedSignalWindow(frame))
        assert calculate.call_count == 2

    _assert_exact(expected, actual)
    assert "vpd_params" not in actual[0]
    assert actual[1]["vpd_params"] == {"dynamic_bins": 20}


def test_exhaustion_preserves_history_error_after_valid_trades():
    frame = pd.DataFrame([_trade(100.0, 0.0), _trade(101.0, 0.0, 100)])
    expected = _events(frame, history=[None])
    actual = _events(frame, data_handler.SharedSignalWindow(frame), history=[None])
    _assert_exact(expected, actual)
    assert actual[1]["tipo_evento"] == "Erro"
    assert actual[1]["is_signal"] is False
    assert "event_id" not in actual[1]


def test_generic_pipeline_callbacks_receive_independent_records():
    pipeline = DataPipeline.__new__(DataPipeline)
    pipeline.df = pd.DataFrame([_trade(100.0, 1.0), _trade(101.0, 2.0, 100)])
    pipeline.symbol = SYMBOL
    pipeline.contextual_data = {}
    pipeline.enriched_data = {"ohlc": {"close_time": EPOCH_MS}}
    pipeline.logger = Mock()
    pipeline._validate_invariants = Mock()
    seen = []

    def mutating_detector(records, symbol):
        records[0]["q"] = 99.0
        return {"is_signal": False}

    def observing_detector(records, symbol):
        seen.append(records[0]["q"])
        return {"is_signal": False}

    pipeline.detect_signals(mutating_detector, observing_detector)
    assert seen == [1.0]


def test_foreign_records_do_not_convert_bound_frame():
    frame = pd.DataFrame([_trade(100.0, 1.0), _trade(101.0, 2.0, 100)])
    shared = data_handler.SharedSignalWindow(frame)
    foreign = frame.to_dict("records")
    with patch.object(frame, "to_dict", side_effect=AssertionError("unexpected conversion")):
        valid, cleaned = shared.validate(foreign)
        arrays = shared.arrays(cleaned)
    assert valid
    assert arrays[0].tolist() == [100.0, 101.0]


def test_production_cache_is_released_after_each_window(monkeypatch):
    import weakref

    from market_orchestrator.windows import window_processor as wp
    from tests.golden.conftest import load_fixture
    from tests.golden.test_gw_system import _run_window

    original = wp.SharedSignalWindow
    instances = []

    def capture(frame):
        context = original(frame)
        instances.append(weakref.ref(context))
        return context

    monkeypatch.setenv("WINDOW_SHARE_SIGNAL_DATA", "1")
    monkeypatch.setattr(wp, "SharedSignalWindow", capture)
    for _ in range(2):
        bot, _, _ = _run_window(load_fixture("gw1_balanced.json"), monkeypatch)
        assert bot.recorded is not None
    assert len(instances) == 2
    assert all(reference() is None for reference in instances)
