"""CVD ausente nao pode derrubar o perfil de volume dinamico.

Regra: cvd=None vira 0.0 so como parametro do perfil (quantas faixas usar).
O valor publicado em fluxo_continuo continua None.
"""

from copy import deepcopy
from unittest.mock import Mock, patch

import pandas as pd
import pytest

from data_processing import data_handler
from tests.golden.conftest import FakeClock

EPOCH_MS = 1_790_000_000_000
SYMBOL = "BTCUSDT"
ESTATICO = {"poc_price": 0.0, "poc_volume": 0.0, "poc_percentage": 0.0}


def _trades():
    out = []
    for i in range(20):
        out.append({
            "p": 100.0 + (i % 7) * 0.25,
            "q": 0.25 + (i % 3) * 0.125,
            "T": EPOCH_MS + i * 250,
            "m": bool(i % 2),
        })
    return out


def _flow(**extra):
    base = {"whale_buy_volume": 0.25, "whale_sell_volume": 0.125}
    base.update(extra)
    return base


def _absorcao(flow, shared=None, frame=None):
    kw = {"time_manager": FakeClock(), "event_epoch_ms": EPOCH_MS + 5_000}
    records = _trades()
    if shared is not None:
        kw["shared_signal_window"] = shared
        records = shared.records(frame)
    return data_handler.create_absorption_event(
        records, SYMBOL, flow_metrics=deepcopy(flow), **kw
    )


def _exaustao(flow, shared=None, frame=None):
    kw = {"time_manager": FakeClock(), "event_epoch_ms": EPOCH_MS + 5_000}
    records = _trades()
    if shared is not None:
        kw["shared_signal_window"] = shared
        records = shared.records(frame)
    return data_handler.create_exhaustion_event(
        records,
        SYMBOL,
        flow_metrics=deepcopy(flow),
        history_volumes=[0.125, 0.25, 0.375],
        **kw,
    )


DETECTORES = [
    pytest.param(_absorcao, id="absorcao"),
    pytest.param(_exaustao, id="exaustao"),
]


@pytest.fixture
def espiao():
    original = data_handler.DynamicVolumeProfile.calculate
    calls = []

    def calculate(self, data, **kwargs):
        calls.append(kwargs["cvd"])
        return original(self, data, **kwargs)

    estatico = Mock(return_value=dict(ESTATICO))
    with patch.object(data_handler.DynamicVolumeProfile, "calculate", calculate):
        with patch.object(data_handler, "_static_volume_profile_from_arrays", estatico):
            yield calls, estatico


@pytest.mark.parametrize("criar", DETECTORES)
def test_cvd_ausente_usa_zero_neutro_e_nao_cai_no_estatico(criar, espiao):
    calls, estatico = espiao
    criar(_flow(cvd=None, cvd_status="UNAVAILABLE_CONSUMER_BEHIND"))
    assert calls == [0.0]
    estatico.assert_not_called()


@pytest.mark.parametrize("criar", DETECTORES)
def test_cvd_ausente_continua_ausente_no_evento(criar, espiao):
    evento = criar(_flow(cvd=None, cvd_status="UNAVAILABLE_CONSUMER_BEHIND"))
    assert evento["fluxo_continuo"]["cvd"] is None
    assert evento["fluxo_continuo"]["cvd_status"] == "UNAVAILABLE_CONSUMER_BEHIND"


@pytest.mark.parametrize("criar", DETECTORES)
def test_cvd_real_nao_muda(criar, espiao):
    calls, estatico = espiao
    criar(_flow(cvd=-0.1875))
    assert calls == [-0.1875]
    estatico.assert_not_called()


@pytest.mark.parametrize("criar", DETECTORES)
def test_chave_cvd_ausente_segue_usando_zero(criar, espiao):
    calls, estatico = espiao
    criar(_flow())
    assert calls == [0.0]
    estatico.assert_not_called()


def test_cvd_ausente_com_cache_compartilhado_calcula_uma_vez(espiao):
    calls, estatico = espiao
    frame = pd.DataFrame(_trades())
    shared = data_handler.SharedSignalWindow(frame)
    flow = _flow(cvd=None)
    _absorcao(flow, shared, frame)
    _exaustao(flow, shared, frame)
    assert calls == [0.0]
    estatico.assert_not_called()