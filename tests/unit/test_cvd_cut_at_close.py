"""CVD cortado no fechamento da janela (defeito 2). Sem rede, relogio simulado."""
from decimal import Decimal
from unittest.mock import patch

import pytest

from flow_analyzer import FlowAnalyzer

CLOSE = 1_795_815_300_000
CLOCK = CLOSE + 5_000


def _novo():
    a = FlowAnalyzer()
    a.last_reset_ms = CLOCK
    return a


def _feed(a, q, t, vendedor, clock=CLOCK):
    with patch.object(a, "_get_synced_timestamp_ms", return_value=clock):
        a.process_trade({"p": 100.0, "q": q, "T": t, "m": vendedor})


def _metrics(a, close=CLOSE):
    with patch.object(a, "_get_synced_timestamp_ms", return_value=CLOCK):
        return a.get_flow_metrics(reference_epoch_ms=close)


def test_ignora_trades_depois_do_fechamento():
    a = _novo()
    _feed(a, 2.0, CLOSE - 2000, False)
    _feed(a, 0.5, CLOSE - 1000, True)
    _feed(a, 3.0, CLOSE + 10, False)
    _feed(a, 1.0, CLOSE + 20, True)
    m = _metrics(a)
    assert m["cvd"] == pytest.approx(1.5, abs=1e-9)
    assert float(a.get_stats()["cvd"]) == pytest.approx(3.5, abs=1e-9)


def test_fronteira_trade_em_close_ms_fica_fora():
    a = _novo()
    _feed(a, 1.0, CLOSE - 1, False)
    _feed(a, 4.0, CLOSE, False)
    assert _metrics(a)["cvd"] == pytest.approx(1.0, abs=1e-9)


def test_trade_com_ts_ajustado_continua_fora_pelo_T():
    a = _novo()
    _feed(a, 1.0, CLOSE - 500, False, clock=CLOSE - 400)
    _feed(a, 7.0, CLOSE + 500, False, clock=CLOSE - 400)
    assert _metrics(a)["cvd"] == pytest.approx(1.0, abs=1e-9)


def test_consumidor_atrasado_devolve_ausente():
    a = _novo()
    _feed(a, 2.0, CLOSE - 1000, False)
    m = _metrics(a)
    assert m["cvd"] is None
    assert m["cvd_status"].startswith("UNAVAILABLE_")


def test_reset_depois_do_fechamento_devolve_ausente_nao_zero():
    a = _novo()
    _feed(a, 2.0, CLOSE - 1000, False)
    with patch.object(a, "_get_synced_timestamp_ms", return_value=CLOCK):
        a._reset_metrics()
    _feed(a, 3.0, CLOSE + 10, False)
    assert _metrics(a)["cvd"] is None


def test_reset_antes_do_fechamento_conta_so_trades_apos_o_reset():
    a = _novo()
    _feed(a, 9.0, CLOSE - 5000, False)
    with patch.object(a, "_get_synced_timestamp_ms", return_value=CLOCK):
        a._reset_metrics()
    _feed(a, 2.0, CLOSE - 1000, True)
    _feed(a, 5.0, CLOSE + 10, False)
    assert _metrics(a)["cvd"] == pytest.approx(-2.0, abs=1e-9)


def test_cauda_estourada_devolve_ausente():
    a = _novo()
    a._cvd_tail_maxlen = 2
    _feed(a, 1.0, CLOSE - 1000, False)
    _feed(a, 1.0, CLOSE + 10, False)
    _feed(a, 1.0, CLOSE + 20, False)
    _feed(a, 1.0, CLOSE + 30, False)
    assert _metrics(a)["cvd"] is None


def test_decimal_preservado_no_corte():
    a = _novo()
    _feed(a, 0.1, CLOSE - 3000, False)
    _feed(a, 0.2, CLOSE - 2000, False)
    _feed(a, 9.0, CLOSE + 10, False)
    snap = a._create_snapshot(CLOCK, cut_at_close_ms=CLOSE)
    assert isinstance(snap["cvd"], Decimal)
    assert snap["cvd"] == Decimal("0.3")
    assert snap["cvd_status"] == "CUT_AT_CLOSE"


def test_sem_referencia_mantem_total_corrido():
    a = _novo()
    _feed(a, 2.0, CLOSE - 1000, False)
    _feed(a, 3.0, CLOSE + 10, False)
    with patch.object(a, "_get_synced_timestamp_ms", return_value=CLOCK):
        m = a.get_flow_metrics()
    assert m["cvd"] == pytest.approx(5.0, abs=1e-9)
    assert m.get("cvd_status") == "REALTIME_TOTAL"
