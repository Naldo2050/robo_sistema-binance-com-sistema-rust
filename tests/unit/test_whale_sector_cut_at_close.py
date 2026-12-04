"""Regressao: baleias e setores devem ser cortados no fechamento da janela.

Contrato exercitado (proposta para os acumulados; producao ainda nao corrigida):
- T < close entra; T == close e T > close ficam fora dos acumulados de baleia
  e dos setores publicados.
- A classificacao whale/mid/retail e decidida no processamento de cada trade.
- Se o corte nao puder ser provado (consumidor atrasado, reset posterior ou
  cauda estourada), as tres chaves de baleia ficam ausentes, sector_flow == {}
  e o status existente cvd_status indica a indisponibilidade.
- Sem reference_epoch_ms, os totais corridos sao preservados.
- order_flow usa o setor acumulado cortado para os sector_ratios.

Nao existe contrato separado de status para baleias/setores no codigo atual;
por isso o teste usa o contrato existente cvd_status, sem inventar um nome.
O corte dos acumulados de baleia/setor e uma PROPOSTA deste teste: a producao
atual ainda inclui trades com T >= close.

Divergencia pendente: _compute_detailed_window usa start_ms <= ts <= now_ms,
ou seja, T == close entra nas metricas *_window. O corte proposto para os
acumulados usa T < close. Este arquivo nao exige a mudanca dessa fronteira.
"""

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


def _metrics_corridos(a):
    with patch.object(a, "_get_synced_timestamp_ms", return_value=CLOCK):
        return a.get_flow_metrics()


def _metrics_corte_baleias():
    a = _novo()
    _feed(a, 3.0, CLOSE - 3000, False)   # whale buy antes
    _feed(a, 4.0, CLOSE - 2000, True)    # whale sell antes
    _feed(a, 30.0, CLOSE, False)         # whale buy em T == close (fora)
    _feed(a, 40.0, CLOSE, True)          # whale sell em T == close (fora)
    _feed(a, 300.0, CLOSE + 10, False)   # whale buy depois (fora)
    _feed(a, 400.0, CLOSE + 20, True)    # whale sell depois (fora)
    return _metrics(a)


def _metrics_corte_setores():
    a = _novo()
    _feed(a, 0.1, CLOSE - 3000, False)   # retail buy antes
    _feed(a, 0.5, CLOSE - 2000, True)    # mid sell antes
    _feed(a, 3.0, CLOSE - 1000, False)   # whale buy antes
    _feed(a, 4.0, CLOSE - 500, True)     # whale sell antes
    _feed(a, 0.15, CLOSE, False)         # retail buy em T == close (fora)
    _feed(a, 1.0, CLOSE, True)           # mid sell em T == close (fora)
    _feed(a, 30.0, CLOSE + 10, False)    # whale buy depois (fora)
    _feed(a, 40.0, CLOSE + 20, True)     # whale sell depois (fora)
    return _metrics(a)


def _cenario_indisponivel(nome):
    a = _novo()
    if nome == "consumidor_atrasado":
        _feed(a, 3.0, CLOSE - 3000, False)
        _feed(a, 4.0, CLOSE - 2000, True)
        _feed(a, 0.5, CLOSE - 1000, False)
        esperado = "UNAVAILABLE_CONSUMER_BEHIND"
    elif nome == "reset_depois_do_fechamento":
        _feed(a, 3.0, CLOSE - 3000, False)
        with patch.object(a, "_get_synced_timestamp_ms", return_value=CLOCK):
            a._reset_metrics()
        _feed(a, 5.0, CLOSE + 10, False)
        esperado = "UNAVAILABLE_RESET_AFTER_CLOSE"
    elif nome == "cauda_estourada":
        a._cvd_tail_maxlen = 2
        _feed(a, 3.0, CLOSE - 1000, False)
        _feed(a, 1.0, CLOSE + 10, False)
        _feed(a, 1.0, CLOSE + 20, False)
        _feed(a, 1.0, CLOSE + 30, False)
        esperado = "UNAVAILABLE_TAIL_OVERFLOW"
    else:
        raise AssertionError(f"cenario desconhecido: {nome}")
    return _metrics(a), esperado


CENARIOS_INDISPONIVEIS = [
    "consumidor_atrasado",
    "reset_depois_do_fechamento",
    "cauda_estourada",
]


def test_corte_disponivel_tem_status_cut_at_close():
    m = _metrics_corte_setores()
    assert m["cvd_status"] == "CUT_AT_CLOSE"


@pytest.mark.parametrize("chave,esperado", [
    ("whale_buy_volume", 3.0),
    ("whale_sell_volume", 4.0),
    ("whale_delta", -1.0),
])
def test_whale_cut_at_close_por_chave(chave, esperado):
    m = _metrics_corte_baleias()
    assert float(m[chave]) == pytest.approx(esperado)


@pytest.mark.parametrize("setor,campo,esperado", [
    ("retail", "buy", 0.1),
    ("retail", "sell", 0.0),
    ("retail", "delta", 0.1),
    ("mid", "buy", 0.0),
    ("mid", "sell", 0.5),
    ("mid", "delta", -0.5),
    ("whale", "buy", 3.0),
    ("whale", "sell", 4.0),
    ("whale", "delta", -1.0),
])
def test_sector_cut_at_close_por_campo(setor, campo, esperado):
    m = _metrics_corte_setores()
    assert float(m["sector_flow"][setor][campo]) == pytest.approx(esperado)


def test_sem_referencia_preserva_totais_corridos():
    a = _novo()
    _feed(a, 3.0, CLOSE - 3000, False)
    _feed(a, 4.0, CLOSE - 2000, True)
    _feed(a, 30.0, CLOSE + 10, False)
    _feed(a, 40.0, CLOSE + 20, True)

    m = _metrics_corridos(a)
    sf = m["sector_flow"]

    assert m["cvd_status"] == "REALTIME_TOTAL"
    assert float(m["whale_buy_volume"]) == pytest.approx(33.0)
    assert float(m["whale_sell_volume"]) == pytest.approx(44.0)
    assert float(m["whale_delta"]) == pytest.approx(-11.0)
    assert float(sf["whale"]["buy"]) == pytest.approx(33.0)
    assert float(sf["whale"]["sell"]) == pytest.approx(44.0)
    assert float(sf["whale"]["delta"]) == pytest.approx(-11.0)


@pytest.mark.parametrize("cenario", CENARIOS_INDISPONIVEIS)
def test_indisponivel_status(cenario):
    m, esperado = _cenario_indisponivel(cenario)
    assert m["cvd_status"] == esperado


@pytest.mark.parametrize("cenario", CENARIOS_INDISPONIVEIS)
@pytest.mark.parametrize("chave", [
    "whale_buy_volume",
    "whale_sell_volume",
    "whale_delta",
])
def test_indisponivel_baleia_ausente(cenario, chave):
    m, _ = _cenario_indisponivel(cenario)
    assert chave not in m


@pytest.mark.parametrize("cenario", CENARIOS_INDISPONIVEIS)
def test_indisponivel_setor_vazio(cenario):
    m, _ = _cenario_indisponivel(cenario)
    assert m["sector_flow"] == {}


def test_classificacao_baleia_e_setor_no_processamento():
    a = _novo()
    _feed(a, 2.0, CLOSE - 5000, False)    # whale buy (limite)
    _feed(a, 1.999, CLOSE - 4000, True)   # mid sell (abaixo de whale)
    _feed(a, 0.2, CLOSE - 3000, False)    # mid buy (limite)
    _feed(a, 0.199, CLOSE - 2000, True)   # retail sell (abaixo de mid)

    m = _metrics_corridos(a)
    sf = m["sector_flow"]

    assert m["cvd_status"] == "REALTIME_TOTAL"
    assert float(m["whale_buy_volume"]) == pytest.approx(2.0)
    assert float(m["whale_sell_volume"]) == pytest.approx(0.0)
    assert float(m["whale_delta"]) == pytest.approx(2.0)
    assert float(sf["whale"]["buy"]) == pytest.approx(2.0)
    assert float(sf["whale"]["sell"]) == pytest.approx(0.0)
    assert float(sf["mid"]["buy"]) == pytest.approx(0.2)
    assert float(sf["mid"]["sell"]) == pytest.approx(1.999)
    assert float(sf["retail"]["buy"]) == pytest.approx(0.0)
    assert float(sf["retail"]["sell"]) == pytest.approx(0.199)

    setores = [(round(t["qty"], 3), t["sector"]) for t in a.flow_trades]
    assert setores == [
        (2.0, "whale"),
        (1.999, "mid"),
        (0.2, "mid"),
        (0.199, "retail"),
    ]


def test_classificacao_decidida_no_trade_nao_e_recalculada():
    a = _novo()
    _feed(a, 2.0, CLOSE - 5000, False)
    _feed(a, 1.999, CLOSE - 4000, True)
    _feed(a, 0.2, CLOSE - 3000, False)
    _feed(a, 0.199, CLOSE - 2000, True)

    setores_antes = [(round(t["qty"], 3), t["sector"]) for t in a.flow_trades]
    assert setores_antes == [
        (2.0, "whale"),
        (1.999, "mid"),
        (0.2, "mid"),
        (0.199, "retail"),
    ]

    # Muda o threshold de baleia pela API publica DEPOIS do processamento.
    # Se a classificacao fosse recalculada, 2.0 deixaria de ser whale.
    assert a.update_config({"whale_threshold": 100.0}) is True

    setores_depois = [(round(t["qty"], 3), t["sector"]) for t in a.flow_trades]
    assert setores_depois == setores_antes

    m = _metrics_corridos(a)
    assert float(m["whale_buy_volume"]) == pytest.approx(2.0)
    assert float(m["whale_sell_volume"]) == pytest.approx(0.0)


def test_order_flow_whale_window_limite_e_fronteira_atual():
    a = _novo()
    _feed(a, 3.0, CLOSE - 3000, False)   # whale buy
    _feed(a, 1.0, CLOSE - 2000, True)    # mid sell: 1 BTC < 2 BTC nao e baleia
    _feed(a, 0.5, CLOSE - 1000, False)   # mid buy
    _feed(a, 30.0, CLOSE, False)         # whale buy em T == close
    _feed(a, 40.0, CLOSE + 10, True)     # whale sell depois (fora)
    _feed(a, 0.1, CLOSE + 20, True)      # retail sell depois (fora)

    m = _metrics(a)
    of = m["order_flow"]

    assert m["cvd_status"] == "CUT_AT_CLOSE"
    # Fronteira ATUAL da janela detalhada: start_ms <= ts <= now_ms.
    # Por isso o trade de 30.0 em T == close entra na janela. O corte
    # proposto dos acumulados usa T < close; a divergencia fica pendente
    # e este teste nao exige mudanca da fronteira da janela.
    assert float(of["whale_buy_volume_window"]) == pytest.approx(33.0)
    assert float(of["whale_sell_volume_window"]) == pytest.approx(0.0)
    assert float(of["whale_delta_window"]) == pytest.approx(33.0)


def test_order_flow_sector_ratios_usam_setor_cortado():
    a = _novo()
    _feed(a, 3.0, CLOSE - 3000, False)   # whale buy antes
    _feed(a, 4.0, CLOSE - 2000, True)    # whale sell antes
    _feed(a, 30.0, CLOSE + 10, False)    # whale buy depois (fora)
    _feed(a, 10.0, CLOSE + 20, True)     # whale sell depois (fora)

    m = _metrics(a)
    ratios = m["order_flow"]["buy_sell_ratio"]["sector_ratios"]

    assert m["cvd_status"] == "CUT_AT_CLOSE"
    # sector_ratios vem do sector_flow acumulado. Com o corte proposto
    # T < close: whale buy=3 e sell=4 -> round(min(3/4, 10), 4) = 0.75.
    # Sem o corte, o resultado seria 33/14 = 2.3571.
    assert ratios["whale"] == pytest.approx(0.75)
    assert ratios["mid"] is None
    assert ratios["retail"] is None


def test_order_flow_sector_ratio_compra_sem_venda_e_none():
    a = _novo()
    _feed(a, 3.0, CLOSE - 3000, False)   # whale buy antes
    _feed(a, 0.5, CLOSE, False)          # mid buy em T == close (prova o corte)

    m = _metrics(a)
    ratios = m["order_flow"]["buy_sell_ratio"]["sector_ratios"]

    # Regra real de calculate_buy_sell_ratios: buy > 0 e sell == 0 -> None
    # (buy_only); nao ha divisao por zero.
    assert ratios["whale"] is None


def test_order_flow_window_e_acumulado_iguais_quando_mesma_populacao():
    a = _novo()
    _feed(a, 3.0, CLOSE - 3000, False)   # whale buy
    _feed(a, 4.0, CLOSE - 2000, True)    # whale sell
    _feed(a, 0.5, CLOSE - 1000, False)   # mid buy
    _feed(a, 0.5, CLOSE + 10, False)     # mid buy depois (prova o corte)

    m = _metrics(a)
    of = m["order_flow"]
    sf = m["sector_flow"]

    # Os trades de baleia estao todos antes do close e dentro da janela de
    # 1m. O trade mid posterior ao close e excluido dos dois lados, entao a
    # populacao de baleia da janela e do acumulado coincide exatamente.
    assert float(of["whale_buy_volume_window"]) == pytest.approx(float(sf["whale"]["buy"]))
    assert float(of["whale_sell_volume_window"]) == pytest.approx(float(sf["whale"]["sell"]))
    assert float(of["whale_delta_window"]) == pytest.approx(float(sf["whale"]["delta"]))


def test_corte_preserva_classificacao_original_apos_mudar_threshold():
    # Sobe threshold depois do processamento: 30.0 e 40.0 apos close ainda
    # precisam ser subtraidos como baleia no corte.
    a_alta = _novo()
    _feed(a_alta, 3.0, CLOSE - 3000, False)
    _feed(a_alta, 4.0, CLOSE - 2000, True)
    _feed(a_alta, 30.0, CLOSE + 10, False)
    _feed(a_alta, 40.0, CLOSE + 20, True)
    assert a_alta.update_config({"whale_threshold": 100.0}) is True

    m_alta = _metrics(a_alta)
    assert m_alta["cvd_status"] == "CUT_AT_CLOSE"
    assert float(m_alta["whale_buy_volume"]) == pytest.approx(3.0)
    assert float(m_alta["whale_sell_volume"]) == pytest.approx(4.0)
    assert float(m_alta["whale_delta"]) == pytest.approx(-1.0)

    # Baixa threshold depois do processamento: 1.5 e 1.0 apos close nao eram
    # baleia no processamento e nao podem ser subtraidos das baleias.
    a_baixa = _novo()
    _feed(a_baixa, 3.0, CLOSE - 3000, False)
    _feed(a_baixa, 4.0, CLOSE - 2000, True)
    _feed(a_baixa, 1.5, CLOSE + 10, False)
    _feed(a_baixa, 1.0, CLOSE + 20, True)
    assert a_baixa.update_config({"whale_threshold": 0.5}) is True

    m_baixa = _metrics(a_baixa)
    assert m_baixa["cvd_status"] == "CUT_AT_CLOSE"
    assert float(m_baixa["whale_buy_volume"]) == pytest.approx(3.0)
    assert float(m_baixa["whale_sell_volume"]) == pytest.approx(4.0)
    assert float(m_baixa["whale_delta"]) == pytest.approx(-1.0)


def test_corte_preserva_setor_original_apos_mudar_limites():
    a = _novo()
    _feed(a, 0.1, CLOSE - 3000, False)   # retail antes
    _feed(a, 0.5, CLOSE - 2000, True)    # mid antes
    _feed(a, 3.0, CLOSE - 1000, False)   # whale antes
    _feed(a, 0.15, CLOSE + 10, False)    # retail depois (fora)
    _feed(a, 0.8, CLOSE + 20, True)      # mid depois (fora)
    _feed(a, 30.0, CLOSE + 30, False)    # whale depois (fora)

    # Altera limites de setor depois do processamento; se houvesse
    # reclassificacao na cauda, 0.15/0.8/30.0 cairiam todos em mid.
    a._order_buckets = {
        "retail": (0.0, 0.05),
        "mid": (0.05, 100.0),
        "whale": (100.0, None),
    }

    m = _metrics(a)
    sf = m["sector_flow"]
    assert m["cvd_status"] == "CUT_AT_CLOSE"
    assert float(sf["retail"]["buy"]) == pytest.approx(0.1)
    assert float(sf["retail"]["sell"]) == pytest.approx(0.0)
    assert float(sf["mid"]["buy"]) == pytest.approx(0.0)
    assert float(sf["mid"]["sell"]) == pytest.approx(0.5)
    assert float(sf["whale"]["buy"]) == pytest.approx(3.0)
    assert float(sf["whale"]["sell"]) == pytest.approx(0.0)


@pytest.mark.parametrize("cenario", CENARIOS_INDISPONIVEIS)
def test_invariants_ok_falso_quando_baleia_indisponivel(cenario):
    m, _ = _cenario_indisponivel(cenario)
    assert m["invariants_ok"] is False


def test_invariants_ok_verdadeiro_quando_disponivel():
    m = _metrics_corte_setores()
    assert m["invariants_ok"] is True

