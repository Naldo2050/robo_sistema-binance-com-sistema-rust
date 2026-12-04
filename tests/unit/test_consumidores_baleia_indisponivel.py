"""Consumidores diante de baleia indisponivel (comportamento ATUAL).

Contrato proposto (Opcao 2), ainda NAO implementado para baleias/setores:
quando o corte no fechamento nao pode ser provado, as metricas trazem
cvd=None, cvd_status=UNAVAILABLE_*, sector_flow={} e NAO trazem as tres
chaves whale_buy_volume/whale_sell_volume/whale_delta.

Este arquivo NAO corrige producao. Ele apenas demonstra como cada consumidor
reage hoje ao payload indisponivel (A) e ao payload disponivel (B).

Categorias:
- [FALHA ESPERADA HOJE]: o consumidor fabrica zero/valor falso; a falha
  documenta o defeito que a correcao dos acumulados precisara tratar.
- [COMPORTAMENTO ATUAL ACEITAVEL]: o consumidor preserva ausencia/valores
  ou apenas usa defaults internos ja decididos (perfil), sem publicar mentira.

Nao existe contrato separado de status para baleias. O status usado e o
cvd_status existente; qualquer nome novo seria proposta, nao contrato.

Casos opcionais 6 e 7 foram incluidas porque a chamada e direta e ja tem
padrao em testes existentes. O caso 7 apenas documenta defaults 0.0 como
pendencia; nao exige mudanca.
"""

from copy import deepcopy

import pytest

from core.window_state import WindowState
from data_processing import data_handler
from data_processing.data_validator import DataValidator
from flow_analyzer.whale_score import WhaleAccumulationCalculator
from institutional.enricher import enrich_signal
from market_orchestrator.ai.ai_payload_builder import build_ai_input
from market_orchestrator.ai.payload_builder_compact import _build_flow
from market_orchestrator.windows.window_processor import _populate_window_state
from tests.golden.conftest import FakeClock

EPOCH_MS = 1_790_000_000_000
SYMBOL = "BTCUSDT"

UNAVAILABLE_STATUSES = [
    "UNAVAILABLE_CONSUMER_BEHIND",
    "UNAVAILABLE_RESET_AFTER_CLOSE",
    "UNAVAILABLE_TAIL_OVERFLOW",
]


def _flow_indisponivel(status="UNAVAILABLE_CONSUMER_BEHIND"):
    """Cenario A: baleia indisponivel, sem nenhuma chave whale_*."""
    return {
        "cvd": None,
        "cvd_status": status,
        "sector_flow": {},
    }


def _flow_disponivel():
    """Cenario B: baleia e setores disponiveis (regressao do normal)."""
    return {
        "cvd": -12.5,
        "cvd_status": "CUT_AT_CLOSE",
        "whale_buy_volume": 3.0,
        "whale_sell_volume": 4.0,
        "whale_delta": -1.0,
        "sector_flow": {
            "whale": {"buy": 3.0, "sell": 4.0, "delta": -1.0},
            "mid": {"buy": 0.2, "sell": 0.0, "delta": 0.2},
        },
    }


# ---------------------------------------------------------------------------
# 1. DataValidator
# ---------------------------------------------------------------------------


def _evento_validador(flow):
    return {
        "epoch_ms": 1_700_000_000_000,
        "timestamp": "2023-11-14T22:13:20Z",
        "delta": 1.0,
        "volume_total": 10.0,
        "volume_compra": 5.5,
        "volume_venda": 4.5,
        "preco_fechamento": 65000.0,
        "preco_abertura": 64900.0,
        "preco_maximo": 65100.0,
        "preco_minimo": 64800.0,
        "fluxo_continuo": deepcopy(flow),
    }


@pytest.mark.parametrize("status", UNAVAILABLE_STATUSES)
def test_data_validator_nao_inventa_baleia_indisponivel(status):
    """[COMPORTAMENTO ATUAL ACEITAVEL] A nao pode virar whale_delta=0."""
    evento = _evento_validador(_flow_indisponivel(status))

    resultado = DataValidator(
        min_absorption_index=0.02,
        max_orderbook_change=0.3,
    ).validate_and_clean(evento)

    assert resultado is not None
    fluxo = resultado["fluxo_continuo"]
    assert fluxo["cvd"] is None
    assert fluxo["cvd_status"] == status
    assert fluxo["sector_flow"] == {}
    for chave in ("whale_buy_volume", "whale_sell_volume", "whale_delta"):
        assert chave not in fluxo
        assert chave not in resultado


def test_data_validator_preserva_baleia_disponivel():
    """[COMPORTAMENTO ATUAL ACEITAVEL] B nao pode mudar os valores de baleia."""
    evento = _evento_validador(_flow_disponivel())

    resultado = DataValidator(
        min_absorption_index=0.02,
        max_orderbook_change=0.3,
    ).validate_and_clean(evento)

    assert resultado is not None
    fluxo = resultado["fluxo_continuo"]
    assert fluxo["cvd"] == -12.5
    assert fluxo["cvd_status"] == "CUT_AT_CLOSE"
    assert fluxo["whale_buy_volume"] == 3.0
    assert fluxo["whale_sell_volume"] == 4.0
    assert fluxo["whale_delta"] == -1.0
    assert fluxo["sector_flow"] == _flow_disponivel()["sector_flow"]


# ---------------------------------------------------------------------------
# 2. enricher (linhas 2635-2641)
# ---------------------------------------------------------------------------


def _evento_enricher(flow):
    """A/B + pistas reais para _build_whale_activity produzir True/1.

    Sem o cluster qualificado e sem absorption_analysis, a heuristica ja
    devolveria False/0 por ausencia de pista. O cluster e a absorcao abaixo
    fazem a deteccao real valer True/1; assim o zero forcado pelo bloco
    2635-2641 fica distinguivel de um zero real da heuristica.
    """
    fc = deepcopy(flow)
    fc["liquidity_heatmap"] = {
        "clusters": [
            {
                "trades_count": 600,
                "avg_trade_size": 0.005,
                "total_volume": 6.0,
            }
        ]
    }
    fc["absorption_analysis"] = {
        "current_absorption": {
            "index": 0.0,
            "flow_imbalance": 0.5,
        }
    }
    return {
        "epoch_ms": EPOCH_MS,
        "preco_fechamento": 65000.0,
        "fluxo_continuo": fc,
    }


@pytest.mark.parametrize(
    ("campo", "valor_heuristica"),
    [
        ("iceberg_activity", True),
        ("hidden_orders_detected", 1),
    ],
)
def test_enricher_baleia_indisponivel_nao_forca_zero(campo, valor_heuristica):
    """[FALHA ESPERADA HOJE] A nao pode forcar zero falso no enricher."""
    out = enrich_signal(_evento_enricher(_flow_indisponivel()))

    whale_activity = out.get("whale_activity")
    if whale_activity is None:
        return  # Indisponivel por ausencia de whale_activity (aceito)

    assert isinstance(whale_activity, dict)
    if campo not in whale_activity:
        return  # Indisponivel por ausencia do campo (aceito)

    valor = whale_activity[campo]
    if valor is None:
        return  # Indisponivel explicito via None (aceito)

    # Quando presente com valor, distingue a deteccao calculada para este
    # cenario (True / 1 em _build_whale_activity) do zero forcado (0).
    assert type(valor) is type(valor_heuristica) and valor == valor_heuristica


def test_enricher_baleia_disponivel_mantem_deteccao_real():
    """[COMPORTAMENTO ATUAL ACEITAVEL] B preserva a deteccao calculada."""
    out = enrich_signal(_evento_enricher(_flow_disponivel()))

    assert out["whale_activity"]["iceberg_activity"] is True
    assert out["whale_activity"]["hidden_orders_detected"] == 1


def test_enricher_baleia_zero_real_preserva_fix_4_2():
    """Quando whale_buy/sell=0.0 estao presentes, FIX 4.2 continua forcando 0."""
    flow_zero = {
        "cvd": 0.0,
        "cvd_status": "CUT_AT_CLOSE",
        "whale_buy_volume": 0.0,
        "whale_sell_volume": 0.0,
        "whale_delta": 0.0,
        "sector_flow": {},
    }
    out = enrich_signal(_evento_enricher(flow_zero))

    assert out["whale_activity"]["iceberg_activity"] == 0
    assert out["whale_activity"]["hidden_orders_detected"] == 0


# ---------------------------------------------------------------------------
# 3. ai_payload_builder (linhas 635-637)
# ---------------------------------------------------------------------------


def _payload_ai(flow):
    # skip_v2_compress=True isola o payload v1, onde ficam as linhas 635-637.
    # A compressao v2 poderia remover/reescrever o zero e mascarar o defeito.
    return build_ai_input(
        symbol=SYMBOL,
        signal={
            "tipo_evento": "ANALYSIS_TRIGGER",
            "timestamp": "2023-11-14T22:13:20Z",
            "epoch_ms": 1_700_000_000_000,
            "preco_fechamento": 65000.0,
        },
        enriched={
            "ohlc": {
                "open": 64900.0,
                "high": 65100.0,
                "low": 64800.0,
                "close": 65000.0,
                "vwap": 64950.0,
            }
        },
        flow_metrics=deepcopy(flow),
        historical_profile={},
        macro_context={},
        market_environment={},
        orderbook_data={},
        ml_features={},
        skip_v2_compress=True,
    )


@pytest.mark.parametrize(
    "campo",
    ["whale_delta", "whale_buy_vol", "whale_sell_vol"],
)
def test_ai_payload_builder_baleia_indisponivel_nao_vira_zero(campo):
    """[FALHA ESPERADA HOJE] A deve ficar ausente/None, nunca 0 falso."""
    payload = _payload_ai(_flow_indisponivel())

    whale_activity = payload.get("flow_context", {}).get("whale_activity", {})
    assert whale_activity.get(campo) is None


def test_ai_payload_builder_baleia_disponivel_preserva_valores():
    """[COMPORTAMENTO ATUAL ACEITAVEL] B preserva os tres valores."""
    payload = _payload_ai(_flow_disponivel())

    whale_activity = payload["flow_context"]["whale_activity"]
    assert whale_activity["whale_delta"] == -1.0
    assert whale_activity["whale_buy_vol"] == 3.0
    assert whale_activity["whale_sell_vol"] == 4.0


def test_ai_payload_builder_baleia_zero_real_preservado():
    """Zero real presente em flow_metrics continua publicado no payload."""
    flow_zero = {
        "cvd": 0.0,
        "cvd_status": "CUT_AT_CLOSE",
        "whale_buy_volume": 0.0,
        "whale_sell_volume": 0.0,
        "whale_delta": 0.0,
        "sector_flow": {},
    }
    payload = _payload_ai(flow_zero)

    whale_activity = payload["flow_context"]["whale_activity"]
    assert whale_activity["whale_delta"] == 0.0
    assert whale_activity["whale_buy_vol"] == 0.0
    assert whale_activity["whale_sell_vol"] == 0.0


# ---------------------------------------------------------------------------
# 4. data_handler: create_absorption_event / create_exhaustion_event
# ---------------------------------------------------------------------------


def _trades():
    return [
        {
            "p": 100.0 + (i % 7) * 0.25,
            "q": 0.25 + (i % 3) * 0.125,
            "T": EPOCH_MS + i * 250,
            "m": bool(i % 2),
        }
        for i in range(20)
    ]


def _absorcao(flow):
    return data_handler.create_absorption_event(
        _trades(),
        SYMBOL,
        flow_metrics=deepcopy(flow),
        time_manager=FakeClock(),
        event_epoch_ms=EPOCH_MS + 5_000,
    )


def _exaustao(flow):
    return data_handler.create_exhaustion_event(
        _trades(),
        SYMBOL,
        flow_metrics=deepcopy(flow),
        history_volumes=[0.125, 0.25, 0.375, 0.5, 0.625],
        time_manager=FakeClock(),
        event_epoch_ms=EPOCH_MS + 5_000,
    )


CRIADORES = [
    pytest.param(_absorcao, id="absorcao"),
    pytest.param(_exaustao, id="exaustao"),
]


@pytest.mark.parametrize("criar", CRIADORES)
@pytest.mark.parametrize("status", UNAVAILABLE_STATUSES)
def test_data_handler_preserva_fluxo_indisponivel(criar, status):
    """[COMPORTAMENTO ATUAL ACEITAVEL] A nao pode quebrar nem inventar baleia."""
    evento = criar(_flow_indisponivel(status))

    assert evento.get("tipo_evento") != "Erro"
    fluxo = evento["fluxo_continuo"]
    assert fluxo["cvd"] is None
    assert fluxo["cvd_status"] == status
    assert fluxo["sector_flow"] == {}
    for chave in ("whale_buy_volume", "whale_sell_volume", "whale_delta"):
        assert chave not in fluxo


@pytest.mark.parametrize("criar", CRIADORES)
def test_data_handler_preserva_fluxo_disponivel(criar):
    """[COMPORTAMENTO ATUAL ACEITAVEL] B nao pode quebrar nem alterar valores."""
    evento = criar(_flow_disponivel())

    assert evento.get("tipo_evento") != "Erro"
    fluxo = evento["fluxo_continuo"]
    assert fluxo["cvd"] == -12.5
    assert fluxo["cvd_status"] == "CUT_AT_CLOSE"
    assert fluxo["whale_buy_volume"] == 3.0
    assert fluxo["whale_sell_volume"] == 4.0
    assert fluxo["whale_delta"] == -1.0
    assert fluxo["sector_flow"] == _flow_disponivel()["sector_flow"]


# ---------------------------------------------------------------------------
# 5. payload_builder_compact (linhas 629-645)
# ---------------------------------------------------------------------------


def test_payload_builder_compact_omite_setor_e_cvd_indisponiveis():
    """[COMPORTAMENTO ATUAL ACEITAVEL] setor vazio e cvd None sao omitidos."""
    flow = _build_flow({"fluxo_continuo": _flow_indisponivel()})

    assert "cvd_4h" not in flow
    assert "sf_w_4h" not in flow
    assert "sf_r_4h" not in flow


def test_payload_builder_compact_mantem_setor_e_cvd_disponiveis():
    """[COMPORTAMENTO ATUAL ACEITAVEL] B publica cvd e setor whale."""
    flow = _build_flow({"fluxo_continuo": _flow_disponivel()})

    assert flow["cvd_4h"] == -12.5
    assert flow["sf_w_4h"] == -1.0
    assert "sf_r_4h" not in flow


# ---------------------------------------------------------------------------
# 6. Opcional: whale_score
# ---------------------------------------------------------------------------


def test_whale_score_baleia_indisponivel_nao_quebra_e_flow_zero():
    """[COMPORTAMENTO ATUAL ACEITAVEL] A: flow score 0.0 sem aviso (pendencia)."""
    out = WhaleAccumulationCalculator().calculate(
        sector_flow={},
        orderbook_data={},
        absorption_data=None,
        derivatives_data={},
        onchain_data={},
        cvd=None,
    )

    flow = out["components"]["flow"]
    assert flow["score"] == 0.0
    assert flow["detail"] == {}
    assert "status" not in flow


# ---------------------------------------------------------------------------
# 7. Opcional: window_processor (linhas 355-388)
# ---------------------------------------------------------------------------


def test_window_processor_fluxo_indisponivel_fica_nos_defaults():
    """[COMPORTAMENTO ATUAL ACEITAVEL] A: defaults 0.0 (pendencia documentada)."""
    ws = WindowState()
    _populate_window_state(
        ws,
        {
            "ohlc": {
                "open": 64900.0,
                "high": 65100.0,
                "low": 64800.0,
                "close": 65000.0,
                "vwap": 64950.0,
            },
            "volume_total": 10.0,
            "num_trades": 20,
        },
        _flow_indisponivel(),
        {},
        {},
        5.5,
        4.5,
    )

    assert ws.flow.cvd == 0.0
    assert ws.flow.whale_buy == 0.0
    assert ws.flow.whale_sell == 0.0
    assert ws.flow.whale_delta == 0.0
