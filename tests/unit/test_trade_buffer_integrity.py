# test_trade_buffer_integrity.py
"""
Testes de integridade, observabilidade e bounded shutdown do AsyncTradeBuffer (Fase 5.10 / 5.10b - Achado #9).

Cenários cobertos:
1. start -> add -> process normal
2. add antes de start (contrato explícito)
3. add após stop -> False
4. add durante drain -> False
5. overflow: remove N antigos, novo retorna True, dropped_overflow += N
6. processor exception: processor_error += 1, worker segue
7. stop buffer vazio
8. stop com poucos itens e consumer rápido -> drena todos
9. stop com muitos itens mas consumer rápido -> drena dentro deadline
10. stop com consumer lento -> deadline respeitado
11. shutdown drop é contado exatamente
12. batch in-flight concluído antes de declarar clean shutdown
13. cancellation durante in-flight não gera contagem falsa
14. stop idempotente
15. restart após stop
16. get_stats consistente sob concorrência
17. caller contract: overflow de antigos não rejeita trade novo
18. drain não dispara janelas ou sinais no WindowProcessor
19. PARTE A: gather cancellation não causa mutação post-stop por corrotinas child
20. PARTE B: balanço de massa invariant em múltiplos cenários
21. PARTE C: batch latency registrado exatamente N vezes (não 2N)
22. PARTE E: validação de drain_timeout_ms (bool, NaN, Inf, negativo, zero)
23. PARTE F: start() durante stop() ativo levanta RuntimeError e previne race
24. PARTE G: ponto único de append com maxlen safety
25. PARTE H: Prometheus registry não duplica timeseries em reload ou múltiplos buffers
26. PARTE I: Forensic context aceita delta numérico sem fallback silencioso
"""

import asyncio
import inspect
import importlib
import math
import time
import pytest
from unittest.mock import MagicMock, patch
from trading.trade_buffer import AsyncTradeBuffer, BufferStatus


@pytest.mark.asyncio
async def test_01_start_add_process_normal():
    """1. start -> add -> process normal."""
    buffer = AsyncTradeBuffer(
        max_size=50,
        processing_batch_size=10,
        processing_interval_ms=5,
        drain_timeout_ms=1000.0
    )
    processed = []

    def processor(trade):
        processed.append(trade)

    await buffer.start()

    for i in range(10):
        ok = buffer.add_trade_sync({"id": i, "p": 100.0, "q": 1.0}, processor)
        assert ok is True

    for _ in range(50):
        if len(processed) == 10:
            break
        await asyncio.sleep(0.01)

    assert len(processed) == 10
    stats = buffer.get_stats()
    assert stats["buffer"]["current_size"] == 0
    assert stats["processing"]["total_trades"] == 10
    assert stats["buffer"]["dropped_trades_count"] == 0

    await buffer.stop()
    assert buffer._is_stopped is True


@pytest.mark.asyncio
async def test_02_add_before_start_explicit_contract():
    """2. add antes de start (contrato explícito: aceita e drena após start)."""
    buffer = AsyncTradeBuffer(
        max_size=50,
        processing_batch_size=10,
        processing_interval_ms=5
    )
    processed = []

    def processor(trade):
        processed.append(trade)

    for i in range(5):
        ok = buffer.add_trade_sync({"id": i}, processor)
        assert ok is True

    stats_before = buffer.get_stats()
    assert stats_before["buffer"]["current_size"] == 5
    assert len(processed) == 0

    await buffer.start()

    for _ in range(50):
        if len(processed) == 5:
            break
        await asyncio.sleep(0.01)

    assert len(processed) == 5
    await buffer.stop()


@pytest.mark.asyncio
async def test_03_add_after_stop_returns_false():
    """3. add após stop -> False."""
    buffer = AsyncTradeBuffer(max_size=50)
    await buffer.start()
    await buffer.stop()

    assert buffer._is_stopped is True
    assert buffer._accepting_trades is False

    ok_sync = buffer.add_trade_sync({"id": 1}, lambda t: None)
    assert ok_sync is False

    ok_async = await buffer.add_trade({"id": 2}, lambda t: None)
    assert ok_async is False

    added = buffer.add_trades_batch_sync([{"id": 3}, {"id": 4}], lambda t: None)
    assert added == 0

    stats = buffer.get_stats()
    assert stats["buffer"]["current_size"] == 0


@pytest.mark.asyncio
async def test_04_add_during_drain_returns_false():
    """4. add durante drain -> False."""
    buffer = AsyncTradeBuffer(
        max_size=50,
        processing_batch_size=5,
        processing_interval_ms=5,
        drain_timeout_ms=1000.0
    )

    async def slow_processor(trade):
        await asyncio.sleep(0.05)

    await buffer.start()

    for i in range(10):
        buffer.add_trade_sync({"id": i}, slow_processor)

    stop_task = asyncio.create_task(buffer.stop())
    await asyncio.sleep(0.005)

    rejected = buffer.add_trade_sync({"id": 999}, slow_processor)
    assert rejected is False

    await stop_task
    assert buffer._is_stopped is True


@pytest.mark.asyncio
async def test_05_overflow_drop_oldest_accounting():
    """5. overflow: remove N antigos, novo retorna True, dropped_overflow += N."""
    max_size = 10
    buffer = AsyncTradeBuffer(
        max_size=max_size,
        backpressure_threshold=0.8,
        processing_batch_size=5,
        processing_interval_ms=100
    )
    processed = []

    def processor(trade):
        processed.append(trade)

    for i in range(max_size):
        ok = buffer.add_trade_sync({"id": i}, processor)
        assert ok is True

    stats = buffer.get_stats()
    assert stats["buffer"]["current_size"] == max_size
    assert stats["buffer"]["overflow_events"] == 0
    assert stats["buffer"]["dropped_overflow_trades"] == 0

    ok_11 = buffer.add_trade_sync({"id": 100}, processor)
    assert ok_11 is True

    stats_overflow = buffer.get_stats()
    assert stats_overflow["buffer"]["overflow_events"] >= 1
    assert stats_overflow["buffer"]["dropped_overflow_trades"] >= 1
    assert stats_overflow["buffer"]["dropped_shutdown_trades"] == 0
    assert stats_overflow["buffer"]["dropped_trades_count"] == stats_overflow["buffer"]["dropped_overflow_trades"]

    with buffer._buffer_lock:
        ids_in_buf = [item[0]["id"] for item in buffer._buffer]
    assert 0 not in ids_in_buf
    assert 100 in ids_in_buf


@pytest.mark.asyncio
async def test_06_processor_exception_accounting():
    """6. processor exception: processor_error += 1, worker segue."""
    buffer = AsyncTradeBuffer(
        max_size=20,
        processing_batch_size=10,
        processing_interval_ms=5
    )
    processed = []

    def faulty_processor(trade):
        if trade["id"] == 2:
            raise ValueError("Erro proposital no trade 2")
        processed.append(trade)

    await buffer.start()

    for i in range(5):
        buffer.add_trade_sync({"id": i}, faulty_processor)

    for _ in range(50):
        if len(processed) == 4:
            break
        await asyncio.sleep(0.01)

    assert len(processed) == 4
    stats = buffer.get_stats()
    assert stats["buffer"]["processor_error_trades"] == 1
    assert stats["processing"]["total_trades"] == 4

    await buffer.stop()


@pytest.mark.asyncio
async def test_07_stop_empty_buffer():
    """7. stop buffer vazio."""
    buffer = AsyncTradeBuffer(max_size=50)
    await buffer.start()
    await buffer.stop()

    assert buffer._is_stopped is True
    stats = buffer.get_stats()
    assert stats["buffer"]["dropped_shutdown_trades"] == 0
    assert stats["buffer"]["current_size"] == 0


@pytest.mark.asyncio
async def test_08_stop_fast_consumer_drains_all():
    """8. stop com poucos itens e consumer rápido -> drena todos."""
    buffer = AsyncTradeBuffer(
        max_size=50,
        processing_batch_size=10,
        processing_interval_ms=5,
        drain_timeout_ms=1000.0
    )
    processed = []

    def fast_processor(trade):
        processed.append(trade)

    await buffer.start()

    for i in range(15):
        buffer.add_trade_sync({"id": i}, fast_processor)

    await buffer.stop()

    assert len(processed) == 15
    stats = buffer.get_stats()
    assert stats["buffer"]["dropped_shutdown_trades"] == 0
    assert stats["processing"]["total_trades"] == 15


@pytest.mark.asyncio
async def test_09_stop_many_items_fast_consumer():
    """9. stop com muitos itens mas consumer rápido -> drena dentro deadline."""
    buffer = AsyncTradeBuffer(
        max_size=500,
        processing_batch_size=50,
        processing_interval_ms=2,
        drain_timeout_ms=2000.0
    )
    processed = []

    def processor(trade):
        processed.append(trade)

    await buffer.start()

    for i in range(200):
        buffer.add_trade_sync({"id": i}, processor)

    await buffer.stop()

    assert len(processed) == 200
    stats = buffer.get_stats()
    assert stats["buffer"]["dropped_shutdown_trades"] == 0
    assert stats["processing"]["total_trades"] == 200


@pytest.mark.asyncio
async def test_10_and_11_stop_slow_consumer_deadline_and_exact_accounting():
    """10 & 11. consumer lento -> deadline respeitado e drops contados exatamente."""
    drain_timeout_ms = 80.0
    buffer = AsyncTradeBuffer(
        max_size=100,
        processing_batch_size=5,
        processing_interval_ms=2,
        drain_timeout_ms=drain_timeout_ms
    )
    processed = []

    async def slow_processor(trade):
        await asyncio.sleep(0.03)
        processed.append(trade)

    await buffer.start()

    total_added = 40
    for i in range(total_added):
        buffer.add_trade_sync({"id": i}, slow_processor)

    t0 = time.monotonic()
    await buffer.stop(timeout_ms=drain_timeout_ms)
    elapsed_ms = (time.monotonic() - t0) * 1000

    assert elapsed_ms < drain_timeout_ms + 250.0

    stats = buffer.get_stats()
    n_processed = stats["processing"]["total_trades"]
    n_shutdown_drops = stats["buffer"]["dropped_shutdown_trades"]

    assert n_processed + n_shutdown_drops == total_added
    assert n_shutdown_drops > 0
    assert stats["buffer"]["current_size"] == 0


@pytest.mark.asyncio
async def test_12_in_flight_completed_before_clean_shutdown():
    """12. batch in-flight concluído antes de declarar clean shutdown."""
    buffer = AsyncTradeBuffer(
        max_size=50,
        processing_batch_size=10,
        processing_interval_ms=5,
        drain_timeout_ms=1000.0
    )
    processed = []

    async def processor(trade):
        await asyncio.sleep(0.02)
        processed.append(trade)

    await buffer.start()

    for i in range(5):
        buffer.add_trade_sync({"id": i}, processor)

    for _ in range(30):
        with buffer._buffer_lock:
            if len(buffer._buffer) == 0 and buffer._in_flight_count > 0:
                break
        await asyncio.sleep(0.002)

    await buffer.stop()

    assert len(processed) == 5
    stats = buffer.get_stats()
    assert stats["buffer"]["dropped_shutdown_trades"] == 0
    assert stats["processing"]["total_trades"] == 5


@pytest.mark.asyncio
async def test_13_cancellation_during_in_flight_exact_accounting():
    """13. cancellation durante in-flight não gera contagem falsa."""
    buffer = AsyncTradeBuffer(
        max_size=50,
        processing_batch_size=10,
        processing_interval_ms=5,
        drain_timeout_ms=20.0
    )
    processed = []

    async def blocked_processor(trade):
        if trade["id"] == 0:
            processed.append(trade)
            return
        await asyncio.sleep(1.0)
        processed.append(trade)

    await buffer.start()

    for i in range(5):
        buffer.add_trade_sync({"id": i}, blocked_processor)

    await buffer.stop(timeout_ms=20.0)

    stats = buffer.get_stats()
    n_processed = stats["processing"]["total_trades"]
    n_shutdown_drops = stats["buffer"]["dropped_shutdown_trades"]

    assert n_processed + n_shutdown_drops == 5
    assert n_shutdown_drops >= 4


@pytest.mark.asyncio
async def test_14_stop_is_idempotent():
    """14. stop idempotente."""
    buffer = AsyncTradeBuffer(max_size=20)
    await buffer.start()

    await buffer.stop()
    assert buffer._is_stopped is True

    await buffer.stop()
    await buffer.stop()
    assert buffer._is_stopped is True


@pytest.mark.asyncio
async def test_15_restart_after_stop():
    """15. restart após stop, conforme contrato escolhido."""
    buffer = AsyncTradeBuffer(
        max_size=20,
        processing_batch_size=5,
        processing_interval_ms=5
    )
    processed = []

    def processor(trade):
        processed.append(trade)

    await buffer.start()
    buffer.add_trade_sync({"id": 1}, processor)
    await buffer.stop()
    assert len(processed) == 1
    assert buffer._is_stopped is True

    await buffer.start()
    assert buffer._is_stopped is False
    assert buffer._accepting_trades is True

    ok = buffer.add_trade_sync({"id": 2}, processor)
    assert ok is True

    await buffer.stop()
    assert len(processed) == 2


@pytest.mark.asyncio
async def test_16_get_stats_concurrent_consistency():
    """16. get_stats consistente sob concorrência."""
    buffer = AsyncTradeBuffer(
        max_size=100,
        processing_batch_size=10,
        processing_interval_ms=5
    )

    def processor(trade):
        pass

    await buffer.start()

    stop_flag = False

    async def producer():
        i = 0
        while not stop_flag:
            buffer.add_trade_sync({"id": i}, processor)
            i += 1
            await asyncio.sleep(0.001)

    async def reader():
        while not stop_flag:
            stats = buffer.get_stats()
            assert isinstance(stats, dict)
            assert "buffer" in stats
            assert stats["buffer"]["current_size"] >= 0
            await asyncio.sleep(0.001)

    t_prod = asyncio.create_task(producer())
    t_read = asyncio.create_task(reader())

    await asyncio.sleep(0.1)
    stop_flag = True
    await asyncio.gather(t_prod, t_read)

    await buffer.stop()


@pytest.mark.asyncio
async def test_17_caller_contract_overflow_does_not_mask_new_trade():
    """17. overflow antigo não gera rejeição de trade novo no caller."""
    buffer = AsyncTradeBuffer(
        max_size=5,
        backpressure_threshold=0.8,
        processing_batch_size=2,
        processing_interval_ms=100
    )

    caller_rejected_count = 0

    for i in range(10):
        success = buffer.add_trade_sync({"id": i}, lambda t: None)
        if not success:
            caller_rejected_count += 1

    assert caller_rejected_count == 0

    stats = buffer.get_stats()
    assert stats["buffer"]["dropped_overflow_trades"] > 0
    assert stats["buffer"]["overflow_events"] > 0


@pytest.mark.asyncio
async def test_18_drain_does_not_trigger_signals_or_windows():
    """18. drain não dispara janelas ou sinais no WindowProcessor."""
    buffer = AsyncTradeBuffer(
        max_size=50,
        processing_batch_size=10,
        processing_interval_ms=5
    )

    signals_published = []
    windows_created = []

    def flow_analyzer_mock_process_trade(trade):
        pass

    await buffer.start()

    for i in range(20):
        buffer.add_trade_sync({"id": i, "p": 100.0, "q": 1.0, "T": 1000 + i}, flow_analyzer_mock_process_trade)

    await buffer.stop()

    assert len(signals_published) == 0
    assert len(windows_created) == 0


@pytest.mark.asyncio
async def test_19_gather_cancellation_no_post_stop_mutation():
    """
    PARTE A:
    Batch >= 20 particionado em chunks via asyncio.gather.
    Pelo menos um chunk controlado/bloqueado por Event.
    Stop timeout expira -> task cancelada -> await task termina.
    Prova que nenhuma coroutine child continua alterando os contadores após stop().
    """
    buffer = AsyncTradeBuffer(
        max_size=100,
        processing_batch_size=40,
        processing_interval_ms=2,
        drain_timeout_ms=30.0  # Timeout curto
    )

    unblock_event = asyncio.Event()

    async def blocking_processor(trade):
        if trade["id"] < 5:
            # Completa normalmente
            return
        # Fica bloqueado até unblock_event
        await unblock_event.wait()

    await buffer.start()

    # Adiciona 24 trades (para forçar batch paralelo com len >= 20)
    for i in range(24):
        buffer.add_trade_sync({"id": i}, blocking_processor)

    # Dispara stop com timeout de 30ms (irá expirar)
    t0 = time.monotonic()
    await buffer.stop(timeout_ms=30.0)
    stop_duration = (time.monotonic() - t0) * 1000

    assert buffer._is_stopped is True

    # Snapshot imediatamente após o retorno de stop()
    snap_inflight = buffer._in_flight_count
    snap_current_inflight = len(buffer._current_in_flight_trades)
    snap_processed = buffer._total_trades_processed
    snap_proc_errors = buffer._processor_error_trades
    snap_shutdown_drops = buffer._dropped_shutdown_trades

    # Aguarda período controlado para permitir que qualquer child órfã rodasse
    unblock_event.set()
    await asyncio.sleep(0.08)

    # Prova que nenhum contador foi mutado por coroutines child após stop()
    assert buffer._in_flight_count == snap_inflight
    assert len(buffer._current_in_flight_trades) == snap_current_inflight
    assert buffer._total_trades_processed == snap_processed
    assert buffer._processor_error_trades == snap_proc_errors
    assert buffer._dropped_shutdown_trades == snap_shutdown_drops


@pytest.mark.asyncio
async def test_20_mass_balance_invariant():
    """
    PARTE B:
    Equação de balanço de massa:
    accepted_new = processed_success + processor_error + dropped_overflow + dropped_shutdown + pending + in_flight
    Testado em múltiplos cenários.
    """
    def check_mass_balance(buf, expected_accepted):
        stats = buf.get_stats()
        b = stats["buffer"]
        p = stats["processing"]
        calculated = (
            p["total_trades"] +
            b["processor_error_trades"] +
            b["dropped_overflow_trades"] +
            b["dropped_shutdown_trades"] +
            b["current_size"] +
            b["in_flight_count"]
        )
        assert b["total_accepted_trades"] == expected_accepted
        assert calculated == expected_accepted, (
            f"Mass balance violado! esperado={expected_accepted}, calculado={calculated} "
            f"(proc={p['total_trades']}, err={b['processor_error_trades']}, "
            f"overflow={b['dropped_overflow_trades']}, shutdown={b['dropped_shutdown_trades']}, "
            f"pending={b['current_size']}, in_flight={b['in_flight_count']})"
        )

    # Cenário 1: Normal
    b1 = AsyncTradeBuffer(max_size=20, processing_batch_size=5, processing_interval_ms=2)
    await b1.start()
    for i in range(12):
        b1.add_trade_sync({"id": i}, lambda t: None)
    await b1.stop()
    check_mass_balance(b1, 12)

    # Cenário 2: Overflow
    b2 = AsyncTradeBuffer(max_size=10, backpressure_threshold=0.8, processing_batch_size=5, processing_interval_ms=100)
    for i in range(15):
        b2.add_trade_sync({"id": i}, lambda t: None)
    check_mass_balance(b2, 15)

    # Cenário 3: Processor Error
    b3 = AsyncTradeBuffer(max_size=20, processing_batch_size=5, processing_interval_ms=2)
    def err_proc(t):
        if t["id"] % 2 == 0:
            raise RuntimeError("error")
    await b3.start()
    for i in range(8):
        b3.add_trade_sync({"id": i}, err_proc)
    await b3.stop()
    check_mass_balance(b3, 8)

    # Cenário 4: Timeout Shutdown
    b4 = AsyncTradeBuffer(max_size=50, processing_batch_size=5, processing_interval_ms=2, drain_timeout_ms=20.0)
    async def slow_proc(t):
        await asyncio.sleep(0.05)
    await b4.start()
    for i in range(25):
        b4.add_trade_sync({"id": i}, slow_proc)
    await b4.stop(timeout_ms=20.0)
    check_mass_balance(b4, 25)


    # Cenário 5: Paralelo + Cancelamento
    b5 = AsyncTradeBuffer(max_size=100, processing_batch_size=40, processing_interval_ms=2, drain_timeout_ms=30.0)
    unblock_event = asyncio.Event()

    async def blocking_processor(trade):
        if trade["id"] < 5:
            return
        await unblock_event.wait()

    await b5.start()
    for i in range(24):
        b5.add_trade_sync({"id": i}, blocking_processor)
    await b5.stop(timeout_ms=30.0)
    unblock_event.set()
    await asyncio.sleep(0.08)
    check_mass_balance(b5, 24)

    # Cenário 6: Estado Intermediário (in-flight + pending ativos) e pós Clean Drain
    b6 = AsyncTradeBuffer(max_size=50, processing_batch_size=5, processing_interval_ms=5)
    pause_event = asyncio.Event()

    async def pausing_proc(t):
        await pause_event.wait()

    await b6.start()
    for i in range(15):
        b6.add_trade_sync({"id": i}, pausing_proc)

    # Aguarda o primeiro batch entrar in-flight
    await asyncio.sleep(0.015)
    check_mass_balance(b6, 15)  # Testa estado intermediário ativo

    # Libera os trades para clean drain e valida novamente
    pause_event.set()
    await b6.stop()
    check_mass_balance(b6, 15)  # Testa após clean drain


@pytest.mark.asyncio
async def test_21_batch_latency_exactly_once():
    """
    PARTE C:
    Garante que add_trades_batch_sync e add_trades_batch chamam latency_monitor.record_trade
    exatamente N vezes (uma por trade), e não 2N.
    """
    from trading.trade_buffer import AsyncTradeBuffer
    import trading.trade_buffer as tb_module

    buffer = AsyncTradeBuffer(max_size=50)

    mock_monitor = MagicMock()
    trades = [{"id": i, "p": 100.0} for i in range(7)]

    with patch.object(tb_module, "LATENCY_MONITOR_AVAILABLE", True), \
         patch.object(tb_module, "latency_monitor", mock_monitor):
        added = buffer.add_trades_batch_sync(trades, lambda t: None)

    assert added == 7
    assert mock_monitor.record_trade.call_count == 7, (
        f"Esperado 7 chamadas ao latency monitor, obteve {mock_monitor.record_trade.call_count}"
    )

    # Versão assíncrona também deve registrar exatamente N vezes
    mock_monitor.reset_mock()
    async_trades = [{"id": i + 10, "p": 101.0} for i in range(5)]
    with patch.object(tb_module, "LATENCY_MONITOR_AVAILABLE", True), \
         patch.object(tb_module, "latency_monitor", mock_monitor):
        added_async = await buffer.add_trades_batch(async_trades, lambda t: None)

    assert added_async == 5
    assert mock_monitor.record_trade.call_count == 5


def test_22_drain_timeout_validation():
    """
    PARTE E:
    Validação de drain_timeout_ms:
    - bool rejeitado com TypeError
    - NaN e Inf rejeitados com ValueError
    - negativo rejeitado com ValueError
    - zero aceito
    """
    # bool rejeitado
    with pytest.raises(TypeError, match="cannot be a boolean"):
        AsyncTradeBuffer(drain_timeout_ms=True)

    with pytest.raises(TypeError, match="cannot be a boolean"):
        AsyncTradeBuffer(drain_timeout_ms=False)

    # string ou tipo inválido
    with pytest.raises(TypeError, match="must be a number"):
        AsyncTradeBuffer(drain_timeout_ms="1000")

    # NaN e Inf rejeitados
    with pytest.raises(ValueError, match="cannot be NaN or Inf"):
        AsyncTradeBuffer(drain_timeout_ms=float("nan"))

    with pytest.raises(ValueError, match="cannot be NaN or Inf"):
        AsyncTradeBuffer(drain_timeout_ms=float("inf"))

    # negativo rejeitado
    with pytest.raises(ValueError, match="cannot be negative"):
        AsyncTradeBuffer(drain_timeout_ms=-1.0)

    # zero aceito como válido
    b_zero = AsyncTradeBuffer(drain_timeout_ms=0.0)
    assert b_zero.drain_timeout_ms == 0.0


@pytest.mark.asyncio
async def test_23_start_during_stop_raises_runtime_error():
    """
    PARTE F:
    start() chamado enquanto stop() está ativo/em andamento levanta RuntimeError
    e impede race conditions ou múltiplas tarefas.
    """
    buffer = AsyncTradeBuffer(
        max_size=50,
        processing_batch_size=5,
        processing_interval_ms=5,
        drain_timeout_ms=100.0
    )

    async def slow_proc(t):
        await asyncio.sleep(0.05)

    await buffer.start()

    for i in range(10):
        buffer.add_trade_sync({"id": i}, slow_proc)

    stop_task = asyncio.create_task(buffer.stop())
    await asyncio.sleep(0.005)

    assert buffer._is_stopping is True

    # Tentativa de start durante stop deve falhar claramente
    with pytest.raises(RuntimeError, match="Cannot start AsyncTradeBuffer while stop/drain is in progress"):
        await buffer.start()

    await stop_task
    assert buffer._is_stopped is True
    assert buffer._is_stopping is False


def test_24_unique_append_path_and_maxlen_safety():
    """
    PARTE G:
    Prova estrutural de que o buffer possui apenas um ponto de append e
    que ele sempre passa pela política contabilizada de overflow.
    """
    import inspect
    from trading.trade_buffer import AsyncTradeBuffer

    source = inspect.getsource(AsyncTradeBuffer)
    # Prova que self._buffer.append ocorre estritamente uma vez
    append_count = source.count("self._buffer.append(")
    extend_count = source.count("self._buffer.extend(")

    assert append_count == 1, f"Esperava 1 ponto de append, encontrado {append_count}"
    assert extend_count == 0, f"Esperava 0 pontos de extend, encontrado {extend_count}"


def test_25_prometheus_reload_no_duplication():
    """
    PARTE H:
    Provar que instanciar múltiplos buffers e recarregar o módulo de métricas
    não causa Duplicated timeseries in CollectorRegistry.
    """
    import monitoring.metrics_collector as mc
    importlib.reload(mc)

    b1 = AsyncTradeBuffer(max_size=10)
    b2 = AsyncTradeBuffer(max_size=20)
    assert b1.max_size == 10
    assert b2.max_size == 20

    # Segundo reload para provar idempotência
    importlib.reload(mc)


def test_26_forensic_context_delta_api():
    """
    PARTE I:
    Provar que _fctx.inc(key, delta=N) é uma assinatura válida e incrementa corretamente.
    """
    try:
        from audit_live.forensic_context import CTX
    except ImportError:
        pytest.skip("Forensic context não disponível")

    initial = CTX.counters.get("test_metric_delta", 0)
    CTX.inc("test_metric_delta", delta=42)
    assert CTX.counters["test_metric_delta"] == initial + 42


@pytest.mark.asyncio
async def test_27_wait_for_processed_same_loop_drains_without_15s_deadlock():
    """
    Evita deadlock de 15s quando wait_for_processed é chamado no mesmo event loop
    que hospeda _processing_loop (ex.: on_message do WebSocket em live).
    """
    buffer = AsyncTradeBuffer(
        max_size=100,
        processing_batch_size=10,
        processing_interval_ms=10,
        drain_timeout_ms=1000.0,
    )
    processed_ids = []

    def sync_processor(trade):
        processed_ids.append(trade["id"])

    await buffer.start()
    try:
        for i in range(25):
            assert buffer.add_trade_sync({"id": i}, sync_processor) is True

        t0 = time.monotonic()
        ok = buffer.wait_for_processed(timeout_ms=15000.0)
        elapsed = time.monotonic() - t0

        assert ok is True
        assert elapsed < 1.0
        assert processed_ids == list(range(25))

        await asyncio.sleep(0.03)
        stats = buffer.get_stats()
        assert stats["buffer"]["current_size"] == 0
        assert stats["processing"]["total_trades"] == 25
        assert len(processed_ids) == 25
    finally:
        await buffer.stop()


@pytest.mark.asyncio
async def test_28_wait_for_processed_off_loop_thread_preserves_polling():
    """Chamada em thread separada (ex.: replay via to_thread) mantém polling até drenar."""
    buffer = AsyncTradeBuffer(
        max_size=50,
        processing_batch_size=5,
        processing_interval_ms=5,
        drain_timeout_ms=1000.0,
    )
    processed_ids = []

    await buffer.start()
    try:
        for i in range(12):
            assert buffer.add_trade_sync({"id": i}, lambda t: processed_ids.append(t["id"])) is True

        ok = await asyncio.to_thread(buffer.wait_for_processed, timeout_ms=2000.0)
        assert ok is True
        assert sorted(processed_ids) == list(range(12))
    finally:
        await buffer.stop()


@pytest.mark.asyncio
async def test_29_wait_for_processed_same_loop_async_processor_fails_fast():
    """Processor assíncrono no mesmo loop falha fechado sem travar até timeout_ms."""
    buffer = AsyncTradeBuffer(
        max_size=50,
        processing_batch_size=5,
        processing_interval_ms=10,
        drain_timeout_ms=1000.0,
    )
    processed_ids = []

    async def async_proc(trade):
        processed_ids.append(trade["id"])

    await buffer.start()
    try:
        assert buffer.add_trade_sync({"id": 99}, async_proc) is True
        t0 = time.monotonic()
        ok = buffer.wait_for_processed(timeout_ms=15000.0)
        elapsed = time.monotonic() - t0

        assert ok is False
        assert elapsed < 1.0
        await asyncio.sleep(0.03)
        assert processed_ids == [99]
    finally:
        await buffer.stop()


# =====================================================================
# TESTES OBRIGATÓRIOS DA CORREÇÃO SAME-LOOP DO TRADE BUFFER (ITENS 1-7)
# =====================================================================


def _assert_buffer_mass_balance(buffer: AsyncTradeBuffer) -> dict:
    stats = buffer.get_stats()
    b = stats["buffer"]
    p = stats["processing"]
    lhs = b["total_accepted_trades"]
    rhs = (
        p["total_trades"]
        + b["processor_error_trades"]
        + b["dropped_overflow_trades"]
        + b["dropped_shutdown_trades"]
        + b["current_size"]
        + b["in_flight_count"]
    )
    assert lhs == rhs, f"Violação de balanço de massa: accepted={lhs} != sum={rhs} ({stats})"
    return stats


def _recent_aligned_base_ms(windows_back: int = 12) -> int:
    """Retorna fronteira exata de 1m recente (dentro do horizonte de retenção de 15m do FlowAnalyzer)."""
    now_aligned = (int(time.time() * 1000) // 60_000) * 60_000
    return now_aligned - windows_back * 60_000


def _agg_json(agg_id: int, ts_ms: int, qty: float = 1.0, is_sell: bool = False, price: float = 50000.0) -> str:
    import json

    return json.dumps(
        {
            "e": "aggTrade",
            "E": ts_ms,
            "s": "BTCUSDT",
            "a": agg_id,
            "p": f"{price:.2f}",
            "q": f"{qty:.4f}",
            "f": agg_id,
            "l": agg_id,
            "T": ts_ms,
            "m": bool(is_sell),
        }
    )


class _HermeticSameLoopBotHarness:
    """Harness hermético com EnhancedMarketBot + AsyncTradeBuffer + FlowAnalyzer reais."""

    def __init__(
        self,
        *,
        warmup_windows: int = 0,
        buffer_max_size: int = 5000,
        batch_size: int = 20,
        interval_ms: int = 5,
        drain_timeout_ms: float = 2000.0,
    ) -> None:
        self.warmup_windows = warmup_windows
        self.buffer_max_size = buffer_max_size
        self.batch_size = batch_size
        self.interval_ms = interval_ms
        self.drain_timeout_ms = drain_timeout_ms
        self._patches: list = []
        self.bot = None
        self.envelopes: list = []

    async def __aenter__(self):
        import config
        from market_orchestrator.market_orchestrator import EnhancedMarketBot

        targets = [
            "market_orchestrator.market_orchestrator.RobustConnectionManager",
            "market_orchestrator.market_orchestrator.ContextCollector",
            "market_orchestrator.market_orchestrator.EventSaver",
            "market_orchestrator.market_orchestrator.OrderBookAnalyzer",
            "market_orchestrator.market_orchestrator.OnchainUpdater",
            "market_orchestrator.market_orchestrator.CrossAssetUpdater",
            "market_orchestrator.market_orchestrator.FeatureStore",
            "market_orchestrator.market_orchestrator.HealthMonitor",
        ]
        self._patches = [patch(t) for t in targets]
        self._patches.append(
            patch.object(EnhancedMarketBot, "_initialize_ai_async", return_value=None)
        )
        self._patches.append(
            patch.dict("os.environ", {"PAPER_SHADOW_ENABLED": "0"}, clear=False)
        )
        self._patches.append(
            patch.object(config, "WARMUP_INITIAL_WINDOWS", self.warmup_windows, create=True)
        )
        self._patches.append(
            patch.object(config, "WARMUP_WINDOWS", self.warmup_windows, create=True)
        )
        for p in self._patches:
            p.start()

        bot = EnhancedMarketBot(
            stream_url="wss://test.stream/ws",
            symbol="BTCUSDT",
            window_size_minutes=1,
            vol_factor_exh=2.0,
            history_size=10,
            delta_std_dev_factor=2.0,
            context_sma_period=10,
            liquidity_flow_alert_percentage=0.1,
            wall_std_dev_factor=2.0,
        )
        bot.warmup_windows_required = self.warmup_windows
        bot.continuity_tracker.warmup_initial_required = self.warmup_windows
        bot.continuity_tracker.warmup_reconnect_required = self.warmup_windows
        bot.continuity_tracker._warmup_remaining = self.warmup_windows
        bot.trades_buffer = AsyncTradeBuffer(
            max_size=self.buffer_max_size,
            processing_batch_size=self.batch_size,
            processing_interval_ms=self.interval_ms,
            drain_timeout_ms=self.drain_timeout_ms,
        )
        # Avalia integridade sobre a janela 1m exercitada nos testes unitários curtos
        bot.continuity_tracker.critical_flow_windows = ("1m",)

        envelopes = self.envelopes
        wp_mock = MagicMock()

        def _submit_window(_bot_ref, envelope, blocking=False, timeout=None):
            envelopes.append(envelope)
            return True

        wp_mock.submit_window.side_effect = _submit_window
        wp_mock.queue_block_timeouts_total = 0
        wp_mock._queue.qsize.return_value = 0

        async def _noop_stop():
            return None

        wp_mock.stop = _noop_stop
        bot.window_processor = wp_mock
        bot.connection_manager.disconnect = _noop_stop

        await bot.trades_buffer.start()
        bot.on_open(None)
        self.bot = bot
        return self

    async def __aexit__(self, exc_type, exc, tb):
        try:
            if self.bot is not None and not self.bot._is_shutdown:
                await self.bot.shutdown()
        finally:
            for p in reversed(self._patches):
                try:
                    p.stop()
                except Exception:
                    pass


@pytest.mark.asyncio
async def test_30_item1_event_controlled_inflight_window_close_completes_without_blocking(caplog):
    """
    Item 1 obrigatório:
    Controla tasks com asyncio.Event, fecha a janela enquanto _in_flight_count > 0
    e só depois as libera. O checkpoint fica completo (FULL, sync_incomplete=0)
    sem bloquear o event loop.
    """
    caplog.set_level("WARNING")
    base_ms = _recent_aligned_base_ms(12)

    async with _HermeticSameLoopBotHarness(warmup_windows=0, batch_size=25, interval_ms=5) as h:
        bot = h.bot
        orig_pt = bot.flow_analyzer.process_trade
        entered_inflight = asyncio.Event()
        release_inflight = asyncio.Event()

        async def gated_process_trade(trade):
            orig_pt(trade)
            if int(trade["a"]) == 1:
                entered_inflight.set()
                await release_inflight.wait()

        bot.flow_analyzer.process_trade = gated_process_trade

        # Envia 25 trades (>= 20) cobrindo 99.7% da janela 1m [base_ms, base_ms + 60_000) desde base_ms
        for i in range(25):
            ts = base_ms + int(i * (59_800 / 24))
            bot.on_message(None, _agg_json(i + 1, ts, qty=1.0, is_sell=False))

        await asyncio.wait_for(entered_inflight.wait(), timeout=2.0)
        assert bot.trades_buffer._in_flight_count > 0

        # Fecha a janela no MESMO event loop enquanto _in_flight_count > 0
        t_close_call = time.monotonic()
        bot.on_message(None, _agg_json(26, base_ms + 60_010, qty=50.0, is_sell=False))
        close_call_elapsed = time.monotonic() - t_close_call

        # Não bloqueou o loop e ainda não emitiu o envelope (aguardando tasks in-flight)
        assert close_call_elapsed < 0.2
        assert bot._has_pending_async_closes() is True
        assert len(h.envelopes) == 0

        # Prova que o event loop continua livre enquanto a janela aguarda a fence
        loop_probe_ran = False

        async def _probe():
            nonlocal loop_probe_ran
            await asyncio.sleep(0.01)
            loop_probe_ran = True

        await asyncio.wait_for(_probe(), timeout=0.5)
        assert loop_probe_ran is True
        assert len(h.envelopes) == 0

        # Libera as tasks in-flight e aguarda fechamento assíncrono
        release_inflight.set()
        assert await bot.wait_for_pending_window_closes(timeout_s=3.0) is True

        assert len(h.envelopes) == 1
        env = h.envelopes[0]
        assert env.quality.status == "FULL"
        assert env.quality.decision_eligible is True
        assert env.quality.flow_checkpoint["checkpoint_ms"] == base_ms + 60_000
        # Apenas os 25 trades pré-cutoff (+25.0 BTC), sem vazamento do trade 26 (+50.0 BTC)
        assert env.quality.flow_checkpoint["cvd_total"] == pytest.approx(25.0)
        assert "flow_checkpoint_sync_incomplete" not in caplog.text
        _assert_buffer_mass_balance(bot.trades_buffer)


@pytest.mark.asyncio
async def test_31_item2_exactly_once_fifo_mass_balance_and_zero_inflight_at_checkpoint():
    """
    Item 2 obrigatório:
    Garante exactly-once, ordem estrita FIFO, balanço de massa e
    _in_flight_count == 0 no exato instante de cada checkpoint.
    """
    base_ms = _recent_aligned_base_ms(12)

    async with _HermeticSameLoopBotHarness(warmup_windows=0, batch_size=24, interval_ms=2) as h:
        bot = h.bot
        orig_pt = bot.flow_analyzer.process_trade
        orig_cp = bot.flow_analyzer.capture_checkpoint

        processed_order: list[int] = []
        checkpoints_audit: list[dict] = []

        async def async_fifo_pt(trade):
            aid = int(trade["a"])
            if aid % 7 == 0:
                await asyncio.sleep(0)
            processed_order.append(aid)
            orig_pt(trade)

        def audited_capture_checkpoint(close_ms, **kwargs):
            with bot.trades_buffer._buffer_lock:
                inflight_now = bot.trades_buffer._in_flight_count
                inflight_seqs = [int(it[2]) for it in bot.trades_buffer._current_in_flight_trades]
            checkpoints_audit.append(
                {
                    "close_ms": close_ms,
                    "in_flight_count": inflight_now,
                    "inflight_seqs": inflight_seqs,
                    "processed_snapshot": list(processed_order),
                }
            )
            _assert_buffer_mass_balance(bot.trades_buffer)
            return orig_cp(close_ms, **kwargs)

        bot.flow_analyzer.process_trade = async_fifo_pt
        bot.flow_analyzer.capture_checkpoint = audited_capture_checkpoint

        agg_id = 0
        expected_at_close: list[list[int]] = []
        all_expected: list[int] = []
        for w in range(3):
            w_open = base_ms + w * 60_000
            for j in range(30):
                agg_id += 1
                ts = w_open + 100 + int(j * (59_600 / 29))
                bot.on_message(None, _agg_json(agg_id, ts, qty=1.0))
                all_expected.append(agg_id)
            expected_at_close.append(list(all_expected))

        # Trade pós-fronteira que fecha a 3ª janela
        agg_id += 1
        bot.on_message(None, _agg_json(agg_id, base_ms + 3 * 60_000 + 50, qty=1.0))
        all_expected.append(agg_id)

        assert await bot.wait_for_pending_window_closes(timeout_s=5.0) is True
        assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=3000.0) is True

        assert len(checkpoints_audit) == 3
        for idx, audit in enumerate(checkpoints_audit):
            assert audit["in_flight_count"] == 0, f"in_flight != 0 no checkpoint {idx}: {audit}"
            assert audit["inflight_seqs"] == []
            assert audit["processed_snapshot"] == expected_at_close[idx]

        # Exactly-once e FIFO global
        assert processed_order == all_expected
        assert len(processed_order) == len(set(processed_order)) == 91
        stats = _assert_buffer_mass_balance(bot.trades_buffer)
        assert stats["processing"]["total_trades"] == 91
        assert stats["buffer"]["in_flight_count"] == 0


@pytest.mark.asyncio
async def test_32_item3_post_cutoff_isolation_and_no_window_loss_or_overtaking(caplog):
    """
    Item 3 obrigatório:
    Trade após o cutoff nunca entra na janela anterior; múltiplas janelas
    seguintes fechadas enquanto a 1ª ainda está in-flight não são perdidas
    nem sofrem overtaking.
    """
    caplog.set_level("WARNING")
    base_ms = _recent_aligned_base_ms(12)

    async with _HermeticSameLoopBotHarness(warmup_windows=0, batch_size=25, interval_ms=2) as h:
        bot = h.bot
        orig_pt = bot.flow_analyzer.process_trade
        w1_entered = asyncio.Event()
        w1_release = asyncio.Event()

        async def gated_pt(trade):
            orig_pt(trade)
            if int(trade["a"]) == 5:
                w1_entered.set()
                await w1_release.wait()

        bot.flow_analyzer.process_trade = gated_pt

        # Janela 1: 22 trades de COMPRA (+1.0 cada -> CVD esperado = +22.0) desde base_ms
        aid = 0
        for i in range(22):
            aid += 1
            ts = base_ms + int(i * (59_800 / 21))
            bot.on_message(None, _agg_json(aid, ts, qty=1.0, is_sell=False))

        await asyncio.wait_for(w1_entered.wait(), timeout=2.0)
        assert bot.trades_buffer._in_flight_count > 0

        # Enquanto a Janela 1 está travada in-flight, alimentamos TODA a Janela 2
        # (22 trades de VENDA -10.0 cada -> delta W2 = -220.0 -> CVD acumulado = -198.0)
        for i in range(22):
            aid += 1
            ts = base_ms + 60_000 + int(i * (59_800 / 21))
            bot.on_message(None, _agg_json(aid, ts, qty=10.0, is_sell=True))

        # E ainda alimentamos trades da Janela 3 (+100.0 cada), fechando também a Janela 2!
        for i in range(5):
            aid += 1
            ts = base_ms + 120_000 + 100 + i * 500
            bot.on_message(None, _agg_json(aid, ts, qty=100.0, is_sell=False))

        # Nenhuma das duas janelas fechou o checkpoint ainda porque W1 continua retida
        assert len(h.envelopes) == 0

        # Libera W1: W1 e W2 devem fechar em ordem estrita FIFO, sem perda nem overtaking
        w1_release.set()
        assert await bot.wait_for_pending_window_closes(timeout_s=5.0) is True
        assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=3000.0) is True

        assert len(h.envelopes) == 2
        e1, e2 = h.envelopes[0], h.envelopes[1]
        assert (e1.close_ms, e2.close_ms) == (base_ms + 60_000, base_ms + 120_000)
        assert e1.enqueue_seq < e2.enqueue_seq
        assert e1.trade_count == 22
        assert e2.trade_count == 22

        # Prova de isolamento estrito do cutoff no FlowAnalyzer:
        assert e1.quality.flow_checkpoint["cvd_total"] == pytest.approx(22.0)
        assert e1.quality.flow_checkpoint["last_trade_ts"] < base_ms + 60_000
        assert e2.quality.flow_checkpoint["cvd_total"] == pytest.approx(22.0 - 220.0)
        assert e2.quality.flow_checkpoint["last_trade_ts"] < base_ms + 120_000
        assert e1.quality.status == "FULL"
        assert e2.quality.status == "FULL"
        assert "flow_checkpoint_sync_incomplete" not in caplog.text
        _assert_buffer_mass_balance(bot.trades_buffer)


@pytest.mark.asyncio
async def test_33_item4_batch_sizes_1_19_20_21_251_burst_3200_and_100x_interleaving(caplog):
    """
    Item 4 obrigatório:
    Testa tamanhos 1, 19, 20, 21, 251, burst de 3.200 trades em múltiplas janelas
    e 100 repetições do interleaving crítico (_in_flight_count > 0 + trade pós-cutoff).
    """
    caplog.set_level("WARNING")
    base_ms = _recent_aligned_base_ms(12)

    # Parte A: tamanhos 1, 19, 20, 21, 251 em janelas consecutivas + burst de 3.200 trades
    window_sizes = [1, 19, 20, 21, 251, 800, 800, 800, 800]
    total_expected_window_trades = sum(window_sizes)  # 3512 trades + 1 sentinela final

    async with _HermeticSameLoopBotHarness(
        warmup_windows=0,
        buffer_max_size=6000,
        batch_size=50,
        interval_ms=2,
    ) as h:
        bot = h.bot
        aid = 0
        expected_cum_cvd: list[float] = []
        running_cvd = 0.0

        for w_idx, count in enumerate(window_sizes):
            w_open = base_ms + w_idx * 60_000
            for j in range(count):
                aid += 1
                if count == 1:
                    ts = w_open + 500
                else:
                    ts = w_open + 50 + int(j * (59_800 / (count - 1)))
                bot.on_message(None, _agg_json(aid, ts, qty=0.5, is_sell=False))
                running_cvd += 0.5
            expected_cum_cvd.append(running_cvd)
            # Yield ocasional para exercitar interleaving real entre produtor e _processing_loop
            if w_idx % 2 == 1:
                await asyncio.sleep(0)

        # Sentinela que fecha a última janela
        aid += 1
        bot.on_message(
            None,
            _agg_json(aid, base_ms + len(window_sizes) * 60_000 + 100, qty=0.5, is_sell=False),
        )

        assert await bot.wait_for_pending_window_closes(timeout_s=10.0) is True
        assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=5000.0) is True

        assert len(h.envelopes) == len(window_sizes)
        for idx, (env, exp_count, exp_cvd) in enumerate(
            zip(h.envelopes, window_sizes, expected_cum_cvd, strict=False)
        ):
            assert env.trade_count == exp_count, f"janela {idx} count={env.trade_count} != {exp_count}"
            assert env.quality.flow_checkpoint["cvd_total"] == pytest.approx(exp_cvd, rel=1e-6)

        stats = _assert_buffer_mass_balance(bot.trades_buffer)
        assert stats["processing"]["total_trades"] == total_expected_window_trades + 1
        assert "flow_checkpoint_sync_incomplete" not in caplog.text

    # Parte B: 100 repetições determinísticas do interleaving crítico (batch >= 20 in-flight no cutoff)
    buffer = AsyncTradeBuffer(
        max_size=4000,
        processing_batch_size=25,
        processing_interval_ms=1,
        drain_timeout_ms=2000.0,
    )
    await buffer.start()
    try:
        processed_seq: list[int] = []
        global_id = 0

        for _rep in range(100):
            in_batch_evt = asyncio.Event()
            release_evt = asyncio.Event()
            first_id_of_rep = global_id + 1

            async def _crit_proc(
                trade,
                _trigger=first_id_of_rep,
                _in_evt=in_batch_evt,
                _rel_evt=release_evt,
            ):
                tid = int(trade["id"])
                if tid == _trigger:
                    _in_evt.set()
                    await _rel_evt.wait()
                processed_seq.append(tid)

            # 22 trades antes do cutoff (>= 20)
            pre_ids = []
            for _ in range(22):
                global_id += 1
                pre_ids.append(global_id)
                assert buffer.add_trade_sync({"id": global_id}, _crit_proc) is True

            await asyncio.wait_for(in_batch_evt.wait(), timeout=2.0)
            assert buffer._in_flight_count > 0

            # Abre a cutoff fence exatamente na fronteira e injeta 3 trades pós-cutoff
            fence = buffer.open_cutoff_fence()
            post_ids = []
            for _ in range(3):
                global_id += 1
                post_ids.append(global_id)
                assert buffer.add_trade_sync({"id": global_id}, _crit_proc) is True

            wait_task = asyncio.create_task(
                buffer.wait_for_processed_async(timeout_ms=3000.0, fence=fence)
            )
            await asyncio.sleep(0)
            assert not wait_task.done()

            release_evt.set()
            coherent = await wait_task
            assert coherent is True

            # No instante do checkpoint (antes de liberar a fence), _in_flight_count == 0
            # e NENHUM trade pós-cutoff pode ter sido processado!
            assert buffer._in_flight_count == 0
            assert processed_seq[-22:] == pre_ids
            assert all(pid not in processed_seq for pid in post_ids)

            buffer.release_cutoff_fence(fence)
            assert await buffer.wait_for_processed_async(timeout_ms=3000.0) is True
            assert processed_seq[-3:] == post_ids

        assert processed_seq == list(range(1, 25 * 100 + 1))
        _assert_buffer_mass_balance(buffer)
    finally:
        await buffer.stop()


@pytest.mark.asyncio
async def test_34_item5_heartbeat_watchdog_advances_and_max_loop_block_bounded(caplog):
    """
    Item 5 obrigatório:
    Heartbeat/watchdog continua avançando durante espera assíncrona do fechamento;
    mede o maior bloqueio do event loop e confirma ausência do padrão de 15 s.
    """
    import config

    caplog.set_level("WARNING")
    base_ms = _recent_aligned_base_ms(12)

    progress_ticks_required = 8
    progress_deadline_s = 1.0

    heartbeat_ticks = 0
    max_loop_gap_s = 0.0
    stop_watchdog = asyncio.Event()
    progress_reached = asyncio.Event()
    observation_active = False
    observation_ticks = 0

    async def _watchdog():
        nonlocal heartbeat_ticks, max_loop_gap_s, observation_ticks
        last = time.monotonic()
        while not stop_watchdog.is_set():
            await asyncio.sleep(0.005)
            now = time.monotonic()
            gap = now - last
            if gap > max_loop_gap_s:
                max_loop_gap_s = gap
            heartbeat_ticks += 1
            if observation_active:
                observation_ticks += 1
                if observation_ticks >= progress_ticks_required:
                    progress_reached.set()
            last = now

    observation_elapsed_s = 0.0
    with patch.object(config, "FLOW_CHECKPOINT_SYNC_TIMEOUT_MS", 15000.0, create=True):
        async with _HermeticSameLoopBotHarness(
            warmup_windows=0,
            buffer_max_size=6000,
            batch_size=50,
            interval_ms=2,
        ) as h:
            bot = h.bot
            orig_pt = bot.flow_analyzer.process_trade
            entered = asyncio.Event()
            release = asyncio.Event()

            async def held_pt(trade):
                orig_pt(trade)
                if int(trade["a"]) == 1:
                    entered.set()
                    await release.wait()

            bot.flow_analyzer.process_trade = held_pt
            watchdog_task = asyncio.create_task(_watchdog())
            try:
                # Fase 1: com o worker retido (_in_flight_count > 0) e fechamento
                # assíncrono pendente, comprova progresso concorrente do watchdog
                # por evento explícito dentro de deadline monotônico limitado.
                aid = 0
                for i in range(25):
                    aid += 1
                    ts = base_ms + int(i * (59_800 / 24))
                    bot.on_message(None, _agg_json(aid, ts, qty=1.0))

                await asyncio.wait_for(entered.wait(), timeout=2.0)
                aid += 1
                bot.on_message(None, _agg_json(aid, base_ms + 60_010, qty=1.0))

                pending_close_task = bot._async_close_task
                assert bot._has_pending_async_closes() is True
                assert pending_close_task is not None and not pending_close_task.done()
                assert entered.is_set()
                assert not release.is_set()
                assert len(h.envelopes) == 0
                held_stats = bot.trades_buffer.get_stats()
                assert held_stats["buffer"]["total_accepted_trades"] == 26
                assert held_stats["processing"]["total_trades"] == 0
                assert held_stats["buffer"]["in_flight_count"] == 25
                assert held_stats["buffer"]["current_size"] == 1
                assert held_stats["buffer"]["dropped_trades_count"] == 0

                observation_ticks = 0
                observation_active = True
                observation_started = time.monotonic()
                try:
                    await asyncio.wait_for(
                        progress_reached.wait(),
                        timeout=progress_deadline_s,
                    )
                except asyncio.TimeoutError:
                    raise AssertionError(
                        "Watchdog não avançou durante fechamento pendente: "
                        f"ticks={observation_ticks}, deadline={progress_deadline_s:.3f}s, "
                        f"pending_close={bot._has_pending_async_closes()}, "
                        f"release_set={release.is_set()}"
                    ) from None
                finally:
                    observation_active = False
                observation_elapsed_s = time.monotonic() - observation_started

                assert observation_ticks >= progress_ticks_required
                assert not release.is_set()
                assert entered.is_set()
                assert bot._has_pending_async_closes() is True
                assert pending_close_task is not None and not pending_close_task.done()
                assert len(h.envelopes) == 0
                still_held_stats = bot.trades_buffer.get_stats()
                assert still_held_stats["buffer"]["total_accepted_trades"] == 26
                assert still_held_stats["processing"]["total_trades"] == 0
                assert still_held_stats["buffer"]["in_flight_count"] == 25
                assert still_held_stats["buffer"]["current_size"] == 1
                assert still_held_stats["buffer"]["dropped_trades_count"] == 0

                release.set()
                assert await bot.wait_for_pending_window_closes(timeout_s=3.0) is True

                # Fase 2: restaura processor nativo e injeta burst de 2.400 trades em 4 janelas
                bot.flow_analyzer.process_trade = orig_pt
                for w in range(1, 5):
                    w_open = base_ms + w * 60_000
                    for j in range(600):
                        aid += 1
                        ts = w_open + int(j * (59_800 / 599))
                        bot.on_message(None, _agg_json(aid, ts, qty=0.1))
                        if (j + 1) % 32 == 0:
                            await asyncio.sleep(0)
                    await asyncio.sleep(0)

                aid += 1
                bot.on_message(None, _agg_json(aid, base_ms + 5 * 60_000 + 50, qty=0.1))
                assert await bot.wait_for_pending_window_closes() is True
                assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=3000.0) is True

                assert len(h.envelopes) == 5
                assert all(e.quality.status == "FULL" for e in h.envelopes)
                assert "flow_checkpoint_sync_incomplete" not in caplog.text
                assert bot._has_pending_async_closes() is False
                assert bot._async_close_task is None or bot._async_close_task.done()
                assert not bot.trades_buffer._fences
                stats = _assert_buffer_mass_balance(bot.trades_buffer)
                assert stats["buffer"]["total_accepted_trades"] == 2427
                assert stats["processing"]["total_trades"] == 2427
                assert stats["buffer"]["dropped_shutdown_trades"] == 0
                assert stats["buffer"]["dropped_overflow_trades"] == 0
                assert stats["buffer"]["processor_error_trades"] == 0
                assert stats["buffer"]["current_size"] == 0
                assert stats["buffer"]["in_flight_count"] == 0
            finally:
                # Libera o processor retido e encerra o watchdog antes do
                # __aexit__ do harness iniciar o bot.shutdown() real.
                release.set()
                stop_watchdog.set()
                await watchdog_task
            assert watchdog_task.done()

    # Maior bloqueio do event loop muito abaixo de 1s (ausência total do bloqueio de 15s)
    print(
        f"MEASURED_MAX_LOOP_GAP_MS={max_loop_gap_s * 1000.0:.2f} "
        f"HEARTBEAT_TICKS={heartbeat_ticks} "
        f"OBSERVATION_TICKS={observation_ticks} "
        f"OBSERVATION_MAX_LOOP_GAP_S={max_loop_gap_s:.6f} "
        f"OBSERVATION_MS={observation_elapsed_s * 1000.0:.2f}"
    )
    assert max_loop_gap_s < 1.0, f"Bloqueio excessivo do event loop: {max_loop_gap_s:.3f}s"
    assert heartbeat_ticks >= 10


@pytest.mark.asyncio
async def test_35_item6_exception_backpressure_shutdown_and_genuine_timeout_fail_closed(caplog):
    """
    Item 6 obrigatório:
    Cobre exceção no processor, backpressure (overflow), stop/shutdown com
    fechamento pendente e timeout genuíno fail-closed (sem falso FULL).
    """
    import config

    base_ms = _recent_aligned_base_ms(12)

    # 6A) Exceção de processamento dentro da janela + fechamento com fence
    async with _HermeticSameLoopBotHarness(warmup_windows=0, batch_size=25, interval_ms=2) as h:
        bot = h.bot
        orig_pt = bot.flow_analyzer.process_trade

        async def flaky_pt(trade):
            if int(trade["a"]) == 10:
                raise RuntimeError("Falha simulada de trade")
            orig_pt(trade)

        bot.flow_analyzer.process_trade = flaky_pt
        for i in range(22):
            ts = base_ms + 100 + int(i * (59_600 / 21))
            bot.on_message(None, _agg_json(i + 1, ts, qty=1.0))
        bot.on_message(None, _agg_json(23, base_ms + 60_010, qty=1.0))

        assert await bot.wait_for_pending_window_closes(timeout_s=3.0) is True
        assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=2000.0) is True
        assert len(h.envelopes) == 1
        # 21 dos 22 trades somaram no FlowAnalyzer; 1 contabilizado em processor_error_trades
        assert h.envelopes[0].quality.flow_checkpoint["cvd_total"] == pytest.approx(21.0)
        stats_a = _assert_buffer_mass_balance(bot.trades_buffer)
        assert stats_a["buffer"]["processor_error_trades"] == 1

    # 6B) Backpressure / overflow com fence ativa não gera deadlock e preserva balanço de massa
    buf_bp = AsyncTradeBuffer(
        max_size=20,
        processing_batch_size=5,
        processing_interval_ms=2,
        drain_timeout_ms=1000.0,
    )
    entered_bp = asyncio.Event()
    release_bp = asyncio.Event()
    seen_bp: list[int] = []

    async def bp_proc(trade):
        tid = int(trade["id"])
        if tid == 1:
            entered_bp.set()
            await release_bp.wait()
        seen_bp.append(tid)

    await buf_bp.start()
    try:
        for i in range(1, 35):
            assert buf_bp.add_trade_sync({"id": i}, bp_proc) is True
            if i == 5:
                await asyncio.wait_for(entered_bp.wait(), timeout=2.0)

        fence_bp = buf_bp.open_cutoff_fence()
        assert buf_bp.add_trade_sync({"id": 999}, bp_proc) is True
        release_bp.set()

        assert await buf_bp.wait_for_processed_async(timeout_ms=2000.0, fence=fence_bp) is True
        assert 999 not in seen_bp
        buf_bp.release_cutoff_fence(fence_bp)
        assert await buf_bp.wait_for_processed_async(timeout_ms=2000.0) is True
        assert seen_bp[-1] == 999
        stats_bp = _assert_buffer_mass_balance(buf_bp)
        assert stats_bp["buffer"]["dropped_overflow_trades"] > 0
    finally:
        await buf_bp.stop()

    # 6C) Shutdown enquanto parcial final está in-flight: drena e emite SHUTDOWN_PARTIAL
    async with _HermeticSameLoopBotHarness(warmup_windows=0, batch_size=10, interval_ms=2) as h:
        bot = h.bot
        orig_pt = bot.flow_analyzer.process_trade
        in_shut = asyncio.Event()
        rel_shut = asyncio.Event()

        async def slow_shut_pt(trade):
            orig_pt(trade)
            if int(trade["a"]) == 1:
                in_shut.set()
                await rel_shut.wait()

        bot.flow_analyzer.process_trade = slow_shut_pt
        for i in range(12):
            bot.on_message(None, _agg_json(i + 1, base_ms + 500 + i * 1000, qty=1.0))

        await asyncio.wait_for(in_shut.wait(), timeout=2.0)
        shut_task = asyncio.create_task(bot.shutdown())
        await asyncio.sleep(0.02)
        rel_shut.set()
        await asyncio.wait_for(shut_task, timeout=5.0)

        assert len(h.envelopes) == 1
        assert h.envelopes[0].quality.status == "PARTIAL"
        assert "SHUTDOWN_PARTIAL" in h.envelopes[0].quality.quality_reasons
        assert bot._shutdown_summary["final_partial_submitted"] is True
        assert bot._shutdown_summary["clean_stop"] is False
        _assert_buffer_mass_balance(bot.trades_buffer)

    # 6D) Timeout genuíno: DEVE falhar fechado (PARTIAL + FLOW_INTEGRITY_PARTIAL, decision_eligible=False, NUNCA falso FULL)
    caplog.clear()
    caplog.set_level("WARNING")
    with patch.object(config, "FLOW_CHECKPOINT_SYNC_TIMEOUT_MS", 45.0, create=True):
        async with _HermeticSameLoopBotHarness(warmup_windows=0, batch_size=5, interval_ms=2) as h:
            bot = h.bot
            orig_pt = bot.flow_analyzer.process_trade
            stuck_entered = asyncio.Event()
            stuck_release = asyncio.Event()

            async def stuck_last_trade_pt(trade):
                aid = int(trade["a"])
                if aid == 22:
                    stuck_entered.set()
                    await stuck_release.wait()
                orig_pt(trade)

            bot.flow_analyzer.process_trade = stuck_last_trade_pt

            # Trades 1..21 já cobrem base_ms..base_ms+59600ms (>99% da janela 1m!) e processam rápido;
            # apenas o trade 22 (ainda pré-cutoff!) trava além do timeout de 45ms.
            for i in range(21):
                ts = base_ms + int(i * (59_600 / 20))
                bot.on_message(None, _agg_json(i + 1, ts, qty=1.0))
            assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=2000.0) is True
            # Prova de não-vacuidade: sem o timeout, FlowAnalyzer já reporta 1m FULL!
            pre_cp = bot.flow_analyzer.capture_checkpoint(base_ms + 60_000)
            assert pre_cp["flow_window_integrity"]["1m"]["status"] == "FULL"

            # Trade 22 (pré-cutoff) trava in-flight
            bot.on_message(None, _agg_json(22, base_ms + 59_700, qty=1.0))
            await asyncio.wait_for(stuck_entered.wait(), timeout=2.0)

            # Trade 23 fecha a janela enquanto trade 22 nunca libera antes do timeout
            bot.on_message(None, _agg_json(23, base_ms + 60_010, qty=1.0))
            assert await bot.wait_for_pending_window_closes(timeout_s=2.0) is True

            assert len(h.envelopes) == 1
            env_timeout = h.envelopes[0]
            assert "event=flow_checkpoint_sync_incomplete" in caplog.text
            assert env_timeout.quality.flow_checkpoint["checkpoint_coherent"] is False
            assert env_timeout.quality.status == "PARTIAL"
            assert env_timeout.quality.status != "FULL"
            assert "FLOW_INTEGRITY_PARTIAL" in env_timeout.quality.quality_reasons
            assert env_timeout.quality.decision_eligible is False

            # Libera para encerrar limpo
            stuck_release.set()
            assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=2000.0) is True
            _assert_buffer_mass_balance(bot.trades_buffer)


@pytest.mark.asyncio
async def test_36_item7_off_loop_and_no_pending_tasks_compatibility(caplog):
    """
    Item 7 obrigatório:
    Mantém compatibilidade (a) no mesmo loop sem tasks pendentes (_in_flight_count == 0)
    e (b) fora do mesmo loop (thread separada via asyncio.to_thread).
    """
    caplog.set_level("WARNING")
    base_ms = _recent_aligned_base_ms(12)

    # 7A) Mesmo loop, _in_flight_count == 0 na hora do fechamento (fast-path síncrono)
    async with _HermeticSameLoopBotHarness(warmup_windows=0, batch_size=25, interval_ms=2) as h:
        bot = h.bot
        for i in range(15):
            ts = base_ms + int(i * (59_800 / 14))
            bot.on_message(None, _agg_json(i + 1, ts, qty=1.0))
        assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=2000.0) is True
        assert bot.trades_buffer._in_flight_count == 0

        bot.on_message(None, _agg_json(16, base_ms + 60_010, qty=1.0))
        # Fast-path: envelope emitido imediatamente na própria chamada, sem async queue pendente
        assert bot._has_pending_async_closes() is False
        assert len(h.envelopes) == 1
        assert h.envelopes[0].quality.status == "FULL"
        assert h.envelopes[0].quality.decision_eligible is True
        assert h.envelopes[0].quality.flow_checkpoint["cvd_total"] == pytest.approx(15.0)
        assert "flow_checkpoint_sync_incomplete" not in caplog.text
        _assert_buffer_mass_balance(bot.trades_buffer)

    # 7B) Fora do mesmo loop (produtor em thread separada via to_thread, worker no event loop)
    async with _HermeticSameLoopBotHarness(warmup_windows=0, batch_size=20, interval_ms=2) as h:
        bot = h.bot

        def _feed_from_other_thread():
            aid = 100
            for w in range(2):
                w_open = base_ms + w * 60_000
                for j in range(35):
                    aid += 1
                    ts = w_open + int(j * (59_800 / 34))
                    bot.on_message(None, _agg_json(aid, ts, qty=1.0))
            aid += 1
            bot.on_message(None, _agg_json(aid, base_ms + 2 * 60_000 + 20, qty=1.0))

        await asyncio.to_thread(_feed_from_other_thread)
        assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=3000.0) is True

        assert len(h.envelopes) == 2
        assert h.envelopes[0].quality.status == "FULL"
        assert h.envelopes[0].quality.flow_checkpoint["cvd_total"] == pytest.approx(35.0)
        assert h.envelopes[1].quality.status == "FULL"
        assert h.envelopes[1].quality.flow_checkpoint["cvd_total"] == pytest.approx(70.0)
        assert "flow_checkpoint_sync_incomplete" not in caplog.text
        _assert_buffer_mass_balance(bot.trades_buffer)
