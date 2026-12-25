# tests/unit/test_event_saver_shutdown_diagnostics.py
# -*- coding: utf-8 -*-
"""Regressões do teardown do EventSaver (diagnósticos e atexit).

Reproduz a condição do ruído ``I/O operation on closed file``: o worker de
persistência morre de forma anômala, o `stop` explícito reporta o problema e
chamadas repetidas (teardown/atexit) tentavam escrever o mesmo diagnóstico em
handlers que já podiam estar fechados.
"""

import logging
import threading
from unittest.mock import MagicMock

from events import event_saver
from events.event_saver import EventSaver


class _ProbeHandler(logging.Handler):
    """Conta emissões e simula um stream fechado após a primeira parada."""

    def __init__(self) -> None:
        super().__init__()
        self.emitted = 0
        self.stream_closed = False

    def emit(self, record):
        self.emitted += 1
        if self.stream_closed:
            raise ValueError("I/O operation on closed file")


def _make_saver(tmp_path, monkeypatch) -> EventSaver:
    monkeypatch.setattr(event_saver, "HAS_CLOCK_SYNC", False)
    monkeypatch.setattr(event_saver, "DATA_DIR", tmp_path)
    monkeypatch.setattr(event_saver, "EventStore", lambda: MagicMock())
    saver = EventSaver(sound_alert=False)
    saver.db = MagicMock()
    saver.history_file = tmp_path / "events.jsonl"
    saver.snapshot_file = tmp_path / "events.json"
    saver.visual_log_file = tmp_path / "eventos_visuais.log"
    saver.archive_dir = tmp_path / "archive"
    return saver


def _kill_worker(saver: EventSaver, monkeypatch) -> None:
    worker_died = threading.Event()

    def fatal_flush_batch():
        worker_died.set()
        raise KeyboardInterrupt("Simulated fatal kill")

    monkeypatch.setattr(saver, "_process_single_flush_batch", fatal_flush_batch)
    saver._wake_flush_event.set()
    assert worker_died.wait(timeout=2.0)
    saver._flush_thread.join(timeout=2.0)
    assert not saver.worker_alive


def _attach_probe() -> tuple[logging.Logger, _ProbeHandler]:
    logger = logging.getLogger("events.event_saver")
    probe = _ProbeHandler()
    logger.addHandler(probe)
    return logger, probe


def test_repeated_stop_does_not_reemit_diagnostics_to_closed_handler(
    tmp_path, monkeypatch
):
    saver = _make_saver(tmp_path, monkeypatch)
    _kill_worker(saver, monkeypatch)

    logger, probe = _attach_probe()
    try:
        saver.stop(timeout=1.0)
        first_emissions = probe.emitted
        assert first_emissions >= 1
        assert saver.shutdown_incomplete is True

        # A partir daqui o handler simula um stream já fechado pelo teardown.
        probe.stream_closed = True
        saver.stop(timeout=1.0)
        saver.stop(timeout=1.0)

        assert probe.emitted == first_emissions
    finally:
        logger.removeHandler(probe)
        saver.stop(timeout=1.0)


def test_atexit_last_resort_does_not_write_shutdown_logs(tmp_path, monkeypatch):
    saver = _make_saver(tmp_path, monkeypatch)
    _kill_worker(saver, monkeypatch)

    logger, probe = _attach_probe()
    try:
        callback = saver._atexit_stop
        assert callback is not None

        saver._stop_on_exit()

        assert probe.emitted == 0
        assert saver.shutdown_incomplete is True
        assert saver._atexit_stop is None
    finally:
        logger.removeHandler(probe)
        saver.stop(timeout=1.0)


def test_explicit_stop_unregisters_atexit_callback(tmp_path, monkeypatch):
    registered = []
    unregistered = []
    monkeypatch.setattr(event_saver.atexit, "register", lambda cb: registered.append(cb))
    monkeypatch.setattr(
        event_saver.atexit, "unregister", lambda cb: unregistered.append(cb)
    )

    saver = _make_saver(tmp_path, monkeypatch)
    assert len(registered) == 1
    callback = registered[0]

    saver.stop(timeout=1.0)

    assert unregistered == [callback]
    assert saver._atexit_stop is None


def test_ten_create_stop_cycles_have_no_closed_file_or_pending_worker(
    tmp_path, monkeypatch, capsys
):
    savers = []
    for _ in range(10):
        saver = _make_saver(tmp_path, monkeypatch)
        saver.save_event({"tipo_evento": "SHUTDOWN_CYCLE", "symbol": "BTCUSDT"})
        saver.stop(timeout=2.0)
        assert saver.worker_alive is False
        assert saver.shutdown_status == "CLEAN_STOP"
        savers.append(saver)

    captured = capsys.readouterr()
    combined = captured.out + captured.err
    assert "I/O operation on closed file" not in combined
    assert "Task was destroyed but it is pending" not in combined
    assert not any(
        thread.name == "EventSaverFlushWorker" and thread.is_alive()
        for thread in threading.enumerate()
    )


def test_clean_stop_remains_idempotent(tmp_path, monkeypatch):
    saver = _make_saver(tmp_path, monkeypatch)
    saver.save_event({"tipo_evento": "ONE", "symbol": "BTCUSDT"})
    saver.stop(timeout=2.0)

    assert saver.shutdown_status == "CLEAN_STOP"
    saver.stop(timeout=2.0)
    assert saver.shutdown_status == "CLEAN_STOP"
    assert saver.events_finalized == 1


def test_stop_with_partial_shutdown_context_never_emits_clean_stop(tmp_path, monkeypatch):
    saver = _make_saver(tmp_path, monkeypatch)
    saver.save_event({"tipo_evento": "ONE", "symbol": "BTCUSDT"})
    saver.stop(
        timeout=2.0,
        clean_stop=False,
        shutdown_context={
            "clean_stop": False,
            "stop_reason": "SHUTDOWN_PARTIAL",
            "final_partial_submitted": True,
            "coverage_end_ms": 1797173071528,
            "warmup_active": False,
            "open_incident_ids": [],
            "window_drops": [],
            "pending_windows": 0,
        },
    )

    assert saver.shutdown_status == "SHUTDOWN_PARTIAL"
    stats = saver.get_stats()
    assert stats["shutdown_status"] == "SHUTDOWN_PARTIAL"
    assert stats["final_partial_submitted"] is True
    assert stats["coverage_end_ms"] == 1797173071528
    assert "SHUTDOWN_PARTIAL" in stats["shutdown_quality_reasons"]
    assert saver.events_finalized == 2  # ONE + SHUTDOWN_SUMMARY


def test_stop_with_warmup_or_gap_returns_degraded_stop(tmp_path, monkeypatch):
    saver = _make_saver(tmp_path, monkeypatch)
    saver.stop(
        timeout=2.0,
        shutdown_context={
            "clean_stop": True,  # mesmo que inconsistente, warmup_active derruba clean
            "final_partial_submitted": False,
            "warmup_active": True,
            "open_incident_ids": ["inc-1"],
            "already_persisted": True,
        },
    )

    assert saver.shutdown_status == "DEGRADED_STOP"
    stats = saver.get_stats()
    assert stats["shutdown_status"] == "DEGRADED_STOP"
    assert "WARMUP" in stats["shutdown_quality_reasons"]
    assert "STREAM_GAP" in stats["shutdown_quality_reasons"]
