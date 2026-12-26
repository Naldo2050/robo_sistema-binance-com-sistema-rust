"""Testes unitários offline (fixtures sintéticas) para integração wrapper_summary.json -> audit_session.py."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict

from scripts.diagnostics.audit_session import audit_run_dir


def _write_json(path: Path, payload: Dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def _write_synthetic_base_session(run_dir: Path) -> Dict[str, Any]:
    """Cria arquivos sintéticos mínimos com todos os demais gates em PASS."""
    run_id = "synthetic_offline_test"
    robot_pid = 999999
    target_s = 60.0
    elapsed_s = 60.0

    _write_json(
        run_dir / "session_meta.json",
        {
            "run_id": run_id,
            "mode": "fake",
            "target_duration_s": target_s,
            "robot_pid": robot_pid,
        },
    )
    _write_json(
        run_dir / "preflight.json",
        {
            "paper_config_valid": True,
        },
    )
    _write_json(
        run_dir / "watchdog_summary.json",
        {
            "run_id": run_id,
            "mode": "fake",
            "target_duration_s": target_s,
            "duration_s": elapsed_s,
            "target_pid": robot_pid,
            "summary_written_cleanly": True,
            "robot_seen_alive": True,
            "robot_final_alive": False,
            "max_gap_ms": 12.0,
        },
    )
    _write_json(
        run_dir / "exit_codes.json",
        {
            "run_id": run_id,
            "mode": "fake",
            "target_duration_s": target_s,
            "elapsed_s": elapsed_s,
            "robot_pid": robot_pid,
            "launcher_exit_code": 0,
            "robot_exit_code": 0,
            "watchdog_exit_code": 0,
            "restart_attempted": False,
            "termination_reason": "normal_completion",
        },
    )
    _write_json(
        run_dir / "status.json",
        {
            "pids": {"robot_pid": robot_pid},
            "elapsed_s": elapsed_s,
        },
    )
    (run_dir / "status_history_1m.jsonl").write_text(
        json.dumps({"elapsed_s": 0.0}) + "\n" + json.dumps({"elapsed_s": elapsed_s}) + "\n",
        encoding="utf-8",
    )
    (run_dir / "raw_trades.jsonl").write_text(
        json.dumps({"fake": True, "seq": 1}) + "\n",
        encoding="utf-8",
    )

    return {
        "run_id": run_id,
        "mode": "fake",
        "robot_pid": robot_pid,
        "target_duration_s": target_s,
        "elapsed_s": elapsed_s,
        "exit_code": 0,
        "termination_reason": "normal_completion",
        "observed_http_binds": [{"host": "127.0.0.1", "port": 18000}],
        "tripwire_summary": {
            "installed": True,
            "violations_count": 0,
        },
    }


def test_audit_session_same_loop_pass_with_all_other_gates_pass(tmp_path: Path):
    """Cenário 1: same_loop PASS com demais critérios em PASS -> overall_verdict PASS."""
    wrapper = _write_synthetic_base_session(tmp_path)
    wrapper["same_loop"] = {"gate_status": "PASS"}
    _write_json(tmp_path / "wrapper_summary.json", wrapper)

    summary = audit_run_dir(tmp_path)
    assert summary["session_status"] == "CONCLUIDA"
    assert summary["gates"]["same_loop_integrity"] == "PASS"
    assert all(v == "PASS" for v in summary["gates"].values())
    assert summary["overall_verdict"] == "PASS"


def test_audit_session_same_loop_fail_never_passes(tmp_path: Path):
    """Cenário 2: same_loop FAIL -> overall_verdict FAIL (nunca PASS)."""
    wrapper = _write_synthetic_base_session(tmp_path)
    wrapper["same_loop"] = {"gate_status": "FAIL"}
    _write_json(tmp_path / "wrapper_summary.json", wrapper)

    summary = audit_run_dir(tmp_path)
    assert summary["gates"]["same_loop_integrity"] == "FAIL"
    assert summary["overall_verdict"] == "FAIL"
    assert summary["overall_verdict"] != "PASS"


def test_audit_session_same_loop_not_instrumented_never_passes(tmp_path: Path):
    """Cenário 3: same_loop NOT_INSTRUMENTED -> overall_verdict NOT_INSTRUMENTED (nunca PASS)."""
    wrapper = _write_synthetic_base_session(tmp_path)
    wrapper["same_loop"] = {"gate_status": "NOT_INSTRUMENTED"}
    _write_json(tmp_path / "wrapper_summary.json", wrapper)

    summary = audit_run_dir(tmp_path)
    assert summary["gates"]["same_loop_integrity"] == "NOT_INSTRUMENTED"
    assert "same_loop_integrity" in summary["not_instrumented"]
    assert summary["overall_verdict"] == "NOT_INSTRUMENTED"
    assert summary["overall_verdict"] != "PASS"


def test_audit_session_missing_wrapper_summary_never_passes(tmp_path: Path):
    """Cenário 4a: wrapper_summary.json ausente -> nunca PASS."""
    _write_synthetic_base_session(tmp_path)

    summary = audit_run_dir(tmp_path)
    assert summary["gates"]["same_loop_integrity"] == "NOT_INSTRUMENTED"
    assert "same_loop_integrity" in summary["not_instrumented"]
    assert summary["overall_verdict"] != "PASS"


def test_audit_session_missing_same_loop_field_never_passes(tmp_path: Path):
    """Cenário 4b: wrapper_summary.json sem campo same_loop -> nunca PASS."""
    wrapper = _write_synthetic_base_session(tmp_path)
    # Campo same_loop omitido intencionalmente
    _write_json(tmp_path / "wrapper_summary.json", wrapper)

    summary = audit_run_dir(tmp_path)
    assert summary["gates"]["same_loop_integrity"] == "NOT_INSTRUMENTED"
    assert "same_loop_integrity" in summary["not_instrumented"]
    assert summary["overall_verdict"] == "NOT_INSTRUMENTED"
    assert summary["overall_verdict"] != "PASS"
