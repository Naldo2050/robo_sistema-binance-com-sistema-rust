"""Auditoria fail-closed de uma sessão criada por run_engineering_session.ps1.

Gera summary.json curto com:
- duração comprovada e fonte da prova;
- motivo do término e status (CONCLUIDA / INTERROMPIDA / FALHA / EM_ANDAMENTO / INDETERMINADA);
- gates (PASS / FAIL / NOT_INSTRUMENTED);
- itens NÃO INSTRUMENTADOS.

Regra invariante: ausência de arquivo ou métrica NUNCA vira 0 ou PASS.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional


def utc_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def load_json_safe(path: Path) -> Optional[Dict[str, Any]]:
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def load_jsonl_safe(path: Path) -> Optional[List[Dict[str, Any]]]:
    if not path.is_file():
        return None
    rows: List[Dict[str, Any]] = []
    try:
        with path.open("r", encoding="utf-8-sig") as fh:
            for line in fh:
                s = line.strip()
                if not s:
                    continue
                obj = json.loads(s)
                if isinstance(obj, dict):
                    rows.append(obj)
        return rows
    except Exception:
        return None


def count_jsonl_lines_or_none(path: Path) -> Optional[int]:
    if not path.is_file():
        return None
    cnt = 0
    try:
        with path.open("rb") as fh:
            for line in fh:
                if line.strip():
                    cnt += 1
        return cnt
    except Exception:
        return None


def _is_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _is_num(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool)


def _pid_alive(pid: Optional[int]) -> bool:
    if not _is_int(pid) or pid <= 0:
        return False
    try:
        import psutil
        return psutil.pid_exists(int(pid))
    except Exception:
        return False


def audit_run_dir(run_dir: Path) -> Dict[str, Any]:
    meta = load_json_safe(run_dir / "session_meta.json")
    preflight = load_json_safe(run_dir / "preflight.json")
    wrapper = load_json_safe(run_dir / "wrapper_summary.json")
    watchdog = load_json_safe(run_dir / "watchdog_summary.json")
    exit_codes = load_json_safe(run_dir / "exit_codes.json")
    status_last = load_json_safe(run_dir / "status.json")
    status_hist = load_jsonl_safe(run_dir / "status_history_1m.jsonl")
    raw_trades_lines = count_jsonl_lines_or_none(run_dir / "raw_trades.jsonl")

    not_instrumented: List[str] = []

    run_id = (
        (meta or {}).get("run_id")
        or (exit_codes or {}).get("run_id")
        or (wrapper or {}).get("run_id")
        or (watchdog or {}).get("run_id")
        or run_dir.name
    )
    mode = (
        (meta or {}).get("mode")
        or (exit_codes or {}).get("mode")
        or (wrapper or {}).get("mode")
        or (watchdog or {}).get("mode")
        or "unknown"
    )
    target_s = (
        (meta or {}).get("target_duration_s")
        or (exit_codes or {}).get("target_duration_s")
        or (wrapper or {}).get("target_duration_s")
        or (watchdog or {}).get("target_duration_s")
    )

    launcher_exit = (exit_codes or {}).get("launcher_exit_code")
    robot_exit = (exit_codes or {}).get("robot_exit_code")
    if robot_exit is None and wrapper is not None:
        robot_exit = wrapper.get("exit_code")
    watchdog_exit = (exit_codes or {}).get("watchdog_exit_code")

    robot_pid = (
        (wrapper or {}).get("robot_pid")
        or (meta or {}).get("robot_pid")
        or (exit_codes or {}).get("robot_pid")
        or (status_last or {}).get("pids", {}).get("robot_pid")
    )
    if robot_pid is None and (run_dir / "robot.pid").is_file():
        try:
            robot_pid = int((run_dir / "robot.pid").read_text(encoding="ascii").strip())
        except Exception:
            robot_pid = None

    # Proven duration
    wrapper_elapsed = (wrapper or {}).get("elapsed_s") if _is_num((wrapper or {}).get("elapsed_s")) else None
    wd_elapsed = (watchdog or {}).get("duration_s") if _is_num((watchdog or {}).get("duration_s")) else None
    exit_elapsed = (exit_codes or {}).get("elapsed_s") if _is_num((exit_codes or {}).get("elapsed_s")) else None
    hist_span = None
    if status_hist and len(status_hist) >= 2:
        vals = [r.get("elapsed_s") for r in status_hist if _is_num(r.get("elapsed_s"))]
        if len(vals) >= 2:
            hist_span = round(max(vals) - min(vals), 3)

    if wrapper_elapsed is not None and wd_elapsed is not None:
        proven_elapsed: Optional[float] = round(min(float(wrapper_elapsed), float(wd_elapsed)), 3)
        duration_source = "watchdog_and_wrapper"
    elif wd_elapsed is not None:
        proven_elapsed = round(float(wd_elapsed), 3)
        duration_source = "watchdog_only"
    elif wrapper_elapsed is not None:
        proven_elapsed = round(float(wrapper_elapsed), 3)
        duration_source = "wrapper_only"
    elif exit_elapsed is not None:
        proven_elapsed = round(float(exit_elapsed), 3)
        duration_source = "exit_codes_only"
    elif hist_span is not None:
        proven_elapsed = hist_span
        duration_source = "status_history_only"
    else:
        proven_elapsed = None
        duration_source = "unavailable"

    duration_ratio: Optional[float] = None
    meets_target: Optional[bool] = None
    if _is_num(proven_elapsed) and _is_num(target_s) and float(target_s) > 0:
        duration_ratio = round(float(proven_elapsed) / float(target_s), 4)
        meets_target = float(proven_elapsed) >= (0.98 * float(target_s))

    # Gate: duration_complete
    if meets_target is True:
        g_duration = "PASS"
    elif meets_target is False:
        g_duration = "FAIL"
    else:
        g_duration = "NOT_INSTRUMENTED"
        not_instrumented.append("duration_complete")

    # Gate: watchdog_coverage
    wd_target_pid = (watchdog or {}).get("target_pid")
    wd_pid_matched: Optional[bool] = (
        (wd_target_pid == robot_pid)
        if (_is_int(wd_target_pid) and _is_int(robot_pid))
        else None
    )
    wd_clean = (watchdog or {}).get("summary_written_cleanly") is True
    wd_seen_alive = (watchdog or {}).get("robot_seen_alive") is True
    wd_final_alive = (watchdog or {}).get("robot_final_alive")
    wd_max_gap = (watchdog or {}).get("max_gap_ms") if _is_num((watchdog or {}).get("max_gap_ms")) else None
    wd_covered_robot: Optional[bool] = None
    if watchdog is None or wd_max_gap is None or wd_pid_matched is None:
        g_watchdog = "NOT_INSTRUMENTED"
        not_instrumented.append("watchdog_coverage")
    else:
        ref_elapsed = wrapper_elapsed if wrapper_elapsed is not None else exit_elapsed
        covers_time = (
            (wd_elapsed is not None and float(wd_elapsed) >= 0.95 * float(ref_elapsed))
            if _is_num(ref_elapsed)
            else (wd_elapsed is not None)
        )
        wd_covered_robot = bool(
            wd_clean
            and wd_pid_matched
            and wd_seen_alive
            and (wd_final_alive is False)
            and covers_time
        )
        g_watchdog = "PASS" if wd_covered_robot else "FAIL"

    # Gate: exit_codes_clean
    if _is_int(launcher_exit) and _is_int(robot_exit) and _is_int(watchdog_exit):
        g_exits = "PASS" if (launcher_exit == 0 and robot_exit == 0 and watchdog_exit == 0) else "FAIL"
    else:
        g_exits = "NOT_INSTRUMENTED"
        not_instrumented.append("exit_codes_clean")

    # Gate: same_loop_integrity
    same_loop_gate = ((wrapper or {}).get("same_loop") or {}).get("gate_status")
    if same_loop_gate in ("PASS", "FAIL"):
        g_same_loop = same_loop_gate
    else:
        g_same_loop = "NOT_INSTRUMENTED"
        not_instrumented.append("same_loop_integrity")

    # Gate: tripwire_zero_violations
    tw = (wrapper or {}).get("tripwire_summary")
    if isinstance(tw, dict) and tw.get("installed") is True and _is_int(tw.get("violations_count")):
        g_tripwire = "PASS" if int(tw["violations_count"]) == 0 else "FAIL"
    else:
        g_tripwire = "NOT_INSTRUMENTED"
        not_instrumented.append("tripwire_zero_violations")

    # Gate: loopback_bind_only
    observed_binds = (wrapper or {}).get("observed_http_binds")
    if isinstance(observed_binds, list) and len(observed_binds) > 0:
        all_loopback = all(
            isinstance(b, dict) and str(b.get("host", "")).strip() in ("127.0.0.1", "localhost", "::1")
            for b in observed_binds
        )
        g_bind = "PASS" if all_loopback else "FAIL"
    else:
        g_bind = "NOT_INSTRUMENTED"
        not_instrumented.append("loopback_bind_only_live")

    # Gate: paper_config_valid
    pcv = (preflight or {}).get("paper_config_valid")
    if isinstance(pcv, bool):
        g_paper_cfg = "PASS" if pcv else "FAIL"
    else:
        g_paper_cfg = "NOT_INSTRUMENTED"
        not_instrumented.append("paper_config_valid")

    # Gate: no_restart
    ra = (exit_codes or {}).get("restart_attempted")
    if isinstance(ra, bool):
        g_no_restart = "PASS" if ra is False else "FAIL"
    else:
        g_no_restart = "NOT_INSTRUMENTED"
        not_instrumented.append("no_restart")

    if raw_trades_lines is None:
        trades_status = "NOT_INSTRUMENTED"
        not_instrumented.append("raw_trades_jsonl")
    else:
        trades_status = "OK"

    if not status_hist:
        not_instrumented.append("status_history_1m")

    # Classify session_status and termination_reason
    exit_reason = (exit_codes or {}).get("termination_reason")
    wrapper_reason = (wrapper or {}).get("termination_reason")
    wd_reason = (watchdog or {}).get("termination_reason")

    robot_still_running = (exit_codes is None) and _pid_alive(robot_pid)
    killed_signals = {
        -1, -9, -15, 130, 137, 143,
        -1073741510,  # 0xC000013A STATUS_CONTROL_C_EXIT
        -1073741819,  # 0xC0000005 access violation
        3221225786,   # unsigned 0xC000013A
    }
    reason_blob = " ".join(str(x) for x in (exit_reason, wrapper_reason, wd_reason) if x).lower()

    if robot_still_running:
        session_status = "EM_ANDAMENTO"
        term_reason = "running"
    elif (
        (exit_reason and ("kill" in str(exit_reason).lower() or "interrupt" in str(exit_reason).lower()))
        or (wrapper is None and (watchdog is not None or exit_codes is not None))
        or ("signal_received" in reason_blob)
        or (_is_int(robot_exit) and robot_exit in killed_signals)
        or (meets_target is False and (robot_exit != 0 or wrapper is None))
    ):
        session_status = "INTERROMPIDA"
        term_reason = str(exit_reason or wrapper_reason or wd_reason or "process_terminated_before_target")
    elif _is_int(robot_exit) and robot_exit != 0:
        session_status = "FALHA"
        term_reason = str(exit_reason or wrapper_reason or f"robot_exit:{robot_exit}")
    elif _is_int(robot_exit) and robot_exit == 0 and wrapper is not None and meets_target is True:
        session_status = "CONCLUIDA"
        term_reason = str(exit_reason or wrapper_reason or "normal_completion")
    elif meets_target is False:
        session_status = "INTERROMPIDA"
        term_reason = "ended_before_target_duration"
    else:
        session_status = "INDETERMINADA"
        term_reason = str(exit_reason or wrapper_reason or wd_reason or "insufficient_evidence")

    gates = {
        "duration_complete": g_duration,
        "watchdog_coverage": g_watchdog,
        "exit_codes_clean": g_exits,
        "same_loop_integrity": g_same_loop,
        "tripwire_zero_violations": g_tripwire,
        "loopback_bind_only": g_bind,
        "paper_config_valid": g_paper_cfg,
        "no_restart": g_no_restart,
    }

    if session_status == "INTERROMPIDA":
        overall_verdict = "INTERROMPIDA"
    elif session_status == "FALHA" or any(v == "FAIL" for v in gates.values()):
        overall_verdict = "FAIL"
    elif session_status != "CONCLUIDA" or any(v == "NOT_INSTRUMENTED" for v in gates.values()):
        overall_verdict = "NOT_INSTRUMENTED"
    else:
        overall_verdict = "PASS"

    summary: Dict[str, Any] = {
        "run_id": run_id,
        "run_dir": str(run_dir),
        "mode": mode,
        "session_status": session_status,
        "termination_reason": term_reason,
        "proven_duration": {
            "target_s": target_s,
            "elapsed_s": proven_elapsed,
            "source": duration_source,
            "wrapper_elapsed_s": wrapper_elapsed,
            "watchdog_elapsed_s": wd_elapsed,
            "exit_codes_elapsed_s": exit_elapsed,
            "status_samples_count": len(status_hist) if status_hist is not None else None,
            "duration_ratio": duration_ratio,
            "meets_target": meets_target,
        },
        "exit_codes": {
            "launcher": launcher_exit,
            "robot": robot_exit,
            "watchdog": watchdog_exit,
        },
        "watchdog": {
            "target_pid": wd_target_pid,
            "robot_pid_matched": wd_pid_matched,
            "active_full_duration": wd_covered_robot,
            "summary_written_cleanly": (watchdog or {}).get("summary_written_cleanly"),
            "ticks": (watchdog or {}).get("ticks"),
            "max_gap_ms": wd_max_gap,
            "gaps_over_1000ms_count": (watchdog or {}).get("gaps_over_1000ms_count"),
            "max_rss_mb": (watchdog or {}).get("max_rss_mb"),
        },
        "trades": {
            "raw_trades_lines": raw_trades_lines,
            "status": trades_status,
        },
        "gates": gates,
        "not_instrumented": sorted(set(not_instrumented)),
        "overall_verdict": overall_verdict,
        "generated_utc": utc_iso(),
    }
    return summary


def main() -> int:
    p = argparse.ArgumentParser(description="Gera summary.json curto e fail-closed da sessão.")
    p.add_argument("--run-dir", required=True)
    p.add_argument("--strict", action="store_true", help="Retorna 1 se overall_verdict != PASS")
    args = p.parse_args()

    run_dir = Path(args.run_dir).resolve()
    if not run_dir.is_dir():
        print(f"RUN_DIR_NOT_FOUND: {run_dir}", file=sys.stderr)
        return 2

    summary = audit_run_dir(run_dir)
    out_path = run_dir / "summary.json"
    atomic_write_json(out_path, summary)
    print(
        f"AUDIT_SUMMARY status={summary['session_status']} "
        f"verdict={summary['overall_verdict']} "
        f"elapsed_s={summary['proven_duration']['elapsed_s']} "
        f"target_s={summary['proven_duration']['target_s']} "
        f"path={out_path}"
    )
    if args.strict and summary["overall_verdict"] != "PASS":
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
