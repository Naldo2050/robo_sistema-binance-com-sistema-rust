"""Watchdog externo independente para sessões diagnósticas.

Correções em relação ao watchdog anterior (que registrou 5,046 s sem PID):
1. Recebe o PID real do robô diretamente (--robot-pid) e valida create_time
   para evitar confusão por reuso de PID.
2. Usa diretório novo e exclusivo por run_id (nunca faz append em log antigo).
3. Monitora o robô até o processo realmente terminar; stop.flag só força saída
   após --stop-grace-s caso o robô já tenha terminado ou não responda.
4. Atualiza status.json atomicamente a cada --status-interval-s (padrão 60 s)
   e grava status_history_1m.jsonl.
5. Trata sinais e sempre grava watchdog_summary.json atomicamente no finally.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import psutil


def utc_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def count_lines_or_none(path: Path) -> Optional[int]:
    if not path.is_file():
        return None
    count = 0
    try:
        with path.open("rb") as fh:
            for line in fh:
                if line.strip():
                    count += 1
        return count
    except Exception:
        return None


def is_same_process_alive(proc: psutil.Process, expected_create_time: Optional[float]) -> tuple[bool, str]:
    try:
        if not proc.is_running():
            return False, "not_running"
        status = proc.status()
        if status == psutil.STATUS_ZOMBIE:
            return False, "zombie"
        if expected_create_time is not None:
            actual_ct = proc.create_time()
            if abs(actual_ct - expected_create_time) > 2.0:
                return False, "pid_reused"
        return True, status
    except psutil.NoSuchProcess:
        return False, "no_such_process"
    except psutil.AccessDenied:
        return True, "access_denied"
    except Exception:
        return False, "probe_error"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Watchdog externo para PID real do robô.")
    p.add_argument("--run-id", required=True)
    p.add_argument("--mode", required=True, choices=("fake", "real"))
    p.add_argument("--out-dir", required=True)
    p.add_argument("--robot-pid", type=int, required=True)
    p.add_argument("--robot-pid-file", default=None)
    p.add_argument("--robot-create-time", type=float, default=None)
    p.add_argument("--launcher-pid", type=int, default=None)
    p.add_argument("--stop-file", required=True)
    p.add_argument("--target-duration-s", type=int, required=True)
    p.add_argument("--interval-s", type=float, default=0.2)
    p.add_argument("--status-interval-s", type=float, default=60.0)
    p.add_argument("--stop-grace-s", type=float, default=15.0)
    p.add_argument("--max-seconds", type=float, default=9000.0)
    return p.parse_args()


def main() -> int:
    args = parse_args()
    out_dir = Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    stop_file = Path(args.stop_file)
    events_path = out_dir / "watchdog_events.jsonl"
    status_path = out_dir / "status.json"
    history_path = out_dir / "status_history_1m.jsonl"
    summary_path = out_dir / "watchdog_summary.json"
    raw_trades_path = out_dir / "raw_trades.jsonl"

    wd_pid = os.getpid()
    wd_proc = psutil.Process(wd_pid)
    started_utc = utc_iso()
    start_wall_ms = int(time.time() * 1000)
    start_mono = time.monotonic()
    prev_perf = time.perf_counter()
    last_hb_mono = start_mono
    last_status_mono = -1e9  # Force immediate first status.json write.

    signal_name: Optional[str] = None
    stop_requested = False

    def _on_signal(signum, _frame) -> None:
        nonlocal signal_name, stop_requested
        try:
            signal_name = signal.Signals(signum).name
        except Exception:
            signal_name = str(signum)
        stop_requested = True

    for sn in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, sn, None)
        if sig is not None:
            try:
                signal.signal(sig, _on_signal)
            except Exception:
                pass

    target_pid: int = args.robot_pid
    robot_shim_pid: int = args.robot_pid
    robot_pid_file: Optional[Path] = Path(args.robot_pid_file) if args.robot_pid_file else None
    promoted_from_shim = False
    target_proc: Optional[psutil.Process] = None
    expected_ct: Optional[float] = args.robot_create_time
    robot_seen_alive = False
    robot_final_alive: Optional[bool] = None
    robot_exit_detail = "unknown"
    stop_file_seen_mono: Optional[float] = None
    termination_reason = "unknown"
    error_msg: Optional[str] = None

    ticks = 0
    max_gap_ms = 0.0
    gaps_over_250ms: List[Dict[str, Any]] = []
    max_rss_mb: Optional[float] = None
    rss_start_mb: Optional[float] = None
    rss_end_mb: Optional[float] = None
    last_rss_mb: Optional[float] = None
    last_threads: Optional[int] = None
    last_cpu_pct: Optional[float] = None
    last_trades: Optional[int] = None
    status_updates_count = 0

    def _write_status(state: str, alive: bool, now_mono: float, force_history: bool = False) -> None:
        nonlocal status_updates_count, last_trades
        wd_rss = None
        try:
            wd_rss = round(wd_proc.memory_info().rss / (1024 * 1024), 3)
        except Exception:
            pass
        trades = count_lines_or_none(raw_trades_path)
        last_trades = trades
        payload: Dict[str, Any] = {
            "run_id": args.run_id,
            "mode": args.mode,
            "state": state,
            "updated_utc": utc_iso(),
            "started_utc": started_utc,
            "elapsed_s": round(now_mono - start_mono, 3),
            "target_duration_s": args.target_duration_s,
            "pids": {
                "launcher_pid": args.launcher_pid,
                "robot_shim_pid": robot_shim_pid,
                "robot_pid": target_pid,
                "watchdog_pid": wd_pid,
            },
            "promoted_from_shim": promoted_from_shim,
            "robot_alive": alive,
            "watchdog_alive": state == "running",
            "trades": trades,
            "rss_mb": last_rss_mb,
            "watchdog_rss_mb": wd_rss,
            "threads": last_threads,
            "cpu_pct": last_cpu_pct,
            "max_gap_ms": round(max_gap_ms, 3) if ticks > 0 else None,
            "gaps_over_1000ms_count": sum(1 for g in gaps_over_250ms if g["gap_ms"] >= 1000.0),
        }
        atomic_write_json(status_path, payload)
        status_updates_count += 1
        if force_history or state in ("running", "robot_exited", "stopped"):
            with history_path.open("a", encoding="utf-8") as hf:
                hf.write(json.dumps(payload, ensure_ascii=False) + "\n")

    try:
        try:
            target_proc = psutil.Process(args.robot_pid)
            if expected_ct is None:
                expected_ct = target_proc.create_time()
            target_proc.cpu_percent(interval=None)
        except Exception as exc:
            robot_exit_detail = f"attach_failed:{type(exc).__name__}"
            termination_reason = "pid_not_found"
            target_proc = None

        with events_path.open("w", encoding="utf-8", buffering=1) as fh:
            if target_proc is None:
                _write_status("stopped", False, time.monotonic(), force_history=True)
            else:
                while True:
                    now_mono = time.monotonic()
                    now_perf = time.perf_counter()
                    if ticks > 0:
                        gap_ms = (now_perf - prev_perf) * 1000.0
                        if gap_ms > max_gap_ms:
                            max_gap_ms = gap_ms
                    else:
                        gap_ms = 0.0
                    prev_perf = now_perf
                    ticks += 1

                    # On Windows, .venv\Scripts\python.exe is a launcher shim that spawns the real Python child.
                    # Promote tracking to the real robot PID as soon as robot.pid is written.
                    if (not promoted_from_shim) and robot_pid_file is not None and robot_pid_file.is_file():
                        try:
                            raw_pid = robot_pid_file.read_text(encoding="ascii").strip()
                            real_pid = int(raw_pid)
                            if real_pid > 0 and real_pid != target_pid:
                                real_proc = psutil.Process(real_pid)
                                real_alive, _ = is_same_process_alive(real_proc, None)
                                if real_alive:
                                    target_pid = real_pid
                                    target_proc = real_proc
                                    expected_ct = real_proc.create_time()
                                    target_proc.cpu_percent(interval=None)
                                    promoted_from_shim = True
                                    # Reset RSS baseline so metrics reflect the real Python robot, not the shim.
                                    rss_start_mb = None
                                    rss_end_mb = None
                                    max_rss_mb = None
                                    last_rss_mb = None
                                    last_threads = None
                                    last_cpu_pct = None
                                    fh.write(json.dumps({
                                        "ts_utc": utc_iso(),
                                        "wall_ms": int(time.time() * 1000),
                                        "mono_ms": round((now_mono - start_mono) * 1000.0, 3),
                                        "kind": "pid_promoted",
                                        "robot_shim_pid": robot_shim_pid,
                                        "target_pid": target_pid,
                                        "target_alive": True,
                                    }, ensure_ascii=False) + "\n")
                                    last_status_mono = now_mono
                                    _write_status("running", True, now_mono, force_history=False)
                        except Exception:
                            pass

                    alive, detail = is_same_process_alive(target_proc, expected_ct)
                    robot_final_alive = alive
                    robot_exit_detail = detail

                    if alive:
                        robot_seen_alive = True
                        try:
                            rss_mb = round(target_proc.memory_info().rss / (1024 * 1024), 3)
                            last_rss_mb = rss_mb
                            if rss_start_mb is None:
                                rss_start_mb = rss_mb
                            rss_end_mb = rss_mb
                            if max_rss_mb is None or rss_mb > max_rss_mb:
                                max_rss_mb = rss_mb
                            last_threads = target_proc.num_threads()
                            if (now_mono - last_hb_mono) >= 1.0 or ticks == 1:
                                last_cpu_pct = target_proc.cpu_percent(interval=None)
                        except Exception:
                            alive, detail = is_same_process_alive(target_proc, expected_ct)
                            robot_final_alive = alive
                            robot_exit_detail = detail

                    is_gap = ticks > 1 and gap_ms >= 250.0
                    is_hb = ticks == 1 or (now_mono - last_hb_mono) >= 1.0 or not alive
                    if is_gap:
                        gaps_over_250ms.append({
                            "ts_utc": utc_iso(),
                            "wall_ms": int(time.time() * 1000),
                            "gap_ms": round(gap_ms, 3),
                            "rss_mb": last_rss_mb,
                        })
                    if is_gap or is_hb:
                        if is_hb:
                            last_hb_mono = now_mono
                        fh.write(json.dumps({
                            "ts_utc": utc_iso(),
                            "wall_ms": int(time.time() * 1000),
                            "mono_ms": round((now_mono - start_mono) * 1000.0, 3),
                            "tick_gap_ms": round(gap_ms, 3),
                            "kind": "gap" if is_gap else ("exit" if not alive else "hb"),
                            "target_pid": target_pid,
                            "target_alive": alive,
                            "detail": detail,
                            "rss_mb": last_rss_mb,
                            "cpu_pct": last_cpu_pct,
                            "threads": last_threads,
                        }, ensure_ascii=False) + "\n")

                    if (now_mono - last_status_mono) >= args.status_interval_s:
                        last_status_mono = now_mono
                        _write_status("running" if alive else "robot_exited", alive, now_mono, force_history=True)

                    if not alive:
                        if detail == "pid_reused":
                            termination_reason = "pid_reused"
                        elif robot_seen_alive:
                            termination_reason = "robot_exited"
                        else:
                            termination_reason = "pid_not_found"
                        _write_status("robot_exited", False, now_mono, force_history=True)
                        break

                    if stop_requested:
                        termination_reason = f"signal_received:{signal_name}"
                        _write_status("stopped", True, now_mono, force_history=True)
                        break

                    if stop_file.is_file():
                        if stop_file_seen_mono is None:
                            stop_file_seen_mono = now_mono
                            fh.write(json.dumps({
                                "ts_utc": utc_iso(),
                                "wall_ms": int(time.time() * 1000),
                                "mono_ms": round((now_mono - start_mono) * 1000.0, 3),
                                "kind": "stop_file_seen_waiting_robot",
                                "target_pid": target_pid,
                                "target_alive": alive,
                            }, ensure_ascii=False) + "\n")
                        elif (now_mono - stop_file_seen_mono) >= args.stop_grace_s:
                            termination_reason = "stop_flag_grace_expired"
                            _write_status("stopped", True, now_mono, force_history=True)
                            break

                    if (now_mono - start_mono) >= args.max_seconds:
                        termination_reason = "max_seconds_reached"
                        _write_status("stopped", True, now_mono, force_history=True)
                        break

                    time.sleep(args.interval_s)
    except Exception as exc:
        error_msg = f"{type(exc).__name__}: {exc}"
        termination_reason = "watchdog_exception"
    finally:
        finished_utc = utc_iso()
        duration_s = round(time.monotonic() - start_mono, 3)
        summary: Dict[str, Any] = {
            "run_id": args.run_id,
            "mode": args.mode,
            "watchdog_pid": wd_pid,
            "launcher_pid": args.launcher_pid,
            "robot_shim_pid": robot_shim_pid,
            "target_pid": target_pid,
            "promoted_from_shim": promoted_from_shim,
            "robot_pid_create_time": expected_ct,
            "robot_seen_alive": robot_seen_alive,
            "robot_final_alive": robot_final_alive,
            "robot_exit_detail": robot_exit_detail,
            "started_utc": started_utc,
            "finished_utc": finished_utc,
            "started_wall_ms": start_wall_ms,
            "finished_wall_ms": int(time.time() * 1000),
            "duration_s": duration_s,
            "target_duration_s": args.target_duration_s,
            "interval_s": args.interval_s,
            "status_interval_s": args.status_interval_s,
            "status_updates_count": status_updates_count,
            "ticks": ticks,
            "max_gap_ms": round(max_gap_ms, 3) if ticks > 0 else None,
            "gaps_over_250ms_count": len(gaps_over_250ms),
            "gaps_over_1000ms_count": sum(1 for g in gaps_over_250ms if g["gap_ms"] >= 1000.0),
            "gaps_over_250ms": gaps_over_250ms[:500],
            "rss_start_mb": rss_start_mb,
            "rss_end_mb": rss_end_mb,
            "max_rss_mb": max_rss_mb,
            "last_trades_count": last_trades,
            "termination_reason": termination_reason,
            "error": error_msg,
            "summary_written_cleanly": True,
        }
        atomic_write_json(summary_path, summary)

    if termination_reason == "robot_exited":
        return 0
    if termination_reason == "pid_not_found":
        return 3
    if termination_reason in ("stop_flag_grace_expired", "max_seconds_reached"):
        return 4
    if termination_reason.startswith("signal_received"):
        return 143
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
