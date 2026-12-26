"""Wrapper independente e self-contained para sessões diagnósticas via main.py.

Características:
- Zero dependência de Temp\\opencode ou de diretórios de auditorias antigas.
- Não altera produção, Rust, timeouts, drenagem ou estratégia.
- Valida flags seguras, PAPER_* via paper_trading.config.parse_shadow_config,
  allowlist estrita e bind exclusivo em 127.0.0.1.
- Modo --fake-mode: 100% offline, bloqueia toda rede não-loopback, não importa
  main.py, grava trades sintéticos marcados com fake=true e mantém same_loop
  explicitamente como NOT_INSTRUMENTED. Executa o mesmo bootstrap e verificação
  de startup (verify_startup_preflight + lock CLEAN->RUNNING->CLEAN) em um
  ambiente operacional novo e isolado dentro do run_dir.
- Cada sessão roda com cwd em <run_dir>/operational_env (dados/, fallback_events/,
  backups/, logs/ e cópia de leitura de config/), sem tocar em dados/ ou
  fallback_events/ do projeto.
"""
from __future__ import annotations

import argparse
import datetime as dt
import http.client
import http.server
import ipaddress
import json
import os
import runpy
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urlsplit

sys.dont_write_bytecode = True

ISOLATED_ENV_DIRNAME = "operational_env"

ALLOWED_HOSTS: List[Tuple[str, int]] = [
    ("fstream.binance.com", 443),
    ("fapi.binance.com", 443),
    ("api.binance.com", 443),
    ("api.coingecko.com", 443),
    ("api.alternative.me", 443),
    ("blockchain.info", 443),
    ("mempool.space", 443),
]

ALLOWED_WS_URLS: List[str] = [
    "wss://fstream.binance.com/market/ws/btcusdt@aggTrade",
]

ALLOWED_GET_PATHS: Set[Tuple[str, str]] = {
    ("fapi.binance.com", "/fapi/v1/depth"),
    ("fapi.binance.com", "/fapi/v1/klines"),
    ("fapi.binance.com", "/fapi/v1/fundingRate"),
    ("fapi.binance.com", "/fapi/v1/openInterest"),
    ("fapi.binance.com", "/fapi/v1/premiumIndex"),
    ("fapi.binance.com", "/fapi/v1/time"),
    ("fapi.binance.com", "/futures/data/globalLongShortAccountRatio"),
    ("fapi.binance.com", "/futures/data/topLongShortAccountRatio"),
    ("fapi.binance.com", "/futures/data/topLongShortPositionRatio"),
    ("fapi.binance.com", "/futures/data/openInterestHist"),
    ("api.binance.com", "/api/v3/ticker/24hr"),
    ("api.coingecko.com", "/api/v3/global"),
    ("api.alternative.me", "/fng/"),
}

ALLOWED_GET_PREFIXES: Tuple[Tuple[str, str], ...] = (
    ("blockchain.info", "/q/"),
    ("mempool.space", "/api/"),
)

SECRET_ENV_KEYS: Tuple[str, ...] = (
    "BINANCE_API_KEY",
    "BINANCE_API_SECRET",
    "GROQ_API_KEY",
    "OPENAI_API_KEY",
    "ALPHAVANTAGE_API_KEY",
    "TWELVEDATA_API_KEY",
)


def utc_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def _state_value(value: Any) -> Any:
    return value.value if hasattr(value, "value") else value


def prepare_isolated_environment(*, out_dir: Path, repo: Path, isolated_root: Optional[Path]) -> Dict[str, str]:
    """Cria um ambiente operacional NOVO dentro do run_dir e retorna os caminhos redirecionados."""
    out_dir_res = out_dir.resolve()
    root = (
        Path(isolated_root).expanduser().resolve()
        if isolated_root
        else (out_dir_res / ISOLATED_ENV_DIRNAME).resolve()
    )
    try:
        root.relative_to(out_dir_res)
    except ValueError as exc:
        raise RuntimeError(f"ISOLATED_ROOT_OUTSIDE_RUN_DIR: {root}") from exc
    if root.exists():
        raise RuntimeError(f"ISOLATED_ROOT_ALREADY_EXISTS: {root}")
    root.mkdir(parents=True, exist_ok=False)
    data_dir = root / "dados"
    data_dir.mkdir()
    for rel in (
        "dados/archive",
        "dados/datasets",
        "dados/fallback_events",
        "fallback_events",
        "backups",
        "logs",
    ):
        (root / rel).mkdir(parents=True, exist_ok=True)
    # Apenas dados de configuração são copiados para leitura no cwd isolado
    # (ex.: config/model_config.yaml, config/volume_baseline_fut.json).
    # Arquivos .py nunca são copiados para não sombrear o pacote config.
    src_cfg = repo / "config"
    if src_cfg.is_dir():
        shutil.copytree(
            src_cfg,
            root / "config",
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.py"),
        )
    root_config_json = repo / "config.json"
    if root_config_json.is_file():
        shutil.copy2(root_config_json, root / "config.json")

    return {
        "isolated_root": str(root),
        "data_dir": str(data_dir),
        "lock_path": str(data_dir / ".operational_runtime.lock"),
        "manifest_path": str(data_dir / ".runtime_initialized.manifest"),
        "sqlite_path": str(data_dir / "trading_bot.db"),
        "jsonl_path": str(data_dir / "eventos_fluxo.jsonl"),
        "archive_dir": str(data_dir / "archive"),
        "paper_db_path": str(data_dir / "paper_ledger.db"),
        "paper_trading_db_path": str(data_dir / "paper_trading.db"),
        "fallback_dir": str(root / "fallback_events"),
        "event_saver_fallback_dir": str(data_dir / "fallback_events"),
        "backup_dir": str(root / "backups"),
        "logs_dir": str(root / "logs"),
    }


def bootstrap_isolated_environment(*, repo: Path, isolated: Dict[str, str]) -> Dict[str, Any]:
    """Inicializa o ambiente novo pelo mecanismo oficial (bootstrap_runtime_lock.py)."""
    bootstrap_script = repo / "scripts" / "maintenance" / "bootstrap_runtime_lock.py"
    cmd = [
        sys.executable,
        "-B",
        str(bootstrap_script),
        "--confirm-bootstrap",
        "--data-dir",
        isolated["data_dir"],
        "--lock-path",
        isolated["lock_path"],
        "--sqlite-path",
        isolated["sqlite_path"],
        "--jsonl-path",
        isolated["jsonl_path"],
        "--archive-dir",
        isolated["archive_dir"],
        "--json-output",
    ]
    env = os.environ.copy()
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    try:
        proc = subprocess.run(
            cmd,
            cwd=isolated["isolated_root"],
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=120,
        )
    except Exception as exc:
        return {
            "script": str(bootstrap_script),
            "exit_code": None,
            "success": False,
            "error": f"{type(exc).__name__}: {exc}",
            "stderr": None,
        }
    parsed: Optional[Dict[str, Any]] = None
    try:
        loaded = json.loads(proc.stdout)
        parsed = loaded if isinstance(loaded, dict) else None
    except Exception:
        parsed = None
    return {
        "script": str(bootstrap_script),
        "exit_code": int(proc.returncode),
        "success": bool(proc.returncode == 0 and parsed and parsed.get("success") is True),
        "result": parsed,
        "stderr": (proc.stderr.strip() or None),
    }


def run_fake_startup_verification() -> tuple[Dict[str, Any], Optional[Any]]:
    """Executa no fake a mesma verificação de startup do main.py real, no cwd isolado."""
    from common.runtime_lock import (
        OperationalRuntimeLock,
        RuntimeState,
        verify_startup_preflight,
    )

    data_dir = Path("dados")
    lock_path = Path("dados/.operational_runtime.lock")
    info: Dict[str, Any] = {
        "executed_by": "engineering_wrapper.fake_mode",
        "same_gate_as_real_main_py": True,
        "data_dir": str(data_dir.resolve()),
        "lock_path": str(lock_path.resolve()),
        "required_previous_state": RuntimeState.CLEAN.value,
        "preflight_ok": False,
        "preflight_reason": None,
        "lock_acquired": False,
        "lock_status_after_acquire": None,
        "lock_released": False,
        "lock_status_after_release": None,
    }
    ok, reason = verify_startup_preflight(data_dir=data_dir, lock_path=lock_path)
    info["preflight_ok"] = bool(ok)
    info["preflight_reason"] = reason
    if not ok:
        return info, None
    lock = OperationalRuntimeLock(lock_path=lock_path, holder_name="market_bot")
    try:
        lock.acquire(timeout=0.0, require_previous_state=RuntimeState.CLEAN)
        info["lock_acquired"] = True
        state = OperationalRuntimeLock.read_persisted_state(lock_path)
        info["lock_status_after_acquire"] = _state_value(state.get("status"))
        return info, lock
    except Exception as exc:
        info["lock_acquired"] = False
        info["error"] = f"{type(exc).__name__}: {exc}"
        return info, None


def release_startup_lock(lock: Optional[Any], info: Optional[Dict[str, Any]], isolated: Dict[str, str]) -> None:
    """Libera o lock do fake mode e comprova retorno do estado persistido para CLEAN."""
    if lock is None or info is None:
        return
    try:
        lock.release()
        info["lock_released"] = True
    except Exception as exc:
        info["lock_released"] = False
        info["lock_release_error"] = f"{type(exc).__name__}: {exc}"
    try:
        from common.runtime_lock import OperationalRuntimeLock

        state = OperationalRuntimeLock.read_persisted_state(Path(isolated["lock_path"]))
        info["lock_status_after_release"] = _state_value(state.get("status"))
    except Exception as exc:
        info["lock_status_after_release"] = None
        info["lock_status_after_release_error"] = f"{type(exc).__name__}: {exc}"


def is_loopback_host(host: Optional[str]) -> bool:
    if not host:
        return False
    h = host.strip().lower().strip("[]")
    if h == "localhost":
        return True
    try:
        return ipaddress.ip_address(h).is_loopback
    except ValueError:
        return False


class TripwireViolation(RuntimeError):
    """Exceção levantada quando uma conexão viola a allowlist."""


class SelfContainedTripwire:
    """Tripwire de rede self-contained (allowlist pública ou bloqueio offline total)."""

    def __init__(self, *, allow_external: bool, log_path: Path) -> None:
        self.allow_external = allow_external
        self.log_path = log_path
        self._lock = threading.Lock()
        self._installed = False
        self._violations: List[Dict[str, Any]] = []
        self._allowed_hosts: Set[Tuple[str, int]] = set(ALLOWED_HOSTS) if allow_external else set()
        self._allowed_ws_urls: Set[str] = set(ALLOWED_WS_URLS) if allow_external else set()
        self._loopback_ips: Set[str] = set()
        self._allowed_ips: Set[str] = set()

    def _resolve_allowlist_ips(self) -> None:
        if not self.allow_external:
            return
        for host, port in self._allowed_hosts:
            try:
                infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
                for info in infos:
                    ip = info[4][0]
                    if ip:
                        self._allowed_ips.add(ip)
            except Exception:
                pass

    def _record_violation(self, kind: str, target: str) -> None:
        rec = {
            "ts_utc": utc_iso(),
            "kind": kind,
            "target": target,
            "mode": "allowlist" if self.allow_external else "offline_block_all",
        }
        with self._lock:
            self._violations.append(rec)
            try:
                with self.log_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
            except Exception:
                pass
        raise TripwireViolation(f"TRIPWIRE_BLOCKED [{kind}]: {target}")

    def check_url(self, url: str) -> None:
        url_s = str(url).strip()
        if self.allow_external and url_s in self._allowed_ws_urls:
            return
        parts = urlsplit(url_s)
        host = (parts.hostname or "").lower()
        path = parts.path or "/"
        if is_loopback_host(host):
            return
        if self.allow_external and parts.scheme == "https":
            if (host, path) in ALLOWED_GET_PATHS:
                return
            if any(host == h and path.startswith(pref) for h, pref in ALLOWED_GET_PREFIXES):
                return
        self._record_violation("http_request", f"{parts.scheme}://{host}:{parts.port or ''}{path}")

    def check_address(self, address: Any) -> None:
        if not isinstance(address, tuple) or len(address) < 2:
            return
        host = str(address[0])
        try:
            port = int(address[1])
        except (TypeError, ValueError):
            port = 0
        if is_loopback_host(host):
            return
        if self.allow_external:
            h_low = host.lower()
            if (h_low, port) in self._allowed_hosts:
                return
            if port == 443 and h_low in self._allowed_ips:
                return
        self._record_violation("socket_connect", f"{host}:{port}")

    def install(self) -> None:
        if self._installed:
            return
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        # Ensure tripwire log file exists even with zero violations.
        if not self.log_path.exists():
            self.log_path.write_text("", encoding="utf-8")

        self._resolve_allowlist_ips()
        tw = self

        orig_create_conn = socket.create_connection

        def _guarded_create_connection(address, *args, **kwargs):
            tw.check_address(address)
            return orig_create_conn(address, *args, **kwargs)

        socket.create_connection = _guarded_create_connection  # type: ignore[assignment]

        orig_sock_connect = socket.socket.connect

        def _guarded_sock_connect(sock_self, address):
            if sock_self.family in (socket.AF_INET, socket.AF_INET6):
                tw.check_address(address)
            return orig_sock_connect(sock_self, address)

        socket.socket.connect = _guarded_sock_connect  # type: ignore[method-assign]

        orig_urlopen = urllib.request.urlopen

        def _guarded_urlopen(url, *args, **kwargs):
            target = url.full_url if hasattr(url, "full_url") else str(url)
            tw.check_url(target)
            return orig_urlopen(url, *args, **kwargs)

        urllib.request.urlopen = _guarded_urlopen  # type: ignore[assignment]

        orig_http_req = http.client.HTTPConnection.request

        def _guarded_http_req(conn_self, method, url, *args, **kwargs):
            scheme = "https" if isinstance(conn_self, http.client.HTTPSConnection) else "http"
            full_url = f"{scheme}://{conn_self.host}{url}"
            tw.check_url(full_url)
            return orig_http_req(conn_self, method, url, *args, **kwargs)

        http.client.HTTPConnection.request = _guarded_http_req  # type: ignore[method-assign]

        try:
            import requests.sessions  # type: ignore[import-untyped]

            orig_req_send = requests.sessions.Session.request

            def _guarded_req_send(sess_self, method, url, *args, **kwargs):
                tw.check_url(str(url))
                return orig_req_send(sess_self, method, url, *args, **kwargs)

            requests.sessions.Session.request = _guarded_req_send  # type: ignore[method-assign]
        except Exception:
            pass

        self._installed = True

    def summary(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "installed": self._installed,
                "mode": "allowlist" if self.allow_external else "offline_block_all",
                "violations_count": len(self._violations),
                "allowed_hosts_count": len(self._allowed_hosts),
                "allowed_ws_urls_count": len(self._allowed_ws_urls),
                "allowed_get_paths_count": len(ALLOWED_GET_PATHS) if self.allow_external else 0,
            }


class SameLoopObserver:
    """Coletor read-only idêntico ao contrato do wrapper v3."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.schedule_trace: List[Dict[str, Any]] = []
        self.checkpoints: List[Dict[str, Any]] = []
        self.sync_events: List[Dict[str, Any]] = []
        self.drain_events: List[Dict[str, Any]] = []
        self.fences_opened: int = 0
        self.fences_released: int = 0
        self.in_flight_max: int = 0
        self.bot_ref: Optional[Any] = None
        self.wp_ref: Optional[Any] = None
        self._sync_checks: int = 0
        self._sync_incomplete_count: int = 0
        self._drain_checks: int = 0
        self._buffer_drain_timeout_count: int = 0
        self._queue_block_timeouts: Optional[int] = None

    def record_trace(self, event: str, close_ms: Optional[int], extra: Optional[Dict[str, Any]] = None) -> None:
        rec: Dict[str, Any] = {
            "event": event,
            "close_ms": close_ms,
            "wall_ms": int(time.time() * 1000),
            "mono_ms": round(time.monotonic() * 1000.0, 3),
            "thread": threading.current_thread().name,
        }
        if extra:
            rec.update(extra)
        with self.lock:
            self.schedule_trace.append(rec)

    def observe_flow_checkpoint(self, *, close_ms: int, coherent: Any, checkpoint: Any) -> None:
        coherent_bool = bool(coherent) if isinstance(coherent, bool) else None
        cp_coherent = checkpoint.get("checkpoint_coherent") if isinstance(checkpoint, dict) else None
        is_incomplete = coherent_bool is False or cp_coherent is False or checkpoint is None
        with self.lock:
            self._sync_checks += 1
            if is_incomplete:
                self._sync_incomplete_count += 1
            self.sync_events.append({
                "close_ms": int(close_ms),
                "coherent_arg": coherent_bool,
                "checkpoint_coherent": cp_coherent,
                "is_incomplete": is_incomplete,
                "wall_ms": int(time.time() * 1000),
            })

    def observe_buffer_drain(self, *, before_stats: Dict[str, Any], after_stats: Dict[str, Any]) -> None:
        b_buf = before_stats.get("buffer") if isinstance(before_stats.get("buffer"), dict) else {}
        a_buf = after_stats.get("buffer") if isinstance(after_stats.get("buffer"), dict) else {}
        if "dropped_shutdown_trades" not in a_buf and "current_size" not in a_buf:
            return
        before_drop = int(b_buf.get("dropped_shutdown_trades", 0))
        after_drop = int(a_buf.get("dropped_shutdown_trades", 0))
        rem_buf = int(a_buf.get("current_size", 0))
        rem_inflight = int(a_buf.get("in_flight_count", 0))
        timed_out = (after_drop > before_drop) or (rem_buf > 0) or (rem_inflight > 0)
        with self.lock:
            self._drain_checks += 1
            if timed_out:
                self._buffer_drain_timeout_count += 1
            self.drain_events.append({
                "before_dropped_shutdown": before_drop,
                "after_dropped_shutdown": after_drop,
                "remaining_buffer": rem_buf,
                "remaining_in_flight": rem_inflight,
                "drain_timeout_observed": timed_out,
                "wall_ms": int(time.time() * 1000),
            })

    def observe_window_checkpoint(self, *, bot: Any, close_ms: Optional[int], wp_obj: Any = None) -> None:
        if self.bot_ref is None:
            self.bot_ref = bot
        if wp_obj is not None:
            self.wp_ref = wp_obj
        tb = getattr(bot, "trades_buffer", None)
        buf_stats = tb.get_stats() if tb is not None and hasattr(tb, "get_stats") else {}
        in_flight = int((buf_stats.get("buffer") or {}).get("in_flight_count", 0))
        q_timeouts = None
        target_wp = self.wp_ref or getattr(bot, "window_processor", None)
        if target_wp is not None and hasattr(target_wp, "queue_block_timeouts_total"):
            raw_q = getattr(target_wp, "queue_block_timeouts_total")
            if isinstance(raw_q, int) and not isinstance(raw_q, bool):
                q_timeouts = raw_q
        with self.lock:
            self.fences_released += 1
            self.in_flight_max = max(self.in_flight_max, in_flight)
            if q_timeouts is not None:
                self._queue_block_timeouts = q_timeouts
            self.checkpoints.append({
                "close_ms": int(close_ms) if close_ms is not None else None,
                "wall_ms": int(time.time() * 1000),
                "in_flight": in_flight,
                "queue_block_timeouts_total": q_timeouts,
                "buffer_stats": buf_stats.get("buffer") or {},
                "processing_stats": buf_stats.get("processing") or {},
            })

    def build_summary(self) -> Dict[str, Any]:
        with self.lock:
            sync_val: Optional[int] = self._sync_incomplete_count if self._sync_checks > 0 else None
            if self._drain_checks > 0 or self._queue_block_timeouts is not None:
                drain_val: Optional[int] = (
                    (self._buffer_drain_timeout_count if self._drain_checks > 0 else 0)
                    + (self._queue_block_timeouts if self._queue_block_timeouts is not None else 0)
                )
            else:
                drain_val = None
            out: Dict[str, Any] = {
                "accepted": None,
                "processed": None,
                "duplicates": None,
                "drops": None,
                "mass_balance_ok": None,
                "fences_opened": self.fences_opened,
                "fences_released": self.fences_released,
                "remaining_fences": self.fences_opened - self.fences_released,
                "in_flight_max": self.in_flight_max,
                "checkpoints_count": len(self.checkpoints),
                "sync_checks_observed": self._sync_checks,
                "sync_incomplete": sync_val,
                "drain_checks_observed": self._drain_checks,
                "queue_block_timeouts_total": self._queue_block_timeouts,
                "drain_timeout": drain_val,
            }
            bot = self.bot_ref
        if bot is not None:
            tb = getattr(bot, "trades_buffer", None)
            if tb is not None and hasattr(tb, "get_stats"):
                st = tb.get_stats()
                buf = st.get("buffer") or {}
                proc_s = st.get("processing") or {}
                if "total_accepted_trades" in buf and "total_trades" in proc_s and "dropped_trades_count" in buf:
                    out["accepted"] = int(buf["total_accepted_trades"])
                    out["processed"] = int(proc_s["total_trades"])
                    out["drops"] = int(buf["dropped_trades_count"])
                    out["mass_balance_ok"] = (out["accepted"] == out["processed"]) and (out["drops"] == 0)
            dedup = getattr(bot, "trade_dedup", None)
            if dedup is not None and hasattr(dedup, "get_stats"):
                d_st = dedup.get_stats()
                if "duplicates" in d_st:
                    out["duplicates"] = int(d_st["duplicates"])
        out["gate_status"] = evaluate_same_loop_gate(out)
        return out


def evaluate_same_loop_gate(summary: Dict[str, Any]) -> str:
    """Gate fail-closed: ausência nunca vira PASS."""
    sync_val = summary.get("sync_incomplete")
    drain_val = summary.get("drain_timeout")
    if sync_val is None or drain_val is None:
        return "NOT_INSTRUMENTED"
    if sync_val != 0 or drain_val != 0:
        return "FAIL"
    if summary.get("mass_balance_ok") is not True:
        return "FAIL"
    if summary.get("remaining_fences") != 0:
        return "FAIL"
    if summary.get("in_flight_max") != 0:
        return "FAIL"
    if summary.get("sync_checks_observed", 0) <= 0:
        return "NOT_INSTRUMENTED"
    if summary.get("drain_checks_observed", 0) <= 0 and summary.get("queue_block_timeouts_total") is None:
        return "NOT_INSTRUMENTED"
    return "PASS"


def install_hooks(observer: SameLoopObserver) -> None:
    """Instala hooks read-only em módulos de produção sem alterar comportamento."""
    import fetchers.context_collector as cc_mod
    import market_orchestrator.market_orchestrator as mo_mod
    import market_orchestrator.windows.window_processor as wp_mod
    import trading.trade_buffer as tb_mod

    orig_fetch_ob = wp_mod.fetch_orderbook_with_retry

    def _traced_fetch_ob(bot, close_ms, *args, **kwargs):
        observer.record_trace("fetch_ob_start", int(close_ms))
        res = orig_fetch_ob(bot, close_ms, *args, **kwargs)
        f = (res.get("orderbook_freshness") if isinstance(res, dict) else None) or {}
        observer.record_trace("fetch_ob_end", int(close_ms), {
            "source": f.get("source"),
            "fresh_for_decision": f.get("fresh_for_decision"),
            "stale_reason": f.get("stale_reason"),
        })
        return res

    wp_mod.fetch_orderbook_with_retry = _traced_fetch_ob  # type: ignore[assignment]

    orig_stamp = wp_mod.stamp_orderbook_freshness

    def _traced_stamp(ob_event, *args, **kwargs):
        close_ms = kwargs.get("close_ms")
        res = orig_stamp(ob_event, *args, **kwargs)
        observer.record_trace("ob_consume", int(close_ms) if close_ms is not None else None, {
            "source": res.get("source"),
            "age_at_consume_ms": res.get("age_at_consume_ms"),
            "fresh_for_decision": res.get("fresh_for_decision"),
            "stale_reason": res.get("stale_reason"),
        })
        return res

    wp_mod.stamp_orderbook_freshness = _traced_stamp  # type: ignore[assignment]

    orig_get_ctx = cc_mod.ContextCollector.get_context

    def _traced_get_ctx(self, *args, **kwargs):
        observer.record_trace("get_context_start", None)
        try:
            return orig_get_ctx(self, *args, **kwargs)
        finally:
            observer.record_trace("get_context_end", None)

    cc_mod.ContextCollector.get_context = _traced_get_ctx  # type: ignore[method-assign]

    orig_capture_cp = mo_mod.EnhancedMarketBot._capture_flow_checkpoint_at_cutoff

    def _traced_capture_cp(self, *args, **kwargs):
        cp = orig_capture_cp(self, *args, **kwargs)
        observer.observe_flow_checkpoint(
            close_ms=int(kwargs.get("close_ms", 0)),
            coherent=kwargs.get("coherent"),
            checkpoint=cp,
        )
        return cp

    mo_mod.EnhancedMarketBot._capture_flow_checkpoint_at_cutoff = _traced_capture_cp  # type: ignore[method-assign]

    orig_stop_and_drain = tb_mod.AsyncTradeBuffer.stop

    async def _traced_stop_and_drain(self, *args, **kwargs):
        before = self.get_stats() if hasattr(self, "get_stats") else {}
        try:
            return await orig_stop_and_drain(self, *args, **kwargs)
        finally:
            after = self.get_stats() if hasattr(self, "get_stats") else {}
            observer.observe_buffer_drain(before_stats=before, after_stats=after)

    tb_mod.AsyncTradeBuffer.stop = _traced_stop_and_drain  # type: ignore[method-assign]

    orig_process_snap = wp_mod.process_window_snapshot

    def _traced_process_snap(bot, window_data, close_ms=None, cancel_event=None):
        with observer.lock:
            observer.fences_opened += 1
        try:
            return orig_process_snap(bot, window_data, close_ms=close_ms, cancel_event=cancel_event)
        finally:
            observer.observe_window_checkpoint(bot=bot, close_ms=close_ms)

    wp_mod.process_window_snapshot = _traced_process_snap  # type: ignore[assignment]

    orig_wp_start = wp_mod.WindowProcessor.start

    def _traced_wp_start(self, *args, **kwargs):
        observer.wp_ref = self
        return orig_wp_start(self, *args, **kwargs)

    wp_mod.WindowProcessor.start = _traced_wp_start  # type: ignore[method-assign]


def configure_safe_env(*, run_id: str, isolated: Dict[str, str], git_sha: str) -> Dict[str, str]:
    for key in SECRET_ENV_KEYS:
        os.environ.pop(key, None)

    data_dir = Path(isolated["data_dir"])
    safe_vars = {
        "LOAD_DOTENV": "0",
        "OBSERVATION_MODE": "1",
        "AI_ENABLED": "false",
        "HYBRID_ENABLED": "false",
        "EXECUTION_ENABLED": "false",
        "BOT_TEST_MODE": "1",
        "PAPER_SHADOW_ENABLED": "1",
        "PAPER_MODE": "FOLLOW_SIGNAL",
        "PAPER_COHORT_ID": run_id,
        "PAPER_SYMBOL": "BTCUSDT",
        "PAPER_TIMEFRAME": "1m",
        "PAPER_NOTIONAL_USDT": "100.0",
        "PAPER_HORIZON_S": "60",
        "PAPER_ORDER_TTL_MS": "5000",
        "PAPER_MAKER_FEE_BPS": "2.0",
        "PAPER_TAKER_FEE_BPS": "4.0",
        "PAPER_ENTRY_SLIPPAGE_BPS": "0.0",
        "PAPER_EXIT_SLIPPAGE_BPS": "0.0",
        "PAPER_COST_SOURCE": "binance_usdm_futures_standard",
        "PAPER_COST_EFFECTIVE_AT": "2026-01-01T00:00:00Z",
        "PAPER_DB_PATH": isolated["paper_db_path"],
        "PAPER_GIT_SHA": git_sha,
        "PROMETHEUS_PORT": "18000",
        "EVENT_SAVER_JSONL_ARCHIVE_DIR": isolated["archive_dir"],
        "EFFORT_RESPONSE_SHADOW_FILEPATH": str(
            data_dir / "datasets" / "shadow_effort_response.jsonl"
        ),
    }
    for k, v in safe_vars.items():
        os.environ[k] = v

    # Double-check forbidden host overrides.
    for host_env in ("HOST", "BIND_HOST", "HEALTH_HOST"):
        val = os.environ.get(host_env)
        if val is not None and not is_loopback_host(val):
            raise RuntimeError(f"UNSAFE_BIND_HOST_ENV: {host_env}={val!r}")
    return safe_vars


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Wrapper independente para sessão diagnóstica.")
    p.add_argument("--run-id", required=True)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--duration-seconds", type=int, required=True)
    p.add_argument("--repo", default=str(Path(__file__).resolve().parents[2]))
    p.add_argument("--git-sha", default="unknown")
    p.add_argument("--isolated-root", default=None)
    p.add_argument("--fake-mode", action="store_true")
    p.add_argument("--preflight-only", action="store_true")
    return p.parse_args()


def main() -> int:
    import psutil

    args = parse_args()
    out_dir = Path(args.out_dir).resolve()
    repo = Path(args.repo).resolve()
    if args.duration_seconds <= 0:
        print("INVALID_DURATION_SECONDS", file=sys.stderr)
        return 2

    out_dir.mkdir(parents=True, exist_ok=True)
    if str(repo) not in sys.path:
        sys.path.insert(0, str(repo))

    try:
        isolated = prepare_isolated_environment(
            out_dir=out_dir,
            repo=repo,
            isolated_root=Path(args.isolated_root) if args.isolated_root else None,
        )
    except Exception as exc:
        print(f"ISOLATED_ENV_PREPARE_FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    os.chdir(isolated["isolated_root"])

    mode = "fake" if args.fake_mode else "real"
    started_utc = utc_iso()
    t0 = time.monotonic()

    # Write real PID immediately (always in run_dir root, never inside operational_env).
    pid_path = out_dir / "robot.pid"
    pid_path.write_text(str(os.getpid()), encoding="ascii")

    # Configure and validate safe env + PAPER_* (all paths point into isolated env).
    safe_vars = configure_safe_env(run_id=args.run_id, isolated=isolated, git_sha=args.git_sha)
    bootstrap_info = bootstrap_isolated_environment(repo=repo, isolated=isolated)
    bootstrap_ok = bool(bootstrap_info.get("success"))

    # Fake mode executa a MESMA verificação de startup do main.py real
    # (verify_startup_preflight + lock CLEAN->RUNNING) no ambiente isolado.
    # O lock permanece RUNNING durante a sessão fake e é liberado no encerramento.
    startup_info: Optional[Dict[str, Any]] = None
    startup_lock: Optional[Any] = None
    startup_ok = True
    if bootstrap_ok and args.fake_mode:
        startup_info, startup_lock = run_fake_startup_verification()
        startup_ok = bool(startup_info.get("preflight_ok") and startup_info.get("lock_acquired"))
    elif args.fake_mode:
        startup_info = {
            "executed_by": "engineering_wrapper.fake_mode",
            "same_gate_as_real_main_py": True,
            "data_dir": str(Path(isolated["data_dir"]).resolve()),
            "lock_path": str(Path(isolated["lock_path"]).resolve()),
            "preflight_ok": False,
            "lock_acquired": False,
            "reason": "bootstrap_failed",
        }
        startup_ok = False

    paper_valid = False
    paper_error: Optional[str] = None
    try:
        from paper_trading.config import parse_shadow_config

        cfg_check = parse_shadow_config(os.environ)
        paper_valid = bool(cfg_check.is_valid and cfg_check.config is not None)
        paper_error = None if paper_valid else str(cfg_check.error)
    except Exception as exc:
        paper_valid = False
        paper_error = f"{type(exc).__name__}: {exc}"

    # Enforce loopback-only bind on ThreadingHTTPServer.
    observed_binds: List[Dict[str, Any]] = []
    orig_http_init = http.server.ThreadingHTTPServer.__init__

    def _obs_http_init(self, server_address, RequestHandlerClass, bind_and_activate=True):
        observed_binds.append({"host": server_address[0], "port": server_address[1]})
        if not is_loopback_host(str(server_address[0])):
            raise RuntimeError(f"HEALTH_BIND_NOT_LOOPBACK: {server_address!r}")
        return orig_http_init(self, server_address, RequestHandlerClass, bind_and_activate)

    http.server.ThreadingHTTPServer.__init__ = _obs_http_init  # type: ignore[method-assign]

    loopback_guard_self_test = "NOT_INSTRUMENTED"
    if args.fake_mode:
        try:
            dummy = object.__new__(http.server.ThreadingHTTPServer)
            http.server.ThreadingHTTPServer.__init__(dummy, ("0.0.0.0", 0), None, False)  # type: ignore[arg-type]
            loopback_guard_self_test = "FAIL"
        except RuntimeError as exc:
            loopback_guard_self_test = "PASS" if "HEALTH_BIND_NOT_LOOPBACK" in str(exc) else "FAIL"
        observed_binds.clear()

    # Install self-contained network tripwire.
    tripwire = SelfContainedTripwire(
        allow_external=(not args.fake_mode),
        log_path=out_dir / "tripwire.jsonl",
    )
    tripwire.install()

    # In fake mode, verify offline tripwire blocks external sockets (without touching network).
    offline_tripwire_self_test = "NOT_INSTRUMENTED"
    if args.fake_mode:
        try:
            tripwire.check_address(("fapi.binance.com", 443))
            offline_tripwire_self_test = "FAIL"
        except TripwireViolation:
            # Clear the synthetic self-test violation so it doesn't count as a real violation.
            with tripwire._lock:
                tripwire._violations.clear()
                tripwire.log_path.write_text("", encoding="utf-8")
            offline_tripwire_self_test = "PASS"

    preflight: Dict[str, Any] = {
        "run_id": args.run_id,
        "mode": mode,
        "checked_utc": utc_iso(),
        "robot_pid": os.getpid(),
        "secrets_stripped": all(k not in os.environ for k in SECRET_ENV_KEYS),
        "safe_flags": {
            "LOAD_DOTENV": safe_vars["LOAD_DOTENV"],
            "OBSERVATION_MODE": safe_vars["OBSERVATION_MODE"],
            "AI_ENABLED": safe_vars["AI_ENABLED"],
            "HYBRID_ENABLED": safe_vars["HYBRID_ENABLED"],
            "EXECUTION_ENABLED": safe_vars["EXECUTION_ENABLED"],
            "BOT_TEST_MODE": safe_vars["BOT_TEST_MODE"],
            "PAPER_SHADOW_ENABLED": safe_vars["PAPER_SHADOW_ENABLED"],
            "PAPER_MODE": safe_vars["PAPER_MODE"],
            "PROMETHEUS_PORT": safe_vars["PROMETHEUS_PORT"],
        },
        "paper_config_valid": paper_valid,
        "paper_config_error": paper_error,
        "allowlist_mode": "offline_block_all" if args.fake_mode else "strict_public_readonly",
        "allowlist_hosts": [f"{h}:{p}" for h, p in ALLOWED_HOSTS] if not args.fake_mode else [],
        "allowlist_ws_urls": list(ALLOWED_WS_URLS) if not args.fake_mode else [],
        "loopback_bind_enforced": True,
        "loopback_guard_self_test": loopback_guard_self_test,
        "offline_tripwire_self_test": offline_tripwire_self_test,
        "isolated_env": isolated,
        "bootstrap": bootstrap_info,
        "startup_verification": startup_info,
    }
    atomic_write_json(out_dir / "preflight.json", preflight)

    def _release_fake_startup_lock(*, persist_preflight: bool = True) -> None:
        nonlocal startup_lock
        if startup_lock is not None:
            release_startup_lock(startup_lock, startup_info, isolated)
            startup_lock = None
            if persist_preflight:
                atomic_write_json(out_dir / "preflight.json", preflight)

    if not bootstrap_ok:
        print(f"PREFLIGHT_BOOTSTRAP_FAILED: {bootstrap_info}", file=sys.stderr)
        return 2
    if args.fake_mode and not startup_ok:
        _release_fake_startup_lock()
        print(f"PREFLIGHT_STARTUP_VERIFICATION_FAILED: {startup_info}", file=sys.stderr)
        return 2
    if not paper_valid:
        _release_fake_startup_lock()
        print(f"PREFLIGHT_PAPER_CONFIG_FAILED: {paper_error}", file=sys.stderr)
        return 2
    if args.fake_mode and (loopback_guard_self_test != "PASS" or offline_tripwire_self_test != "PASS"):
        _release_fake_startup_lock()
        print("PREFLIGHT_OFFLINE_GUARD_FAILED", file=sys.stderr)
        return 2
    if args.preflight_only:
        _release_fake_startup_lock()
        print("PREFLIGHT_OK")
        return 0

    raw_trades_path = out_dir / "raw_trades.jsonl"
    proc = psutil.Process(os.getpid())
    rss_start = round(proc.memory_info().rss / (1024 * 1024), 3)

    stop_event = threading.Event()
    received_signal: Dict[str, Optional[str]] = {"name": None}

    def _handle_signal(signum, _frame) -> None:
        try:
            received_signal["name"] = signal.Signals(signum).name
        except Exception:
            received_signal["name"] = str(signum)
        stop_event.set()

    for sig_name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _handle_signal)
            except Exception:
                pass

    exit_code = 0
    err: Optional[str] = None
    termination_reason = "normal_completion"
    observer: Optional[SameLoopObserver] = None
    fake_trades_written: Optional[int] = None

    if args.fake_mode:
        # Offline simulation: zero network, zero main.py import.
        fake_trades_written = 0
        deadline = t0 + float(args.duration_seconds)
        try:
            with raw_trades_path.open("w", encoding="utf-8", buffering=1) as fh:
                while not stop_event.is_set():
                    now = time.monotonic()
                    if now >= deadline:
                        break
                    fake_trades_written += 1
                    fh.write(json.dumps({
                        "fake": True,
                        "seq": fake_trades_written,
                        "ts_utc": utc_iso(),
                        "symbol": "BTCUSDT",
                        "price": 100000.0 + (fake_trades_written % 10),
                        "qty": 0.001,
                    }) + "\n")
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    stop_event.wait(min(1.0, remaining))
            if received_signal["name"] is not None:
                exit_code = 143 if received_signal["name"] == "SIGTERM" else 130
                termination_reason = f"signal_received:{received_signal['name']}"
        except Exception as exc:
            exit_code = 1
            err = f"{type(exc).__name__}: {exc}"
            termination_reason = "wrapper_exception"
    else:
        # Real diagnostic session via main.py (never invoked in offline test round).
        observer = SameLoopObserver()
        install_hooks(observer)
        sys.argv = [
            str(repo / "main.py"),
            "--duration-seconds", str(args.duration_seconds),
            "--dump-raw-trades", str(raw_trades_path),
        ]
        # CWD permanece no ambiente isolado (operational_env) para que todos os
        # caminhos relativos de produção (dados/, fallback_events/, backups/,
        # logs/) sejam resolvidos dentro do run_dir desta sessão.
        os.chdir(isolated["isolated_root"])
        try:
            runpy.run_path(str(repo / "main.py"), run_name="__main__")
        except SystemExit as exc:
            exit_code = int(exc.code) if isinstance(exc.code, int) else (0 if exc.code is None else 1)
            if exit_code != 0:
                termination_reason = f"main_system_exit:{exit_code}"
        except KeyboardInterrupt:
            exit_code = 130
            termination_reason = "keyboard_interrupt"
        except Exception as exc:
            exit_code = 1
            err = f"{type(exc).__name__}: {exc}"
            termination_reason = "main_exception"

    # Libera o lock do fake mode ao final e exige retorno comprovado a CLEAN.
    _release_fake_startup_lock(persist_preflight=False)
    if (
        args.fake_mode
        and startup_info is not None
        and startup_info.get("lock_status_after_release") != "CLEAN"
        and exit_code == 0
    ):
        exit_code = 1
        err = f"lock_status_after_release={startup_info.get('lock_status_after_release')}"
        termination_reason = "lock_not_clean_after_release"

    elapsed_s = round(time.monotonic() - t0, 3)
    finished_utc = utc_iso()
    rss_end = round(proc.memory_info().rss / (1024 * 1024), 3)
    threads_end = [{"name": t.name, "daemon": t.daemon, "alive": t.is_alive()} for t in threading.enumerate()]

    if observer is not None:
        for name, rows in (
            ("orderbook_schedule_trace.jsonl", observer.schedule_trace),
            ("same_loop_checkpoints.jsonl", observer.checkpoints),
            ("sync_checkpoint_events.jsonl", observer.sync_events),
            ("drain_events.jsonl", observer.drain_events),
        ):
            (out_dir / name).write_text(
                "\n".join(json.dumps(r) for r in rows) + ("\n" if rows else ""),
                encoding="utf-8",
            )
        same_loop_summary: Dict[str, Any] = observer.build_summary()
    else:
        same_loop_summary = {
            "gate_status": "NOT_INSTRUMENTED",
            "reason": "fake_mode_skips_main_py_hooks",
        }

    summary: Dict[str, Any] = {
        "run_id": args.run_id,
        "mode": mode,
        "robot_pid": os.getpid(),
        "started_utc": started_utc,
        "finished_utc": finished_utc,
        "target_duration_s": args.duration_seconds,
        "elapsed_s": elapsed_s,
        "exit_code": exit_code,
        "termination_reason": termination_reason,
        "error": err,
        "observed_http_binds": observed_binds if not args.fake_mode else None,
        "loopback_guard_self_test": loopback_guard_self_test,
        "offline_tripwire_self_test": offline_tripwire_self_test,
        "same_loop": same_loop_summary,
        "fake_trades_written": fake_trades_written,
        "rss_start_mb": rss_start,
        "rss_end_mb": rss_end,
        "threads_end": threads_end,
        "tripwire_summary": tripwire.summary(),
        "isolated_env": isolated,
        "bootstrap": bootstrap_info,
        "startup_verification": startup_info,
    }
    atomic_write_json(out_dir / "wrapper_summary.json", summary)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
