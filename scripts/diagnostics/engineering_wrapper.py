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


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _snapshot_buffer_for_fence(
    tb: Any,
    fence: Any,
    *,
    check_already_released: bool = False,
) -> Dict[str, Any]:
    """Lê atomicamente o estado do AsyncTradeBuffer separado em seq <= cutoff e seq > cutoff.

    Respeita a ordem de locks do AsyncTradeBuffer (_buffer_lock seguido de _processing_lock,
    nunca aninhados) e não altera ordem, filas nem estado do processamento.
    """
    cutoff_seq = getattr(fence, "cutoff_seq", None)
    cutoff_valid = _is_strict_int(cutoff_seq) and int(cutoff_seq) >= 0
    buf_lock = getattr(tb, "_buffer_lock", None)
    proc_lock = getattr(tb, "_processing_lock", None)

    if buf_lock is None:
        return {
            "already_released": False,
            "seq_inspection_valid": False,
            "in_flight_pre_cutoff": 0,
            "in_flight_post_cutoff": 0,
            "queued_pre_cutoff": 0,
            "queued_post_cutoff": 0,
            "pre_cutoff_seqs_sample": [],
            "post_cutoff_seq_range": None,
            "shutdown_drops_since_open": 0,
            "in_flight_total": 0,
            "queued_total": 0,
            "accepted_total": None,
            "processed_total": None,
            "active_fences_in_deque": None,
        }

    seq_valid = bool(cutoff_valid)
    in_flight_pre = 0
    in_flight_post = 0
    queued_pre = 0
    queued_post = 0
    pre_seqs_sample: List[int] = []
    post_min_seq: Optional[int] = None
    post_max_seq: Optional[int] = None
    accepted_total: Optional[int] = None
    shutdown_drops_since_open = 0
    in_flight_total = 0
    queued_total = 0
    active_fences_in_deque: Optional[int] = None

    with buf_lock:
        if check_already_released and bool(getattr(fence, "released", False)):
            return {"already_released": True}

        raw_if_count = getattr(tb, "_in_flight_count", None)
        raw_if_items = getattr(tb, "_current_in_flight_trades", None)
        raw_buf = getattr(tb, "_buffer", None)

        if not (
            _is_strict_int(raw_if_count)
            and int(raw_if_count) >= 0
            and isinstance(raw_if_items, list)
            and len(raw_if_items) == int(raw_if_count)
            and raw_buf is not None
            and hasattr(raw_buf, "__len__")
            and hasattr(raw_buf, "__iter__")
        ):
            seq_valid = False

        if isinstance(raw_if_items, list):
            in_flight_total = len(raw_if_items)
            for item in raw_if_items:
                if (
                    isinstance(item, tuple)
                    and len(item) >= 3
                    and _is_strict_int(item[2])
                    and int(item[2]) > 0
                    and cutoff_valid
                ):
                    seq = int(item[2])
                    if seq <= int(cutoff_seq):
                        in_flight_pre += 1
                        if len(pre_seqs_sample) < 16:
                            pre_seqs_sample.append(seq)
                    else:
                        in_flight_post += 1
                        post_min_seq = seq if post_min_seq is None else min(post_min_seq, seq)
                        post_max_seq = seq if post_max_seq is None else max(post_max_seq, seq)
                else:
                    seq_valid = False

        if raw_buf is not None and hasattr(raw_buf, "__iter__"):
            buf_snapshot = list(raw_buf)
            queued_total = len(buf_snapshot)
            for item in buf_snapshot:
                if (
                    isinstance(item, tuple)
                    and len(item) >= 3
                    and _is_strict_int(item[2])
                    and int(item[2]) > 0
                    and cutoff_valid
                ):
                    seq = int(item[2])
                    if seq <= int(cutoff_seq):
                        queued_pre += 1
                        if len(pre_seqs_sample) < 16:
                            pre_seqs_sample.append(seq)
                    else:
                        queued_post += 1
                        post_min_seq = seq if post_min_seq is None else min(post_min_seq, seq)
                        post_max_seq = seq if post_max_seq is None else max(post_max_seq, seq)
                else:
                    seq_valid = False

        raw_acc = getattr(tb, "_total_accepted_trades", None)
        if _is_strict_int(raw_acc) and int(raw_acc) >= 0:
            accepted_total = int(raw_acc)
        else:
            seq_valid = False

        raw_drop_sd = getattr(tb, "_dropped_shutdown_trades", None)
        raw_base_sd = getattr(fence, "baseline_shutdown_drops", 0)
        if _is_strict_int(raw_drop_sd) and _is_strict_int(raw_base_sd):
            diff_sd = int(raw_drop_sd) - int(raw_base_sd)
            if diff_sd < 0:
                seq_valid = False
            else:
                shutdown_drops_since_open = diff_sd
        else:
            seq_valid = False

        raw_fences = getattr(tb, "_fences", None)
        if raw_fences is not None and hasattr(raw_fences, "__len__"):
            active_fences_in_deque = sum(
                1 for f in raw_fences if not bool(getattr(f, "released", False))
            )
        else:
            seq_valid = False

    processed_total: Optional[int] = None
    if proc_lock is not None:
        with proc_lock:
            raw_proc = getattr(tb, "_total_trades_processed", None)
            if _is_strict_int(raw_proc) and int(raw_proc) >= 0:
                processed_total = int(raw_proc)
            else:
                seq_valid = False
    else:
        seq_valid = False

    return {
        "already_released": False,
        "seq_inspection_valid": seq_valid,
        "in_flight_pre_cutoff": in_flight_pre,
        "in_flight_post_cutoff": in_flight_post,
        "queued_pre_cutoff": queued_pre,
        "queued_post_cutoff": queued_post,
        "pre_cutoff_seqs_sample": pre_seqs_sample,
        "post_cutoff_seq_range": (
            [post_min_seq, post_max_seq]
            if (post_min_seq is not None and post_max_seq is not None)
            else None
        ),
        "shutdown_drops_since_open": shutdown_drops_since_open,
        "in_flight_total": in_flight_total,
        "queued_total": queued_total,
        "accepted_total": accepted_total,
        "processed_total": processed_total,
        "active_fences_in_deque": active_fences_in_deque,
    }


class SameLoopObserver:
    """Coletor read-only por BufferCutoffFence real (pré vs pós-cutoff)."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self._tls = threading.local()
        self.hooks_installed: bool = False
        self.schedule_trace: List[Dict[str, Any]] = []
        self.checkpoints: List[Dict[str, Any]] = []
        self.sync_events: List[Dict[str, Any]] = []
        self.drain_events: List[Dict[str, Any]] = []
        self.raw_orderbook_snapshots: List[Dict[str, Any]] = []
        self.raw_derivatives_fetches: List[Dict[str, Any]] = []
        self.raw_capture_errors: int = 0
        self.raw_capture_error_samples: List[str] = []
        self._active_ob_close_ms: Optional[int] = None
        self._last_derivatives_fetch_id: Optional[int] = None
        self._next_derivatives_fetch_id: int = 0

        self._fences_by_key: Dict[Tuple[int, int], Dict[str, Any]] = {}
        self.fences_opened: int = 0
        self.fences_released: int = 0
        self.untracked_fence_releases: int = 0
        self.unassociated_fences_count: int = 0
        self.invalid_seq_inspections: int = 0

        self.pre_cutoff_in_flight_max: int = 0
        self.pre_cutoff_queued_max: int = 0
        self.pre_cutoff_pending_max: int = 0
        self.pre_cutoff_pending_fences_count: int = 0
        self.pre_cutoff_shutdown_drops_total: int = 0

        self.post_cutoff_in_flight_max: int = 0
        self.post_cutoff_queued_max: int = 0
        self.post_cutoff_pending_max: int = 0
        self.in_flight_total_at_release_max: int = 0
        self.in_flight_max: int = 0

        self.window_snapshots_observed: int = 0
        self.in_flight_post_window_snapshot_max: int = 0

        self.bot_ref: Optional[Any] = None
        self.tb_ref: Optional[Any] = None
        self.wp_ref: Optional[Any] = None
        self._sync_checks: int = 0
        self._sync_incomplete_count: int = 0
        self._unmatched_sync_checks: int = 0
        self._drain_checks: int = 0
        self._buffer_drain_timeout_count: int = 0
        self._queue_block_timeouts: Optional[int] = None

    def record_raw_capture_error(self, source: str, exc: Exception) -> None:
        with self.lock:
            self.raw_capture_errors += 1
            if len(self.raw_capture_error_samples) < 20:
                self.raw_capture_error_samples.append(f"{source}:{type(exc).__name__}:{exc}")

    def record_raw_orderbook_snapshot(
        self,
        *,
        symbol: Optional[str],
        raw_data: Any,
        close_ms: Optional[int] = None,
    ) -> None:
        """Captura cópia somente-leitura do snapshot L2 bruto já recebido pelo robô."""
        try:
            if not isinstance(raw_data, dict):
                return
            bids = raw_data.get("bids")
            asks = raw_data.get("asks")
            if not isinstance(bids, list) or not isinstance(asks, list):
                return
            with self.lock:
                effective_close_ms = close_ms if close_ms is not None else self._active_ob_close_ms
                self.raw_orderbook_snapshots.append({
                    "wall_ms": int(time.time() * 1000),
                    "mono_ms": round(time.monotonic() * 1000.0, 3),
                    "close_ms": int(effective_close_ms) if _is_strict_int(effective_close_ms) else None,
                    "symbol": str(symbol) if symbol is not None else None,
                    "lastUpdateId": raw_data.get("lastUpdateId"),
                    "E": raw_data.get("E"),
                    "T": raw_data.get("T"),
                    "bids": [[lvl[0], lvl[1]] for lvl in bids if isinstance(lvl, (list, tuple)) and len(lvl) >= 2],
                    "asks": [[lvl[0], lvl[1]] for lvl in asks if isinstance(lvl, (list, tuple)) and len(lvl) >= 2],
                })
        except Exception as exc:
            self.record_raw_capture_error("orderbook_snapshot", exc)

    def record_raw_derivatives_fetch(
        self,
        *,
        raw_responses: Dict[str, Any],
        derived: Any = None,
        close_ms: Optional[int] = None,
    ) -> None:
        """Captura respostas brutas de funding, OI e long/short já recebidas pelo robô."""
        try:
            now_wall = int(time.time() * 1000)
            now_mono = round(time.monotonic() * 1000.0, 3)
            with self.lock:
                self._next_derivatives_fetch_id += 1
                fetch_id = self._next_derivatives_fetch_id
                self._last_derivatives_fetch_id = fetch_id
                effective_close_ms = close_ms if close_ms is not None else self._active_ob_close_ms
                self.raw_derivatives_fetches.append({
                    "fetch_id": fetch_id,
                    "fetched_at_ms": now_wall,
                    "mono_ms": now_mono,
                    "window_close_ms": int(effective_close_ms) if _is_strict_int(effective_close_ms) else None,
                    "raw_responses": raw_responses,
                    "derived": derived if isinstance(derived, dict) else None,
                })
        except Exception as exc:
            self.record_raw_capture_error("derivatives_fetch", exc)

    def build_raw_capture_summary(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "orderbook_snapshots_count": len(self.raw_orderbook_snapshots),
                "derivatives_fetches_count": len(self.raw_derivatives_fetches),
                "errors_count": self.raw_capture_errors,
                "error_samples": list(self.raw_capture_error_samples),
                "status": "OK_WITH_ERRORS" if self.raw_capture_errors > 0 else "OK",
            }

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

    def _find_fence_record_unlocked(
        self,
        fence: Any,
        buffer: Any = None,
    ) -> Optional[Dict[str, Any]]:
        fence_id = getattr(fence, "fence_id", None)
        if buffer is not None and _is_strict_int(fence_id):
            rec = self._fences_by_key.get((id(buffer), int(fence_id)))
            if rec is not None:
                return rec
        for rec in self._fences_by_key.values():
            if rec.get("fence_obj") is fence:
                return rec
        return None

    def observe_fence_open(
        self,
        *,
        tb: Any,
        fence: Any,
        bot: Any = None,
        explicit_close_ms: Optional[int] = None,
        tentative_close_ms: Optional[int] = None,
    ) -> None:
        if fence is None:
            return
        open_snap = _snapshot_buffer_for_fence(tb, fence)
        fence_id = getattr(fence, "fence_id", None)
        cutoff_seq = getattr(fence, "cutoff_seq", None)
        valid_ids = (
            _is_strict_int(fence_id)
            and int(fence_id) > 0
            and _is_strict_int(cutoff_seq)
            and int(cutoff_seq) >= 0
        )
        now_wall = int(time.time() * 1000)
        now_mono = time.monotonic() * 1000.0

        with self.lock:
            self.tb_ref = tb
            if bot is not None and self.bot_ref is None:
                self.bot_ref = bot
            self.fences_opened += 1
            key = (
                (id(tb), int(fence_id))
                if _is_strict_int(fence_id)
                else (id(tb), -self.fences_opened)
            )
            duplicate_key = key in self._fences_by_key
            self._fences_by_key[key] = {
                "key": key,
                "fence_obj": fence,
                "tb_ref": tb,
                "fence_id": int(fence_id) if _is_strict_int(fence_id) else None,
                "cutoff_seq": int(cutoff_seq) if _is_strict_int(cutoff_seq) else None,
                "close_ms": None,
                "tentative_close_ms": None,
                "close_ms_confirmed": False,
                "association_ambiguous": (not valid_ids) or duplicate_key,
                "opened_wall_ms": now_wall,
                "opened_mono_ms": now_mono,
                "open_snapshot": open_snap,
                "sync_events_count": 0,
                "sync_coherent": None,
                "sync_is_incomplete": None,
                "released": False,
            }

        if tentative_close_ms is not None:
            self.associate_fence_close_ms(
                fence, tentative_close_ms, buffer=tb, tentative=True
            )
        if explicit_close_ms is not None:
            self.associate_fence_close_ms(
                fence, explicit_close_ms, buffer=tb, tentative=False
            )

    def associate_fence_close_ms(
        self,
        fence: Any,
        close_ms: Optional[int],
        *,
        buffer: Any = None,
        tentative: bool = False,
    ) -> None:
        if fence is None:
            return
        with self.lock:
            rec = self._find_fence_record_unlocked(fence, buffer=buffer)
            if rec is None:
                return
            if not _is_strict_int(close_ms) or int(close_ms) <= 0:
                if not tentative:
                    rec["association_ambiguous"] = True
                    rec["close_ms_confirmed"] = False
                return
            cms = int(close_ms)
            if tentative:
                if rec["tentative_close_ms"] is None:
                    rec["tentative_close_ms"] = cms
                elif rec["tentative_close_ms"] != cms:
                    rec["association_ambiguous"] = True
                    rec["close_ms_confirmed"] = False
                return

            if (
                rec["tentative_close_ms"] is not None
                and rec["tentative_close_ms"] != cms
            ):
                rec["association_ambiguous"] = True
                rec["close_ms_confirmed"] = False
            elif rec["close_ms_confirmed"] and rec["close_ms"] != cms:
                rec["association_ambiguous"] = True
                rec["close_ms_confirmed"] = False
            elif not rec["association_ambiguous"]:
                rec["close_ms"] = cms
                rec["close_ms_confirmed"] = True

    def record_fence_release(
        self,
        *,
        tb: Any,
        fence: Any,
        pre_release_snap: Dict[str, Any],
        released_confirmed: bool,
        buf_stats: Dict[str, Any],
    ) -> None:
        now_wall = int(time.time() * 1000)
        now_mono = time.monotonic() * 1000.0
        if_pre = int(pre_release_snap.get("in_flight_pre_cutoff", 0))
        if_post = int(pre_release_snap.get("in_flight_post_cutoff", 0))
        q_pre = int(pre_release_snap.get("queued_pre_cutoff", 0))
        q_post = int(pre_release_snap.get("queued_post_cutoff", 0))
        pend_pre = if_pre + q_pre
        pend_post = if_post + q_post
        drops_since_open = int(pre_release_snap.get("shutdown_drops_since_open", 0))

        with self.lock:
            self.tb_ref = tb
            q_timeouts: Optional[int] = None
            target_wp = self.wp_ref or (
                getattr(self.bot_ref, "window_processor", None)
                if self.bot_ref is not None
                else None
            )
            if target_wp is not None:
                raw_q = getattr(target_wp, "queue_block_timeouts_total", None)
                if _is_strict_int(raw_q):
                    q_timeouts = int(raw_q)
                    self._queue_block_timeouts = q_timeouts

            self.pre_cutoff_in_flight_max = max(self.pre_cutoff_in_flight_max, if_pre)
            self.pre_cutoff_queued_max = max(self.pre_cutoff_queued_max, q_pre)
            self.pre_cutoff_pending_max = max(self.pre_cutoff_pending_max, pend_pre)
            if pend_pre > 0:
                self.pre_cutoff_pending_fences_count += 1
            if drops_since_open > 0:
                self.pre_cutoff_shutdown_drops_total += drops_since_open

            self.post_cutoff_in_flight_max = max(self.post_cutoff_in_flight_max, if_post)
            self.post_cutoff_queued_max = max(self.post_cutoff_queued_max, q_post)
            self.post_cutoff_pending_max = max(self.post_cutoff_pending_max, pend_post)
            self.in_flight_total_at_release_max = max(
                self.in_flight_total_at_release_max, if_pre + if_post
            )
            self.in_flight_max = self.pre_cutoff_in_flight_max

            rec = self._find_fence_record_unlocked(fence, buffer=tb)
            if rec is None or rec.get("released") is True:
                self.untracked_fence_releases += 1
                if not (pre_release_snap.get("seq_inspection_valid") and released_confirmed):
                    self.invalid_seq_inspections += 1
                self.checkpoints.append({
                    "idx": len(self.checkpoints),
                    "fence_id": getattr(fence, "fence_id", None),
                    "cutoff_seq": getattr(fence, "cutoff_seq", None),
                    "close_ms": None,
                    "close_ms_associated": False,
                    "association_ambiguous": True,
                    "untracked_release": True,
                    "opened_wall_ms": None,
                    "wall_ms": now_wall,
                    "hold_duration_ms": None,
                    "seq_inspection_valid": bool(pre_release_snap.get("seq_inspection_valid")),
                    "released_confirmed": released_confirmed,
                    "in_flight": if_pre,
                    "in_flight_pre_cutoff": if_pre,
                    "in_flight_post_cutoff": if_post,
                    "queued_pre_cutoff": q_pre,
                    "queued_post_cutoff": q_post,
                    "pending_pre_cutoff": pend_pre,
                    "pending_post_cutoff": pend_post,
                    "pre_cutoff_seqs_sample": pre_release_snap.get("pre_cutoff_seqs_sample", []),
                    "post_cutoff_seq_range": pre_release_snap.get("post_cutoff_seq_range"),
                    "shutdown_drops_since_open": drops_since_open,
                    "in_flight_total_at_release": if_pre + if_post,
                    "queued_total_at_release": q_pre + q_post,
                    "sync_events_count": 0,
                    "sync_is_incomplete": None,
                    "queue_block_timeouts_total": q_timeouts,
                    "buffer_stats": buf_stats.get("buffer") or {},
                    "processing_stats": buf_stats.get("processing") or {},
                })
                return

            rec["released"] = True
            self.fences_released += 1

            open_snap = rec.get("open_snapshot") or {}
            seq_ok = bool(
                open_snap.get("seq_inspection_valid")
                and pre_release_snap.get("seq_inspection_valid")
                and released_confirmed
            )
            if not seq_ok:
                self.invalid_seq_inspections += 1

            close_ms_associated = bool(
                rec.get("close_ms_confirmed")
                and (not rec.get("association_ambiguous"))
                and _is_strict_int(rec.get("close_ms"))
                and int(rec["close_ms"]) > 0
            )
            if not close_ms_associated:
                self.unassociated_fences_count += 1

            hold_ms: Optional[float] = None
            if isinstance(rec.get("opened_mono_ms"), (int, float)):
                hold_ms = round(max(0.0, now_mono - float(rec["opened_mono_ms"])), 3)

            self.checkpoints.append({
                "idx": len(self.checkpoints),
                "fence_id": rec.get("fence_id"),
                "cutoff_seq": rec.get("cutoff_seq"),
                "close_ms": rec.get("close_ms") if close_ms_associated else None,
                "close_ms_associated": close_ms_associated,
                "association_ambiguous": bool(rec.get("association_ambiguous")),
                "untracked_release": False,
                "opened_wall_ms": rec.get("opened_wall_ms"),
                "wall_ms": now_wall,
                "hold_duration_ms": hold_ms,
                "seq_inspection_valid": seq_ok,
                "released_confirmed": released_confirmed,
                "in_flight": if_pre,
                "in_flight_pre_cutoff": if_pre,
                "in_flight_post_cutoff": if_post,
                "queued_pre_cutoff": q_pre,
                "queued_post_cutoff": q_post,
                "pending_pre_cutoff": pend_pre,
                "pending_post_cutoff": pend_post,
                "pre_cutoff_seqs_sample": pre_release_snap.get("pre_cutoff_seqs_sample", []),
                "post_cutoff_seq_range": pre_release_snap.get("post_cutoff_seq_range"),
                "shutdown_drops_since_open": drops_since_open,
                "in_flight_total_at_release": if_pre + if_post,
                "queued_total_at_release": q_pre + q_post,
                "accepted_at_open": open_snap.get("accepted_total"),
                "accepted_at_release": pre_release_snap.get("accepted_total"),
                "processed_at_release": pre_release_snap.get("processed_total"),
                "sync_events_count": rec.get("sync_events_count", 0),
                "sync_is_incomplete": rec.get("sync_is_incomplete"),
                "queue_block_timeouts_total": q_timeouts,
                "buffer_stats": buf_stats.get("buffer") or {},
                "processing_stats": buf_stats.get("processing") or {},
            })

    def observe_flow_checkpoint(self, *, close_ms: Any, coherent: Any, checkpoint: Any) -> None:
        close_ms_valid = _is_strict_int(close_ms) and int(close_ms) > 0
        coherent_bool = coherent if isinstance(coherent, bool) else None
        cp_coherent = checkpoint.get("checkpoint_coherent") if isinstance(checkpoint, dict) else None
        is_incomplete = (
            (not close_ms_valid)
            or (coherent_bool is not True)
            or (cp_coherent is False)
            or (not isinstance(checkpoint, dict))
        )
        matched_fence_id: Optional[int] = None
        with self.lock:
            self._sync_checks += 1
            if is_incomplete:
                self._sync_incomplete_count += 1

            if close_ms_valid:
                cms = int(close_ms)
                candidates = [
                    r
                    for r in self._fences_by_key.values()
                    if (not r.get("released"))
                    and r.get("close_ms_confirmed")
                    and (not r.get("association_ambiguous"))
                    and r.get("close_ms") == cms
                ]
                if len(candidates) == 1:
                    target = candidates[0]
                    target["sync_events_count"] = int(target.get("sync_events_count", 0)) + 1
                    if target["sync_events_count"] > 1:
                        target["association_ambiguous"] = True
                    else:
                        target["sync_coherent"] = coherent_bool
                        target["sync_is_incomplete"] = is_incomplete
                        matched_fence_id = target.get("fence_id")
                elif len(candidates) > 1:
                    self._unmatched_sync_checks += 1
                    for cand in candidates:
                        cand["association_ambiguous"] = True
                else:
                    self._unmatched_sync_checks += 1
            else:
                self._unmatched_sync_checks += 1

            self.sync_events.append({
                "close_ms": int(close_ms) if close_ms_valid else None,
                "fence_id": matched_fence_id,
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

    def observe_window_snapshot_complete(
        self,
        *,
        bot: Any,
        close_ms: Optional[int],
        wp_obj: Any = None,
    ) -> None:
        """Telemetria informativa pós-snapshot (não conta como fence nem reprova pós-cutoff)."""
        if self.bot_ref is None and bot is not None:
            self.bot_ref = bot
        if wp_obj is not None:
            self.wp_ref = wp_obj
        tb = getattr(bot, "trades_buffer", None) if bot is not None else None
        if tb is not None and self.tb_ref is None:
            self.tb_ref = tb
        buf_stats = tb.get_stats() if tb is not None and hasattr(tb, "get_stats") else {}
        in_flight = int((buf_stats.get("buffer") or {}).get("in_flight_count", 0))
        q_timeouts = None
        target_wp = self.wp_ref or (getattr(bot, "window_processor", None) if bot is not None else None)
        if target_wp is not None:
            raw_q = getattr(target_wp, "queue_block_timeouts_total", None)
            if _is_strict_int(raw_q):
                q_timeouts = int(raw_q)
        with self.lock:
            self.window_snapshots_observed += 1
            self.in_flight_post_window_snapshot_max = max(
                self.in_flight_post_window_snapshot_max, in_flight
            )
            if q_timeouts is not None:
                self._queue_block_timeouts = q_timeouts

    def build_summary(self) -> Dict[str, Any]:
        with self.lock:
            bot = self.bot_ref
            tb = self.tb_ref or (getattr(bot, "trades_buffer", None) if bot is not None else None)
            target_wp = self.wp_ref or (getattr(bot, "window_processor", None) if bot is not None else None)
            if self._queue_block_timeouts is None and target_wp is not None:
                raw_q = getattr(target_wp, "queue_block_timeouts_total", None)
                if _is_strict_int(raw_q):
                    self._queue_block_timeouts = int(raw_q)

            sync_val: Optional[int] = self._sync_incomplete_count if self._sync_checks > 0 else None
            if self._drain_checks > 0 or self._queue_block_timeouts is not None:
                drain_val: Optional[int] = (
                    (self._buffer_drain_timeout_count if self._drain_checks > 0 else 0)
                    + (self._queue_block_timeouts if self._queue_block_timeouts is not None else 0)
                )
            else:
                drain_val = None

            unreleased_tracked = sum(
                1
                for r in self._fences_by_key.values()
                if (not r.get("released"))
                or (not bool(getattr(r.get("fence_obj"), "released", False)))
            )
            remaining_fences = max(self.fences_opened - self.fences_released, unreleased_tracked)
            fences_without_sync = sum(
                1
                for r in self._fences_by_key.values()
                if r.get("released") and int(r.get("sync_events_count", 0)) != 1
            )

            out: Dict[str, Any] = {
                "hooks_installed": self.hooks_installed,
                "accepted": None,
                "processed": None,
                "duplicates": None,
                "drops": None,
                "processor_errors": None,
                "remaining_buffer_at_end": None,
                "remaining_in_flight_at_end": None,
                "mass_balance_ok": None,
                "fences_opened": self.fences_opened,
                "fences_released": self.fences_released,
                "remaining_fences": remaining_fences,
                "active_fences_at_end": None,
                "unassociated_fences_count": self.unassociated_fences_count,
                "untracked_fence_releases": self.untracked_fence_releases,
                "invalid_seq_inspections": self.invalid_seq_inspections,
                "fences_without_sync_check": fences_without_sync,
                "pre_cutoff_in_flight_max": self.pre_cutoff_in_flight_max,
                "pre_cutoff_queued_max": self.pre_cutoff_queued_max,
                "pre_cutoff_pending_max": self.pre_cutoff_pending_max,
                "pre_cutoff_pending_fences_count": self.pre_cutoff_pending_fences_count,
                "pre_cutoff_shutdown_drops_total": self.pre_cutoff_shutdown_drops_total,
                "post_cutoff_in_flight_max": self.post_cutoff_in_flight_max,
                "post_cutoff_queued_max": self.post_cutoff_queued_max,
                "post_cutoff_pending_max": self.post_cutoff_pending_max,
                "in_flight_total_at_release_max": self.in_flight_total_at_release_max,
                "in_flight_max": self.pre_cutoff_in_flight_max,
                "window_snapshots_observed": self.window_snapshots_observed,
                "in_flight_post_window_snapshot_max": self.in_flight_post_window_snapshot_max,
                "checkpoints_count": len(self.checkpoints),
                "sync_checks_observed": self._sync_checks,
                "sync_incomplete": sync_val,
                "unmatched_sync_checks": self._unmatched_sync_checks,
                "drain_checks_observed": self._drain_checks,
                "queue_block_timeouts_total": self._queue_block_timeouts,
                "drain_timeout": drain_val,
            }

        if tb is not None:
            buf_lock = getattr(tb, "_buffer_lock", None)
            raw_fences = getattr(tb, "_fences", None)
            if buf_lock is not None and raw_fences is not None and hasattr(raw_fences, "__iter__"):
                with buf_lock:
                    out["active_fences_at_end"] = sum(
                        1 for f in raw_fences if not bool(getattr(f, "released", False))
                    )
            if hasattr(tb, "get_stats"):
                st = tb.get_stats()
                buf = st.get("buffer") or {}
                proc_s = st.get("processing") or {}
                req_buf = (
                    "total_accepted_trades",
                    "dropped_trades_count",
                    "processor_error_trades",
                    "current_size",
                    "in_flight_count",
                )
                if all(k in buf for k in req_buf) and "total_trades" in proc_s:
                    out["accepted"] = int(buf["total_accepted_trades"])
                    out["processed"] = int(proc_s["total_trades"])
                    out["drops"] = int(buf["dropped_trades_count"])
                    out["processor_errors"] = int(buf["processor_error_trades"])
                    out["remaining_buffer_at_end"] = int(buf["current_size"])
                    out["remaining_in_flight_at_end"] = int(buf["in_flight_count"])
                    out["mass_balance_ok"] = (
                        out["accepted"] == out["processed"]
                        and out["drops"] == 0
                        and out["processor_errors"] == 0
                        and out["remaining_buffer_at_end"] == 0
                        and out["remaining_in_flight_at_end"] == 0
                    )

        if bot is not None:
            dedup = getattr(bot, "trade_dedup", None)
            if dedup is not None and hasattr(dedup, "get_stats"):
                d_st = dedup.get_stats()
                if "duplicates" in d_st:
                    out["duplicates"] = int(d_st["duplicates"])

        status, reasons = evaluate_same_loop_gate_details(out)
        out["gate_status"] = status
        out["gate_reasons"] = reasons
        return out


def evaluate_same_loop_gate_details(summary: Dict[str, Any]) -> Tuple[str, List[str]]:
    """Avalia o gate same_loop_integrity de forma fail-closed.

    - Reprova (FAIL): pendência pré-cutoff (em voo ou na fila), drops desde abertura
      da fence, fence não liberada, sync_incomplete, drain_timeout ou quebra do
      balanço global no encerramento.
    - Não reprova trades pós-cutoff (seq > cutoff_seq).
    - Qualquer métrica obrigatória ausente, associação incerta de close_ms/fence
      ou inspeção incompleta produz NOT_INSTRUMENTED (nunca PASS).
    """
    if not isinstance(summary, dict):
        return "NOT_INSTRUMENTED", ["invalid_summary_type"]

    fail_reasons: List[str] = []

    pre_if = summary.get("pre_cutoff_in_flight_max")
    pre_q = summary.get("pre_cutoff_queued_max")
    pre_pend = summary.get("pre_cutoff_pending_max")
    pre_fences = summary.get("pre_cutoff_pending_fences_count")
    pre_drops = summary.get("pre_cutoff_shutdown_drops_total")
    if _is_strict_int(pre_if) and pre_if > 0:
        fail_reasons.append("pre_cutoff_in_flight_nonzero")
    if _is_strict_int(pre_q) and pre_q > 0:
        fail_reasons.append("pre_cutoff_queued_nonzero")
    if _is_strict_int(pre_pend) and pre_pend > 0:
        fail_reasons.append("pre_cutoff_pending_nonzero")
    if _is_strict_int(pre_fences) and pre_fences > 0:
        fail_reasons.append("pre_cutoff_pending_fences_nonzero")
    if _is_strict_int(pre_drops) and pre_drops > 0:
        fail_reasons.append("pre_cutoff_shutdown_drops_nonzero")

    rem_fences = summary.get("remaining_fences")
    f_open = summary.get("fences_opened")
    f_rel = summary.get("fences_released")
    act_end = summary.get("active_fences_at_end")
    if _is_strict_int(rem_fences) and rem_fences != 0:
        fail_reasons.append("remaining_fences_nonzero")
    if _is_strict_int(f_open) and _is_strict_int(f_rel) and f_open != f_rel:
        fail_reasons.append("fences_opened_released_mismatch")
    if _is_strict_int(act_end) and act_end != 0:
        fail_reasons.append("active_fences_at_end_nonzero")

    sync_val = summary.get("sync_incomplete")
    drain_val = summary.get("drain_timeout")
    if _is_strict_int(sync_val) and sync_val != 0:
        fail_reasons.append("sync_incomplete_nonzero")
    if _is_strict_int(drain_val) and drain_val != 0:
        fail_reasons.append("drain_timeout_nonzero")

    if summary.get("mass_balance_ok") is False:
        fail_reasons.append("mass_balance_failed")
    acc = summary.get("accepted")
    proc = summary.get("processed")
    drops = summary.get("drops")
    perr = summary.get("processor_errors")
    if _is_strict_int(acc) and _is_strict_int(proc) and acc != proc:
        fail_reasons.append("accepted_processed_mismatch")
    if _is_strict_int(drops) and drops != 0:
        fail_reasons.append("drops_nonzero")
    if _is_strict_int(perr) and perr != 0:
        fail_reasons.append("processor_errors_nonzero")

    if fail_reasons:
        return "FAIL", fail_reasons

    indeterminate_reasons: List[str] = []
    if summary.get("hooks_installed") is not True:
        indeterminate_reasons.append("hooks_not_installed")

    required_int_fields = (
        "accepted",
        "processed",
        "drops",
        "processor_errors",
        "remaining_buffer_at_end",
        "remaining_in_flight_at_end",
        "fences_opened",
        "fences_released",
        "remaining_fences",
        "active_fences_at_end",
        "unassociated_fences_count",
        "untracked_fence_releases",
        "invalid_seq_inspections",
        "fences_without_sync_check",
        "unmatched_sync_checks",
        "pre_cutoff_in_flight_max",
        "pre_cutoff_queued_max",
        "pre_cutoff_pending_max",
        "pre_cutoff_pending_fences_count",
        "pre_cutoff_shutdown_drops_total",
        "post_cutoff_in_flight_max",
        "post_cutoff_queued_max",
        "post_cutoff_pending_max",
        "checkpoints_count",
        "sync_checks_observed",
        "sync_incomplete",
        "drain_checks_observed",
        "drain_timeout",
    )
    for field in required_int_fields:
        if not _is_strict_int(summary.get(field)):
            indeterminate_reasons.append(f"missing_or_invalid:{field}")

    if summary.get("mass_balance_ok") is not True:
        indeterminate_reasons.append("missing_or_invalid:mass_balance_ok")

    if _is_strict_int(f_open) and f_open <= 0:
        indeterminate_reasons.append("no_fences_observed")
    if (
        _is_strict_int(summary.get("checkpoints_count"))
        and _is_strict_int(f_rel)
        and summary["checkpoints_count"] != f_rel
    ):
        indeterminate_reasons.append("checkpoints_count_mismatch")
    if _is_strict_int(summary.get("unassociated_fences_count")) and summary["unassociated_fences_count"] != 0:
        indeterminate_reasons.append("unassociated_or_ambiguous_fence_close_ms")
    if _is_strict_int(summary.get("untracked_fence_releases")) and summary["untracked_fence_releases"] != 0:
        indeterminate_reasons.append("untracked_fence_release")
    if _is_strict_int(summary.get("invalid_seq_inspections")) and summary["invalid_seq_inspections"] != 0:
        indeterminate_reasons.append("invalid_seq_inspection")
    if _is_strict_int(summary.get("fences_without_sync_check")) and summary["fences_without_sync_check"] != 0:
        indeterminate_reasons.append("fence_without_sync_checkpoint")
    if _is_strict_int(summary.get("unmatched_sync_checks")) and summary["unmatched_sync_checks"] != 0:
        indeterminate_reasons.append("unmatched_sync_checkpoint")
    if _is_strict_int(summary.get("sync_checks_observed")) and summary["sync_checks_observed"] <= 0:
        indeterminate_reasons.append("no_sync_checks_observed")
    if (
        _is_strict_int(summary.get("drain_checks_observed"))
        and summary["drain_checks_observed"] <= 0
        and not _is_strict_int(summary.get("queue_block_timeouts_total"))
    ):
        indeterminate_reasons.append("no_drain_or_queue_timeout_observed")
    if _is_strict_int(summary.get("post_cutoff_in_flight_max")) and summary["post_cutoff_in_flight_max"] < 0:
        indeterminate_reasons.append("negative_post_cutoff_in_flight")
    if _is_strict_int(summary.get("post_cutoff_queued_max")) and summary["post_cutoff_queued_max"] < 0:
        indeterminate_reasons.append("negative_post_cutoff_queued")

    if indeterminate_reasons:
        return "NOT_INSTRUMENTED", indeterminate_reasons

    return "PASS", []


def evaluate_same_loop_gate(summary: Dict[str, Any]) -> str:
    """Gate fail-closed: ausência ou incerteza nunca vira PASS."""
    status, _reasons = evaluate_same_loop_gate_details(summary)
    return status


def _compute_expected_window_close_ms(bot: Any) -> Optional[int]:
    """Calcula close_ms da janela prestes a fechar em EnhancedMarketBot._process_window (somente leitura)."""
    window_data = getattr(bot, "window_data", None)
    if not window_data:
        return None
    end_ms = getattr(bot, "window_end_ms", None)
    if _is_strict_int(end_ms) and int(end_ms) > 0:
        return int(end_ms)
    last_ts = max(
        (
            int(t.get("T", 0))
            for t in window_data
            if isinstance(t, dict) and _is_strict_int(t.get("T")) and int(t.get("T", 0)) > 0
        ),
        default=0,
    )
    next_boundary = getattr(bot, "_next_boundary_ms", None)
    if last_ts > 0 and callable(next_boundary):
        computed = next_boundary(last_ts)
        if _is_strict_int(computed) and int(computed) > 0:
            return int(computed)
    return None


def install_hooks(observer: SameLoopObserver):
    """Instala hooks read-only em módulos de produção sem alterar comportamento.

    Retorna função ``uninstall()`` para restauração limpa em testes offline.
    """
    import fetchers.context_collector as cc_mod
    import market_orchestrator.market_orchestrator as mo_mod
    import market_orchestrator.windows.window_processor as wp_mod
    import orderbook_analyzer.core as ob_mod
    import trading.trade_buffer as tb_mod

    orig_fetch_ob = wp_mod.fetch_orderbook_with_retry
    orig_stamp = wp_mod.stamp_orderbook_freshness
    orig_validate_snap = ob_mod.OrderBookAnalyzer._validate_snapshot
    orig_get_ctx = cc_mod.ContextCollector.get_context
    orig_fetch_deriv = cc_mod.ContextCollector._fetch_derivatives_data
    orig_bot_init = mo_mod.EnhancedMarketBot.__init__
    orig_process_window = mo_mod.EnhancedMarketBot._process_window
    orig_capture_cp = mo_mod.EnhancedMarketBot._capture_flow_checkpoint_at_cutoff
    orig_open_fence = tb_mod.AsyncTradeBuffer.open_cutoff_fence
    orig_release_fence = tb_mod.AsyncTradeBuffer.release_cutoff_fence
    orig_stop_and_drain = tb_mod.AsyncTradeBuffer.stop
    orig_process_snap = wp_mod.process_window_snapshot
    orig_wp_start = wp_mod.WindowProcessor.start

    def _traced_fetch_ob(bot, close_ms, *args, **kwargs):
        cms = int(close_ms)
        with observer.lock:
            observer._active_ob_close_ms = cms
        observer.record_trace("fetch_ob_start", cms)
        try:
            res = orig_fetch_ob(bot, close_ms, *args, **kwargs)
        finally:
            with observer.lock:
                observer._active_ob_close_ms = None
        f = (res.get("orderbook_freshness") if isinstance(res, dict) else None) or {}
        observer.record_trace("fetch_ob_end", cms, {
            "source": f.get("source"),
            "fresh_for_decision": f.get("fresh_for_decision"),
            "stale_reason": f.get("stale_reason"),
        })
        return res

    def _traced_validate_snap(self, data, *args, **kwargs):
        res = orig_validate_snap(self, data, *args, **kwargs)
        observer.record_raw_orderbook_snapshot(
            symbol=getattr(self, "symbol", None),
            raw_data=data,
        )
        return res

    def _classify_deriv_url(cc_obj: Any, url: str) -> Optional[str]:
        u = str(url)
        for attr, label in (
            ("funding_api_url", "funding_rate"),
            ("open_interest_api_url", "open_interest"),
            ("long_short_ratio_api_url", "long_short_ratio"),
            ("mark_price_api_url", "mark_price"),
        ):
            base = getattr(cc_obj, attr, None)
            if base and u == str(base):
                return label
        return None

    class _TeeResponseCM:
        def __init__(self, inner_cm: Any, kind: str, symbol: Optional[str], bucket: Dict[str, Any]):
            self._inner_cm = inner_cm
            self._kind = kind
            self._symbol = symbol
            self._bucket = bucket

        async def __aenter__(self):
            resp = await self._inner_cm.__aenter__()
            orig_json = resp.json

            async def _tee_json(*args, **kwargs):
                payload = await orig_json(*args, **kwargs)
                try:
                    sym_key = self._symbol or "unknown"
                    self._bucket.setdefault(sym_key, {})[self._kind] = {
                        "fetched_at_ms": int(time.time() * 1000),
                        "payload": payload,
                    }
                except Exception as exc:
                    observer.record_raw_capture_error(f"deriv_json:{self._kind}", exc)
                return payload

            try:
                resp.json = _tee_json
            except Exception as exc:
                observer.record_raw_capture_error(f"deriv_wrap:{self._kind}", exc)
            return resp

        async def __aexit__(self, exc_type, exc, tb):
            return await self._inner_cm.__aexit__(exc_type, exc, tb)

    class _TeeSession:
        def __init__(self, inner_session: Any, cc_obj: Any, bucket: Dict[str, Any]):
            self._inner_session = inner_session
            self._cc_obj = cc_obj
            self._bucket = bucket

        def get(self, url, *args, **kwargs):
            cm = self._inner_session.get(url, *args, **kwargs)
            try:
                kind = _classify_deriv_url(self._cc_obj, url)
                if kind is not None:
                    params = kwargs.get("params") if isinstance(kwargs.get("params"), dict) else {}
                    sym = params.get("symbol")
                    return _TeeResponseCM(cm, kind, str(sym) if sym is not None else None, self._bucket)
            except Exception as exc:
                observer.record_raw_capture_error("deriv_session_get", exc)
            return cm

        def __getattr__(self, name: str):
            return getattr(self._inner_session, name)

    async def _traced_fetch_deriv(self, session, *args, **kwargs):
        bucket: Dict[str, Any] = {}
        tee_session = _TeeSession(session, self, bucket)
        result = await orig_fetch_deriv(self, tee_session, *args, **kwargs)
        observer.record_raw_derivatives_fetch(
            raw_responses=bucket,
            derived=result,
        )
        return result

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

    def _traced_get_ctx(self, *args, **kwargs):
        observer.record_trace("get_context_start", None)
        try:
            return orig_get_ctx(self, *args, **kwargs)
        finally:
            observer.record_trace("get_context_end", None)

    def _traced_bot_init(self, *args, **kwargs):
        orig_bot_init(self, *args, **kwargs)
        with observer.lock:
            observer.bot_ref = self
            tb = getattr(self, "trades_buffer", None)
            if tb is not None:
                observer.tb_ref = tb

    def _traced_open_fence(self, *args, **kwargs):
        fence = orig_open_fence(self, *args, **kwargs)
        active_pw_close_ms = getattr(observer._tls, "active_process_window_close_ms", None)
        bot = observer.bot_ref
        tentative_cms: Optional[int] = None
        if active_pw_close_ms is None and bot is not None and getattr(bot, "trades_buffer", None) is self:
            raw_end = getattr(bot, "window_end_ms", None)
            if _is_strict_int(raw_end) and int(raw_end) > 0 and bool(getattr(bot, "window_data", None)):
                tentative_cms = int(raw_end)
        observer.observe_fence_open(
            tb=self,
            fence=fence,
            bot=bot,
            explicit_close_ms=active_pw_close_ms,
            tentative_close_ms=tentative_cms,
        )
        return fence

    def _traced_release_fence(self, fence, *args, **kwargs):
        if fence is None:
            return orig_release_fence(self, fence, *args, **kwargs)
        pre_snap = _snapshot_buffer_for_fence(
            self, fence, check_already_released=True
        )
        res = orig_release_fence(self, fence, *args, **kwargs)
        if pre_snap.get("already_released") is True:
            return res
        released_ok = bool(getattr(fence, "released", False))
        buf_stats = self.get_stats() if hasattr(self, "get_stats") else {}
        observer.record_fence_release(
            tb=self,
            fence=fence,
            pre_release_snap=pre_snap,
            released_confirmed=released_ok,
            buf_stats=buf_stats,
        )
        return res

    def _traced_process_window(self, *args, **kwargs):
        with observer.lock:
            observer.bot_ref = self
            tb = getattr(self, "trades_buffer", None)
            if tb is not None:
                observer.tb_ref = tb
        expected_close_ms = _compute_expected_window_close_ms(self)
        pending_fence = getattr(self, "_pending_boundary_fence", None)
        tb_obj = getattr(self, "trades_buffer", None)
        if pending_fence is not None and expected_close_ms is not None:
            observer.associate_fence_close_ms(
                pending_fence,
                expected_close_ms,
                buffer=tb_obj,
                tentative=False,
            )
        prev_cms = getattr(observer._tls, "active_process_window_close_ms", None)
        observer._tls.active_process_window_close_ms = expected_close_ms
        try:
            res = orig_process_window(self, *args, **kwargs)
        finally:
            observer._tls.active_process_window_close_ms = prev_cms

        async_q = getattr(self, "_async_close_queue", None)
        if async_q is not None and hasattr(async_q, "__iter__"):
            for entry in list(async_q):
                if (
                    isinstance(entry, tuple)
                    and len(entry) == 2
                    and entry[0] == "WINDOW_CLOSE"
                    and isinstance(entry[1], dict)
                ):
                    job = entry[1]
                    if job.get("fence") is not None:
                        observer.associate_fence_close_ms(
                            job.get("fence"),
                            job.get("close_ms"),
                            buffer=tb_obj,
                            tentative=False,
                        )
        return res

    def _traced_capture_cp(self, *args, **kwargs):
        with observer.lock:
            if observer.bot_ref is None:
                observer.bot_ref = self
        cp = orig_capture_cp(self, *args, **kwargs)
        raw_close_ms = kwargs.get("close_ms", args[0] if args else None)
        observer.observe_flow_checkpoint(
            close_ms=raw_close_ms,
            coherent=kwargs.get("coherent"),
            checkpoint=cp,
        )
        return cp

    async def _traced_stop_and_drain(self, *args, **kwargs):
        with observer.lock:
            observer.tb_ref = self
        before = self.get_stats() if hasattr(self, "get_stats") else {}
        try:
            return await orig_stop_and_drain(self, *args, **kwargs)
        finally:
            after = self.get_stats() if hasattr(self, "get_stats") else {}
            observer.observe_buffer_drain(before_stats=before, after_stats=after)

    def _traced_process_snap(bot, window_data, close_ms=None, cancel_event=None):
        try:
            return orig_process_snap(bot, window_data, close_ms=close_ms, cancel_event=cancel_event)
        finally:
            observer.observe_window_snapshot_complete(bot=bot, close_ms=close_ms)

    def _traced_wp_start(self, *args, **kwargs):
        observer.wp_ref = self
        return orig_wp_start(self, *args, **kwargs)

    wp_mod.fetch_orderbook_with_retry = _traced_fetch_ob  # type: ignore[assignment]
    wp_mod.stamp_orderbook_freshness = _traced_stamp  # type: ignore[assignment]
    ob_mod.OrderBookAnalyzer._validate_snapshot = _traced_validate_snap  # type: ignore[method-assign]
    cc_mod.ContextCollector.get_context = _traced_get_ctx  # type: ignore[method-assign]
    cc_mod.ContextCollector._fetch_derivatives_data = _traced_fetch_deriv  # type: ignore[method-assign]
    mo_mod.EnhancedMarketBot.__init__ = _traced_bot_init  # type: ignore[method-assign]
    mo_mod.EnhancedMarketBot._process_window = _traced_process_window  # type: ignore[method-assign]
    mo_mod.EnhancedMarketBot._capture_flow_checkpoint_at_cutoff = _traced_capture_cp  # type: ignore[method-assign]
    tb_mod.AsyncTradeBuffer.open_cutoff_fence = _traced_open_fence  # type: ignore[method-assign]
    tb_mod.AsyncTradeBuffer.release_cutoff_fence = _traced_release_fence  # type: ignore[method-assign]
    tb_mod.AsyncTradeBuffer.stop = _traced_stop_and_drain  # type: ignore[method-assign]
    wp_mod.process_window_snapshot = _traced_process_snap  # type: ignore[assignment]
    wp_mod.WindowProcessor.start = _traced_wp_start  # type: ignore[method-assign]
    with observer.lock:
        observer.hooks_installed = True

    def _uninstall() -> None:
        wp_mod.fetch_orderbook_with_retry = orig_fetch_ob  # type: ignore[assignment]
        wp_mod.stamp_orderbook_freshness = orig_stamp  # type: ignore[assignment]
        ob_mod.OrderBookAnalyzer._validate_snapshot = orig_validate_snap  # type: ignore[method-assign]
        cc_mod.ContextCollector.get_context = orig_get_ctx  # type: ignore[method-assign]
        cc_mod.ContextCollector._fetch_derivatives_data = orig_fetch_deriv  # type: ignore[method-assign]
        mo_mod.EnhancedMarketBot.__init__ = orig_bot_init  # type: ignore[method-assign]
        mo_mod.EnhancedMarketBot._process_window = orig_process_window  # type: ignore[method-assign]
        mo_mod.EnhancedMarketBot._capture_flow_checkpoint_at_cutoff = orig_capture_cp  # type: ignore[method-assign]
        tb_mod.AsyncTradeBuffer.open_cutoff_fence = orig_open_fence  # type: ignore[method-assign]
        tb_mod.AsyncTradeBuffer.release_cutoff_fence = orig_release_fence  # type: ignore[method-assign]
        tb_mod.AsyncTradeBuffer.stop = orig_stop_and_drain  # type: ignore[method-assign]
        wp_mod.process_window_snapshot = orig_process_snap  # type: ignore[assignment]
        wp_mod.WindowProcessor.start = orig_wp_start  # type: ignore[method-assign]

    return _uninstall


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

    raw_capture_summary: Optional[Dict[str, Any]] = None
    if observer is not None:
        for name, rows in (
            ("orderbook_schedule_trace.jsonl", observer.schedule_trace),
            ("same_loop_checkpoints.jsonl", observer.checkpoints),
            ("sync_checkpoint_events.jsonl", observer.sync_events),
            ("drain_events.jsonl", observer.drain_events),
            ("raw_orderbook_snapshots.jsonl", observer.raw_orderbook_snapshots),
            ("raw_derivatives_fetches.jsonl", observer.raw_derivatives_fetches),
        ):
            (out_dir / name).write_text(
                "\n".join(json.dumps(r) for r in rows) + ("\n" if rows else ""),
                encoding="utf-8",
            )
        same_loop_summary: Dict[str, Any] = observer.build_summary()
        raw_capture_summary = observer.build_raw_capture_summary()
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
        "raw_capture_summary": raw_capture_summary,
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
