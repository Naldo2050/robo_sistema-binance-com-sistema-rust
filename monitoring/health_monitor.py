# health_monitor.py
import time
import threading
import logging
from typing import Any, Optional, Dict

from config import HEALTH_CHECK_TIMEOUT, HEALTH_CHECK_CRITICAL, HEALTH_CHECK_INTERVAL
from orderbook_core.structured_logging import StructuredLogger

# Tenta importar monitor OCI, falha graciosamente se não existir
try:
    from infrastructure.oci.monitoring import OCIMonitor
except ImportError:
    OCIMonitor = None

NON_STAGE_CHANNELS = frozenset({"ws_error", "buffer_critical", "buffer_overflow", "main", "liquidation_stream_status", "shadow_collector"})
# Componentes estritamente downstream do feed de trades/orderbook do WebSocket
DOWNSTREAM_COMPONENTS = frozenset({"orderbook", "trade_ingestion", "window_processor", "trade_buffer"})

class HealthMonitor:
    def __init__(
        self,
        max_silence_seconds: int = HEALTH_CHECK_TIMEOUT,
        check_interval_seconds: int = HEALTH_CHECK_INTERVAL,
        critical_silence_seconds: int = HEALTH_CHECK_CRITICAL,
    ):
        """
        Monitora a saúde dos módulos principais do sistema.

        - max_silence_seconds: tempo sem heartbeat para logar WARNING
        - critical_silence_seconds: tempo sem heartbeat para logar CRITICAL
        - check_interval_seconds: intervalo de verificação do monitor
        """
        self.warn_silence = max_silence_seconds
        self.critical_silence = max(critical_silence_seconds, self.warn_silence)
        self.check_interval = max(1, check_interval_seconds)

        self.last_heartbeat: dict[str, float] = {}
        # Canais passivos / contadores de eventos (não sujeitos a timeout de silêncio)
        self.last_events: dict[str, float] = {}
        self.event_counts: dict[str, int] = {}

        # Estado de recuperação (reconnecting / warming up)
        self._is_recovering: bool = False
        self._recovery_start_time: float | None = None
        self._first_recovery_start_time: float | None = None
        self._max_recovery_seconds: float = 300.0
        self._max_total_recovery_seconds: float = 600.0
        self._recovery_reason: str = ""

        # guarda nível já alertado: "warning" ou "critical"
        self.alerted_level: dict[str, str] = {}
        self._lock = threading.Lock()
        
        # Logger estruturado
        self.slog = StructuredLogger("health_monitor", "SYSTEM")
        
        # OCI Monitoring — só instanciar se compartment_id configurado
        # (evita 5s timeout em ambientes sem Instance Principal)
        self.oci_monitor = None
        _oci_compartment = getattr(config, "OCI_COMPARTMENT_ID", None) if "config" in dir() else None
        try:
            from config import settings as _cfg
            _oci_compartment = getattr(_cfg, "OCI_COMPARTMENT_ID", None)
        except Exception:
            pass
        if OCIMonitor and _oci_compartment:
            try:
                self.oci_monitor = OCIMonitor(compartment_id=_oci_compartment)
                logging.info(f"OCI Monitoring habilitado: {self.oci_monitor.enabled}")
            except Exception as e:
                logging.warning(f"Falha ao iniciar OCI Monitor: {e}")
        elif OCIMonitor:
            logging.debug("OCI Monitor: pulado (OCI_COMPARTMENT_ID=None)")

        # Inicia thread de verificação
        self._stop_event = threading.Event()
        self._stopped = False
        self._monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self._monitor_thread.start()

        logging.info(
            "✅ HealthMonitor iniciado. Warning após %ss, Critical após %ss de silêncio.",
            self.warn_silence,
            self.critical_silence,
        )

        try:
            self.slog.info(
                "health_monitor_started",
                warn_silence=self.warn_silence,
                critical_silence=self.critical_silence,
                check_interval=self.check_interval,
                oci_enabled=bool(self.oci_monitor and getattr(self.oci_monitor, "enabled", False)),
            )
        except Exception:
            pass

    def record_event(self, event_name: str, data: Any = None):
        """Registra a ocorrência de um evento passivo sem criar expectativa de heartbeat periódico."""
        now = time.time()
        with self._lock:
            self.last_events[event_name] = now
            self.event_counts[event_name] = self.event_counts.get(event_name, 0) + 1

    def set_recovering(self, recovering: bool, reason: str = "", max_recovery_seconds: float = 300.0):
        """
        Define se o sistema está em processo de recuperação/aquecimento pós-reconexão.
        Durante a recuperação válida, componentes downstream não sofrem alarme falso de silêncio.
        """
        with self._lock:
            now = time.time()
            if recovering:
                self._is_recovering = True
                self._recovery_reason = reason or "reconnect"
                self._recovery_start_time = now
                self._max_recovery_seconds = max_recovery_seconds
                if self._first_recovery_start_time is None:
                    self._first_recovery_start_time = now
                self._max_total_recovery_seconds = max(max_recovery_seconds * 2, 600.0)
                logging.info(
                    "🔄 HealthMonitor: Modo RECOVERING ativado (motivo: %s, max_janela: %.0fs, teto_total: %.0fs).",
                    self._recovery_reason,
                    max_recovery_seconds,
                    self._max_total_recovery_seconds,
                )
            else:
                self._is_recovering = False
                self._recovery_reason = ""
                self._recovery_start_time = None
                self._first_recovery_start_time = None
                logging.info("✅ HealthMonitor: Modo RECOVERING desativado. Monitoramento normal restabelecido.")

    def is_recovering(self) -> bool:
        """Verifica se o sistema está em período de recuperação válido."""
        with self._lock:
            if self._is_recovering:
                now = time.time()
                elapsed_attempt = now - (self._recovery_start_time or now)
                elapsed_total = now - (self._first_recovery_start_time or self._recovery_start_time or now)
                if elapsed_attempt > self._max_recovery_seconds or elapsed_total > self._max_total_recovery_seconds:
                    logging.critical(
                        "💀 HealthMonitor: Tempo máximo de recuperação excedido (tentativa: %.1fs > %.0fs, total: %.1fs > %.0fs) sem restabelecimento! Transicionando para UNHEALTHY.",
                        elapsed_attempt,
                        self._max_recovery_seconds,
                        elapsed_total,
                        self._max_total_recovery_seconds,
                    )
                    self._is_recovering = False
                    return False
                return True
            return False

    def heartbeat(self, module_name: str):
        """Registra que um módulo está vivo."""
        now = time.time()
        with self._lock:
            # Canais passivos não participam do timeout de silêncio
            if module_name in NON_STAGE_CHANNELS:
                self.last_events[module_name] = now
                self.event_counts[module_name] = self.event_counts.get(module_name, 0) + 1
                return

            self.last_heartbeat[module_name] = now

            # Se já tinha sido alertado, limpa o estado e loga recovery
            if module_name in self.alerted_level:
                logging.info("💚 Módulo %s voltou ao normal.", module_name)
                try:
                    self.slog.info(
                        "module_recovered",
                        module=module_name,
                    )
                except Exception:
                    pass
                self.alerted_level.pop(module_name, None)

    def _monitor_loop(self):
        """Verifica periodicamente se algum módulo está travado e envia métricas."""
        last_metric_push = 0
        metric_push_interval = 60  # Enviar métricas a cada 60s

        while not self._stop_event.is_set():
            if self._stop_event.wait(self.check_interval):
                break
            now = time.time()
            recovering = self.is_recovering()
            
            # 1. Verificação de Liveness (Logs locais)
            with self._lock:
                for module, last_beat in list(self.last_heartbeat.items()):
                    silence = now - last_beat
                    level = self.alerted_level.get(module)

                    # Se estiver em RECOVERING legítimo, componentes downstream não disparam falha isolada
                    if recovering and module in DOWNSTREAM_COMPONENTS:
                        continue

                    # Primeiro WARNING, depois CRITICAL
                    if silence >= self.critical_silence and level != "critical":
                        logging.critical(
                            "💀 Módulo '%s' sem heartbeat há %.0fs!",
                            module,
                            silence,
                        )
                        self.alerted_level[module] = "critical"
                        try:
                            self.slog.error(
                                "module_silence_critical",
                                module=module,
                                silence_seconds=float(silence),
                            )
                        except Exception:
                            pass

                    elif silence >= self.warn_silence and level is None:
                        logging.warning(
                            "⚠️ Módulo '%s' sem heartbeat há %.0fs!",
                            module,
                            silence,
                        )
                        self.alerted_level[module] = "warning"
                        try:
                            self.slog.warning(
                                "module_silence_warning",
                                module=module,
                                silence_seconds=float(silence),
                            )
                        except Exception:
                            pass

            # 2. Envio de Métricas OCI (se habilitado)
            if self.oci_monitor and self.oci_monitor.enabled:
                if now - last_metric_push >= metric_push_interval:
                    try:
                        self._push_oci_metrics(now)
                        last_metric_push = now
                    except Exception as e:
                        logging.error(f"❌ Erro no envio de métricas OCI: {e}")

    def _push_oci_metrics(self, now):
        """Coleta e envia métricas customizadas para OCI."""
        # Métricas de Sistema
        metrics = self.oci_monitor.collect_system_metrics()
        
        # Status Geral (1 = OK, 0 = Algum Erro Crítico)
        status_val = 1
        critical_count = 0
        warning_count = 0
        
        with self._lock:
            for lvl in self.alerted_level.values():
                if lvl == "critical":
                    status_val = 0
                    critical_count += 1
                elif lvl == "warning":
                    warning_count += 1
                    
            # Lag dos módulos (latência de heartbeat)
            for module, last_beat in self.last_heartbeat.items():
                lag = now - last_beat
                metrics[f"{module}_Lag"] = lag
        
        metrics["BotHealthStatus"] = status_val
        metrics["ActiveCriticalAlerts"] = critical_count
        metrics["ActiveWarningAlerts"] = warning_count
        
        self.oci_monitor.post_metrics(metrics)

    def stop(self):
        """Para o monitor de saúde."""
        if self._stopped:
            return
        self._stopped = True
        self._stop_event.set()
        with self._lock:
            self._is_recovering = False
            self._recovery_start_time = None
            self._first_recovery_start_time = None
        if self._monitor_thread.is_alive():
            self._monitor_thread.join(timeout=5)
        logging.info("🛑 HealthMonitor parado.")
        try:
            self.slog.info("health_monitor_stopped")
        except Exception:
            pass

    def get_stats(self) -> dict:
        """
        Retorna um snapshot do estado atual de saúde dos módulos monitorados.
        Útil para debug e exposição em health endpoints.
        """
        now = time.time()
        with self._lock:
            heartbeats = {
                module: {
                    "last_beat_ts": last,
                    "silence_seconds": now - last,
                    "alert_level": self.alerted_level.get(module),
                }
                for module, last in self.last_heartbeat.items()
            }

            critical_count = sum(
                1 for lvl in self.alerted_level.values() if lvl == "critical"
            )
            warning_count = sum(
                1 for lvl in self.alerted_level.values() if lvl == "warning"
            )

            is_rec = bool(self._is_recovering)

        return {
            "warn_silence": self.warn_silence,
            "critical_silence": self.critical_silence,
            "check_interval": self.check_interval,
            "monitored_modules": list(self.last_heartbeat.keys()),
            "heartbeats": heartbeats,
            "last_events": dict(self.last_events),
            "event_counts": dict(self.event_counts),
            "is_recovering": is_rec,
            "active_critical_alerts": critical_count,
            "active_warning_alerts": warning_count,
            "oci_enabled": bool(self.oci_monitor),
        }
