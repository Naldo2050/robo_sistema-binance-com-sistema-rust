import json
import time
import logging
import datetime
from typing import Any, Dict, List, Optional, Set, Tuple
from pathlib import Path

import pandas as pd

from common.continuity_quality import (
    COHORT_CLEAN,
    COHORT_CONTAMINATED,
    CONTAMINATION_CLASSES,
    REASON_QUALITY_UNKNOWN,
    STATUS_FULL,
    STATUS_UNKNOWN,
    VALID_STATUSES,
    ContinuityQuality,
)


# DT-02/H1: flag observacional de flush em andamento (lida pelo log de
# LATÊNCIA CRÍTICA em flow_analyzer/core.py para correlação H2).
# Booleano simples é suficiente (leituras/escritas atômicas sob GIL).
FLUSH_IN_PROGRESS = False

_STRING_META_COLS = frozenset(
    {
        "window_id",
        "window_uid",
        "segment_id",
        "quality_status",
        "quality_reasons",
        "quality_cohort",
        "contamination_class",
    }
)


def _parse_str_list(raw: Any) -> List[str]:
    if raw is None:
        return []
    if isinstance(raw, (list, tuple, set)):
        return [str(x).strip() for x in raw if str(x).strip()]
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return []
        if text.startswith("["):
            try:
                parsed = json.loads(text)
                if isinstance(parsed, list):
                    return [str(x).strip() for x in parsed if str(x).strip()]
            except Exception:
                pass
        return [part.strip() for part in text.split(",") if part.strip()]
    return [str(raw).strip()] if str(raw).strip() else []


class FeatureStore:
    """
    Armazena features por janela em Parquet particionado por dia.
    - Faz flatten/serialização segura para campos aninhados (dict/list).
    - Usa buffer in-memory com flush para Parquet.
    - Particionamento por data (date=YYYY-MM-DD).
    """

    def __init__(
        self,
        base_dir: str = "features",
        filename: str = "features.csv",
        rotate_max_bytes: Optional[int] = 20_000_000,
        rotate_max_rows: Optional[int] = 200_000,
        lock_filename: str = ".features.lock",
        backup_suffix: str = ".bak",
        engine: str = "pyarrow",
    ):
        self.base_dir = Path(base_dir)
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.buffer: list = []
        self.buffer_size_limit = 100
        self.engine = engine
        self._seen_window_uids: Set[str] = set()
        self._flush_seq: int = 0
        logging.info(f"FeatureStore Parquet inicializado em {self.base_dir}")

    @staticmethod
    def _flatten(d: Dict[str, Any], parent: str = "", sep: str = ".") -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        for k, v in (d or {}).items():
            key = f"{parent}{sep}{k}" if parent else k
            if isinstance(v, dict):
                out.update(FeatureStore._flatten(v, key, sep))
            else:
                out[key] = v
        return out

    @staticmethod
    def _to_serializable(v: Any) -> Any:
        # Serializa estruturas complexas; normaliza NaN/Inf
        try:
            if isinstance(v, (dict, list, tuple)):
                return json.dumps(v, ensure_ascii=False)
            if isinstance(v, float):
                if v != v or v in (float("inf"), float("-inf")):
                    return None
            return v
        except Exception:
            return str(v)

    @staticmethod
    def safe_to_numeric(series):
        """Converte série para numérico de forma segura"""
        try:
            # Primeiro tenta converter diretamente
            return pd.to_numeric(series)
        except (ValueError, TypeError):
            # Se falhar, tenta converter strings
            try:
                return pd.to_numeric(series.astype(str).str.replace(',', '.'))
            except:
                # Se ainda falhar, mantém como está
                return series


    @staticmethod
    def _extract_quality_fields(
        window_id: str,
        metadata: Optional[Dict[str, Any]],
        continuity: Optional[Any],
    ) -> Tuple[str, Dict[str, Any]]:
        """Normaliza metadados de continuidade em modo fail-closed."""
        cq: Optional[ContinuityQuality] = None
        if isinstance(continuity, ContinuityQuality):
            cq = continuity
        elif isinstance(continuity, dict):
            cq = ContinuityQuality.from_dict(continuity)

        if cq is not None:
            uid = str(cq.window_uid or window_id or "").strip()
            return uid, {
                "window_uid": uid or None,
                "connection_epoch": cq.connection_epoch,
                "segment_id": cq.segment_id,
                "quality_status": cq.status,
                "quality_reasons": json.dumps(list(cq.quality_reasons), ensure_ascii=False),
                "decision_eligible": bool(cq.decision_eligible),
                "quality_cohort": cq.quality_cohort,
                "contamination_class": json.dumps(
                    list(cq.contamination_class), ensure_ascii=False
                ),
            }

        meta = metadata if isinstance(metadata, dict) else {}
        has_meta_quality = any(
            k in meta
            for k in ("quality_status", "status", "decision_eligible", "quality_cohort")
        )
        if has_meta_quality:
            uid = str(meta.get("window_uid") or window_id or "").strip()
            raw_status = str(meta.get("quality_status") or meta.get("status") or STATUS_UNKNOWN)
            status = raw_status if raw_status in VALID_STATUSES else STATUS_UNKNOWN
            reasons = _parse_str_list(meta.get("quality_reasons"))
            raw_eligible = meta.get("decision_eligible")
            raw_cohort = str(meta.get("quality_cohort") or "")
            raw_epoch = meta.get("connection_epoch")
            try:
                epoch: Optional[int] = int(raw_epoch) if raw_epoch is not None else None
            except (TypeError, ValueError):
                epoch = None
            segment_id = meta.get("segment_id")
            seg_str = str(segment_id) if segment_id not in (None, "") else None
            eligible = (
                isinstance(raw_eligible, bool)
                and raw_eligible is True
                and status == STATUS_FULL
                and raw_cohort == COHORT_CLEAN
                and bool(uid)
                and epoch is not None
                and seg_str is not None
            )
            if status == STATUS_UNKNOWN and REASON_QUALITY_UNKNOWN not in reasons:
                reasons = [REASON_QUALITY_UNKNOWN, *reasons]
            cohort = COHORT_CLEAN if eligible else COHORT_CONTAMINATED
            contam = [
                c
                for c in _parse_str_list(meta.get("contamination_class"))
                if c in CONTAMINATION_CLASSES
            ]
            if not eligible and not contam:
                contam = [STATUS_UNKNOWN if status == STATUS_UNKNOWN else "QUALITY_UNKNOWN"]
            if eligible:
                contam = []
            return uid, {
                "window_uid": uid or None,
                "connection_epoch": epoch,
                "segment_id": seg_str,
                "quality_status": status,
                "quality_reasons": json.dumps(reasons, ensure_ascii=False),
                "decision_eligible": bool(eligible),
                "quality_cohort": cohort,
                "contamination_class": json.dumps(contam, ensure_ascii=False),
            }

        # Fail-closed para chamadas legadas/sem continuidade
        uid = str(meta.get("window_uid") or window_id or "").strip()
        return uid, {
            "window_uid": uid or None,
            "connection_epoch": None,
            "segment_id": None,
            "quality_status": STATUS_UNKNOWN,
            "quality_reasons": json.dumps([REASON_QUALITY_UNKNOWN], ensure_ascii=False),
            "decision_eligible": False,
            "quality_cohort": COHORT_CONTAMINATED,
            "contamination_class": json.dumps(["QUALITY_UNKNOWN"], ensure_ascii=False),
        }

    def save_features(
        self,
        window_id: str,
        features: Dict[str, Any],
        metadata: Optional[Dict[str, Any]] = None,
        continuity: Optional[Any] = None,
    ) -> None:
        """
        Salva uma linha de features referente à window_id/window_uid.
        - Faz flatten e serialização.
        - Adiciona window_id, metadados de continuidade/qualidade e saved_at.
        - Garante idempotência por window_uid (evita gravação duplicada por janela).
        - Acrescenta ao buffer; flush se limite atingido.
        """
        if not isinstance(features, dict):
            logging.warning("FeatureStore: features não é dict; ignorado.")
            return

        uid, qfields = self._extract_quality_fields(window_id, metadata, continuity)
        if uid and uid in self._seen_window_uids:
            logging.debug(f"FeatureStore: window_uid duplicado ignorado ({uid}).")
            return

        flat = self._flatten(features)
        flat = {k: self._to_serializable(v) for k, v in flat.items()}
        flat["window_id"] = str(window_id)
        if isinstance(metadata, dict):
            for key, value in metadata.items():
                if key in ("window_id", *qfields.keys()):
                    continue
                flat[key] = self._to_serializable(value)
        flat.update(qfields)
        flat["saved_at"] = datetime.datetime.utcnow()

        if uid:
            self._seen_window_uids.add(uid)
        self.buffer.append(flat)
        if len(self.buffer) >= self.buffer_size_limit:
            self._flush()

    def _flush(self) -> None:
        global FLUSH_IN_PROGRESS
        if not self.buffer:
            return

        FLUSH_IN_PROGRESS = True
        try:
            df = pd.DataFrame(self.buffer)

            # Converte para numérico onde possível, preservando colunas de qualidade/identidade
            for col in df.columns:
                if col in _STRING_META_COLS:
                    continue
                if col == "decision_eligible":
                    df[col] = df[col].fillna(False).astype(bool)
                    continue
                if df[col].dtype == "object":
                    df[col] = self.safe_to_numeric(df[col])

            df["saved_at"] = pd.to_datetime(df["saved_at"])
            df["date"] = df["saved_at"].dt.strftime("%Y-%m-%d")

            # Desfragmenta o frame após as inserções/modificações
            df = df.copy()

            grouped = df.groupby("date")
            all_ok = True
            for date_str, group in grouped:
                partition_dir = self.base_dir / f"date={date_str}"
                partition_dir.mkdir(exist_ok=True)
                self._flush_seq += 1
                timestamp_ms = int(time.time() * 1000)
                filepath = partition_dir / f"part_{timestamp_ms}_{self._flush_seq:04d}.parquet"
                while filepath.exists():
                    self._flush_seq += 1
                    filepath = partition_dir / f"part_{timestamp_ms}_{self._flush_seq:04d}.parquet"
                try:
                    group.drop(columns=["date"]).to_parquet(
                        filepath, index=False, compression="snappy", engine=self.engine
                    )
                    logging.info(f"{len(group)} linhas gravadas em {filepath}")
                except Exception as e:
                    all_ok = False
                    logging.error(f"Erro ao gravar Parquet para {date_str}: {e}")

            if all_ok:
                self.buffer.clear()
        finally:
            FLUSH_IN_PROGRESS = False

    def close(self) -> None:
        self._flush()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
