# ml/generate_dataset.py
# -*- coding: utf-8 -*-

"""
Gerador de Dataset para Treinamento de Modelos Quantitativos.

Combina:
- Features históricas do FeatureStore (Parquet)
- Decisões da IA (do banco SQLite)
- Labels futuros (direção do preço)

Como usar:
    python ml/generate_dataset.py [--horizon 15] [--threshold-up 0.002] [--threshold-down 0.002]

Saída:
    ml/datasets/training_dataset.parquet
"""

import argparse
import logging
import sqlite3
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional, Tuple, List, Dict, Any

import numpy as np
import pandas as pd
import requests

# Adiciona diretório raiz ao path
sys.path.insert(0, str(Path(__file__).parent.parent))

from common.continuity_quality import (
    COHORT_CLEAN,
    COHORT_CONTAMINATED,
    CONTAMINATION_CLASSES,
    REASON_QUALITY_UNKNOWN,
    STATUS_FULL,
    STATUS_UNKNOWN,
    VALID_STATUSES,
)

# Configuração de Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("DatasetGenerator")


# =============================================================================
# CONFIGURAÇÕES (ajuste aqui os parâmetros de label)
# =============================================================================

class DatasetConfig:
    """Configurações centralizadas para geração de dataset."""
    
    # Horizonte de previsão (em minutos)
    HORIZON_MINUTES = 15
    
    # Thresholds para label (em fração, ex: 0.002 = 0.2%)
    THRESHOLD_UP = 0.002      # +0.2% para label +1
    THRESHOLD_DOWN = 0.002    # -0.2% para label -1
    
    # Diretórios
    FEATURES_DIR = Path("features")
    DB_PATH = Path("dados/trading_bot.db")
    OUTPUT_DIR = Path("ml/datasets")
    OUTPUT_FILE = "training_dataset.parquet"
    CONTAMINATED_FILE = "dataset_contaminated.parquet"

    QUALITY_PRESERVE_COLUMNS = (
        "window_uid",
        "connection_epoch",
        "segment_id",
        "quality_status",
        "quality_reasons",
        "decision_eligible",
        "quality_cohort",
        "contamination_class",
    )

    # Colunas para remover do dataset final
    DROP_COLUMNS = [
        "window_id", "saved_at", "date", "symbol", "ativo",
        "timestamp_utc", "epoch_ms", "future_price", "future_return"
    ]
    
    # API Binance para preços (fallback)
    BINANCE_KLINES_URL = "https://fapi.binance.com/fapi/v1/klines"


# =============================================================================
# FUNÇÕES DE LABEL
# =============================================================================

def compute_label_direction(
    current_price: float,
    future_price: float,
    threshold_up: float = DatasetConfig.THRESHOLD_UP,
    threshold_down: float = DatasetConfig.THRESHOLD_DOWN
) -> int:
    """
    Calcula label de direção baseado no retorno futuro.
    
    Args:
        current_price: Preço atual
        future_price: Preço no horizonte futuro
        threshold_up: Threshold para label +1 (ex: 0.002 = 0.2%)
        threshold_down: Threshold para label -1 (ex: 0.002 = 0.2%)
        
    Returns:
        +1: Se subir mais que threshold_up
        -1: Se cair mais que threshold_down
         0: Se ficar no meio (ruído)
    """
    if current_price <= 0 or future_price <= 0:
        return 0
    
    ret = (future_price - current_price) / current_price
    
    if ret > threshold_up:
        return 1
    elif ret < -threshold_down:
        return -1
    else:
        return 0


def compute_label_binary(
    current_price: float,
    future_price: float,
    threshold: float = DatasetConfig.THRESHOLD_UP
) -> int:
    """
    Calcula label binário (compatível com train_model.py existente).
    
    Returns:
        1: Se subir mais que threshold
        0: Caso contrário
    """
    if current_price <= 0 or future_price <= 0:
        return 0
    
    ret = (future_price - current_price) / current_price
    return 1 if ret > threshold else 0


# =============================================================================
# CARREGADORES DE DADOS
# =============================================================================

def _parse_reason_list(raw: Any) -> List[str]:
    if raw is None or (isinstance(raw, float) and np.isnan(raw)):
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


def _strict_bool_true(value: Any) -> bool:
    return isinstance(value, (bool, np.bool_)) and bool(value) is True


class DatasetGenerator:
    """Classe principal para geração de dataset."""

    def __init__(
        self,
        horizon_minutes: int = DatasetConfig.HORIZON_MINUTES,
        threshold_up: float = DatasetConfig.THRESHOLD_UP,
        threshold_down: float = DatasetConfig.THRESHOLD_DOWN,
        output_dir: Path = DatasetConfig.OUTPUT_DIR,
        features_dir: Optional[Path] = None,
        db_path: Optional[Path] = None,
        ledger_db_path: Optional[Path] = None,
        strict_quality_join: bool = False,
        max_missing_join_ratio: Optional[float] = None,
    ):
        self.horizon_minutes = horizon_minutes
        self.threshold_up = threshold_up
        self.threshold_down = threshold_down
        self.output_dir = Path(output_dir)
        self._features_dir = Path(features_dir) if features_dir is not None else None
        self._db_path = Path(db_path) if db_path is not None else None
        self._ledger_db_path = Path(ledger_db_path) if ledger_db_path is not None else None
        self.strict_quality_join = bool(strict_quality_join)
        self.max_missing_join_ratio = max_missing_join_ratio
        self.last_quality_report: Dict[str, Any] = {}
        self.last_contaminated_path: Optional[Path] = None

        self.output_dir.mkdir(parents=True, exist_ok=True)

        logger.info("Configuração:")
        logger.info(f"  Horizonte: {horizon_minutes} minutos")
        logger.info(f"  Threshold Up: +{threshold_up*100:.2f}%")
        logger.info(f"  Threshold Down: -{threshold_down*100:.2f}%")

    def _resolve_features_dir(self) -> Path:
        return self._features_dir if self._features_dir is not None else DatasetConfig.FEATURES_DIR

    def _resolve_db_path(self) -> Path:
        return self._db_path if self._db_path is not None else DatasetConfig.DB_PATH

    def _resolve_ledger_db_path(self) -> Path:
        if self._ledger_db_path is not None:
            return self._ledger_db_path
        return self._resolve_db_path()

    def load_window_quality(self) -> Optional[pd.DataFrame]:
        """Carrega tabela window_quality do SQLite para join por window_uid."""
        candidates = [self._resolve_ledger_db_path()]
        db_fallback = self._resolve_db_path()
        if db_fallback not in candidates:
            candidates.append(db_fallback)

        for db_candidate in candidates:
            if not db_candidate.exists():
                continue
            conn = None
            try:
                conn = sqlite3.connect(str(db_candidate))
                cur = conn.cursor()
                cur.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='window_quality'"
                )
                if cur.fetchone() is None:
                    continue
                wq_df = pd.read_sql_query(
                    """
                    SELECT window_uid, connection_epoch, segment_id, status,
                           quality_known, quality_reasons_json, decision_eligible,
                           quality_cohort, contamination_class_json
                    FROM window_quality
                    """,
                    conn,
                )
                if len(wq_df) > 0:
                    return wq_df
            except Exception as e:
                logger.warning(f"Erro ao ler window_quality em {db_candidate}: {e}")
            finally:
                if conn is not None:
                    conn.close()
        return None

    def _attach_window_quality(self, full_df: pd.DataFrame) -> pd.DataFrame:
        """Aplica join com window_quality e classificação fail-closed por linha."""
        df = full_df.copy().reset_index(drop=True)
        wq_df = self.load_window_quality()
        wq_map: Dict[str, Dict[str, Any]] = {}
        if wq_df is not None and len(wq_df) > 0:
            for row in wq_df.to_dict(orient="records"):
                uid = str(row.get("window_uid") or "").strip()
                if uid:
                    wq_map[uid] = row

        n_rows = len(df)
        missing_join_count = 0
        norm_uid: List[Optional[str]] = []
        norm_epoch: List[Optional[int]] = []
        norm_seg: List[Optional[str]] = []
        norm_status: List[str] = []
        norm_reasons: List[str] = []
        norm_eligible: List[bool] = []
        norm_cohort: List[str] = []
        norm_contam: List[str] = []

        for row in df.to_dict(orient="records"):
            raw_uid = row.get("window_uid")
            uid = (
                str(raw_uid).strip()
                if raw_uid is not None and not (isinstance(raw_uid, float) and np.isnan(raw_uid))
                else ""
            )
            if wq_map:
                wq = wq_map.get(uid) if uid else None
                if wq is not None:
                    status = str(wq.get("status") or STATUS_UNKNOWN)
                    if status not in VALID_STATUSES:
                        status = STATUS_UNKNOWN
                    reasons = _parse_reason_list(wq.get("quality_reasons_json"))
                    known = bool(int(wq.get("quality_known") or 0) == 1)
                    cohort_raw = str(wq.get("quality_cohort") or COHORT_CONTAMINATED)
                    eligible_raw = bool(int(wq.get("decision_eligible") or 0) == 1)
                    eligible = (
                        known
                        and eligible_raw
                        and status == STATUS_FULL
                        and cohort_raw == COHORT_CLEAN
                    )
                    if status == STATUS_UNKNOWN and REASON_QUALITY_UNKNOWN not in reasons:
                        reasons = [REASON_QUALITY_UNKNOWN, *reasons]
                    cohort = COHORT_CLEAN if eligible else COHORT_CONTAMINATED
                    contam = [
                        c
                        for c in _parse_reason_list(wq.get("contamination_class_json"))
                        if c in CONTAMINATION_CLASSES
                    ]
                    if not eligible and not contam:
                        contam = ["QUALITY_UNKNOWN"]
                    if eligible:
                        contam = []
                    norm_uid.append(uid)
                    norm_epoch.append(
                        int(wq["connection_epoch"]) if wq.get("connection_epoch") is not None else None
                    )
                    norm_seg.append(
                        str(wq["segment_id"]) if wq.get("segment_id") not in (None, "") else None
                    )
                    norm_status.append(status)
                    norm_reasons.append(json.dumps(reasons, ensure_ascii=False))
                    norm_eligible.append(bool(eligible))
                    norm_cohort.append(cohort)
                    norm_contam.append(json.dumps(contam, ensure_ascii=False))
                    continue
                missing_join_count += 1
                norm_uid.append(uid or None)
                norm_epoch.append(None)
                norm_seg.append(None)
                norm_status.append(STATUS_UNKNOWN)
                norm_reasons.append(json.dumps([REASON_QUALITY_UNKNOWN], ensure_ascii=False))
                norm_eligible.append(False)
                norm_cohort.append(COHORT_CONTAMINATED)
                norm_contam.append(json.dumps(["QUALITY_UNKNOWN"], ensure_ascii=False))
                continue

            # Fallback sem tabela window_quality: valida metadados explícitos da linha
            raw_status = row.get("quality_status")
            raw_cohort = row.get("quality_cohort")
            raw_elig = row.get("decision_eligible")
            status = str(raw_status) if str(raw_status) in VALID_STATUSES else STATUS_UNKNOWN
            reasons = _parse_reason_list(row.get("quality_reasons"))
            raw_epoch = row.get("connection_epoch")
            try:
                epoch = (
                    int(raw_epoch)
                    if raw_epoch is not None and not (isinstance(raw_epoch, float) and np.isnan(raw_epoch))
                    else None
                )
            except (TypeError, ValueError):
                epoch = None
            raw_seg = row.get("segment_id")
            seg = (
                str(raw_seg)
                if raw_seg is not None and not (isinstance(raw_seg, float) and np.isnan(raw_seg)) and str(raw_seg)
                else None
            )
            eligible = (
                _strict_bool_true(raw_elig)
                and status == STATUS_FULL
                and str(raw_cohort) == COHORT_CLEAN
                and bool(uid)
                and epoch is not None
                and seg is not None
            )
            if status == STATUS_UNKNOWN and REASON_QUALITY_UNKNOWN not in reasons:
                reasons = [REASON_QUALITY_UNKNOWN, *reasons]
            cohort = COHORT_CLEAN if eligible else COHORT_CONTAMINATED
            contam = [
                c
                for c in _parse_reason_list(row.get("contamination_class"))
                if c in CONTAMINATION_CLASSES
            ]
            if not eligible and not contam:
                contam = ["QUALITY_UNKNOWN"]
            if eligible:
                contam = []
            norm_uid.append(uid or None)
            norm_epoch.append(epoch)
            norm_seg.append(seg)
            norm_status.append(status)
            norm_reasons.append(json.dumps(reasons, ensure_ascii=False))
            norm_eligible.append(bool(eligible))
            norm_cohort.append(cohort)
            norm_contam.append(json.dumps(contam, ensure_ascii=False))

        df["window_uid"] = norm_uid
        df["connection_epoch"] = pd.Series(norm_epoch, dtype="Int64")
        df["segment_id"] = norm_seg
        df["quality_status"] = norm_status
        df["quality_reasons"] = norm_reasons
        df["decision_eligible"] = pd.Series(norm_eligible, dtype="bool")
        df["quality_cohort"] = norm_cohort
        df["contamination_class"] = norm_contam

        clean_count = int(
            (df["decision_eligible"] & (df["quality_cohort"] == COHORT_CLEAN)).sum()
        )
        unknown_count = int((df["quality_status"] == STATUS_UNKNOWN).sum())
        contaminated_count = int(n_rows - clean_count)
        missing_ratio = (missing_join_count / n_rows) if (wq_map and n_rows > 0) else 0.0
        mass_missing = bool(wq_map and missing_ratio > 0.5)
        self.last_quality_report = {
            "total": n_rows,
            "clean": clean_count,
            "contaminated": contaminated_count,
            "unknown": unknown_count,
            "missing_quality_join": missing_join_count,
            "missing_join_ratio": missing_ratio,
            "quality_join_used": bool(wq_map),
            "mass_join_missing": mass_missing,
        }
        logger.info(
            "Qualidade do dataset: total=%d clean=%d contaminated=%d unknown=%d missing_join=%d",
            n_rows,
            clean_count,
            contaminated_count,
            unknown_count,
            missing_join_count,
        )
        if missing_join_count > 0:
            logger.warning(
                "DatasetGenerator: %d/%d linhas sem match em window_quality foram marcadas como QUALITY_UNKNOWN.",
                missing_join_count,
                n_rows,
            )
        threshold = (
            self.max_missing_join_ratio
            if self.max_missing_join_ratio is not None
            else (0.5 if self.strict_quality_join else None)
        )
        if threshold is not None and wq_map and missing_ratio > threshold:
            raise RuntimeError(
                f"Join com window_quality ausente em massa: {missing_join_count}/{n_rows}"
            )
        return df

    def load_features(self) -> Optional[pd.DataFrame]:
        """Carrega todas as features do FeatureStore e resolve qualidade."""
        features_dir = self._resolve_features_dir()
        logger.info(f"Carregando features de: {features_dir}")

        parquet_files = sorted(features_dir.glob("**/*.parquet"))

        if not parquet_files:
            logger.error("Nenhum arquivo Parquet encontrado.")
            return None

        logger.info(f"Encontrados {len(parquet_files)} arquivos Parquet.")

        dfs = []
        for file in parquet_files:
            try:
                df = pd.read_parquet(file)
                dfs.append(df)
                logger.info(f"  {file.name}: {len(df)} linhas")
            except Exception as e:
                logger.warning(f"Erro ao ler {file}: {e}")

        if not dfs:
            logger.error("Nenhum DataFrame carregado.")
            return None

        full_df = pd.concat(dfs, ignore_index=True)
        if "window_uid" in full_df.columns:
            has_uid = full_df["window_uid"].notna() & (full_df["window_uid"].astype(str).str.strip() != "")
            df_uid = full_df[has_uid].drop_duplicates(subset=["window_uid"], keep="first")
            df_no_uid = full_df[~has_uid]
            full_df = pd.concat([df_uid, df_no_uid], ignore_index=True)

        full_df = self._attach_window_quality(full_df)
        logger.info(f"Total features: {len(full_df)} linhas, {len(full_df.columns)} colunas")

        return full_df

    def load_ai_decisions(self) -> Optional[pd.DataFrame]:
        """Carrega decisões da IA do banco SQLite."""
        db_path = self._resolve_db_path()
        if not db_path.exists():
            logger.warning(f"Banco de dados não encontrado: {db_path}")
            return None

        logger.info(f"Carregando decisões da IA de: {db_path}")

        try:
            conn = sqlite3.connect(str(db_path))
            cursor = conn.cursor()
            cursor.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='events'"
            )
            if cursor.fetchone() is None:
                conn.close()
                logger.info(f"Tabela events ausente em {db_path}; seguindo sem merge de IA.")
                return None
            cursor.execute("SELECT payload FROM events ORDER BY timestamp_ms ASC")
            
            ai_records = []
            for (payload_json,) in cursor:
                try:
                    ev = json.loads(payload_json)
                except json.JSONDecodeError:
                    continue
                
                # Filtra eventos de IA
                if (ev.get("tipo_evento") or "").upper() != "AI_ANALYSIS":
                    continue
                
                ai_result = ev.get("ai_result", {})
                ai_payload = ev.get("ai_payload", {})
                
                ts_ms = ev.get("timestamp_ms") or ev.get("epoch_ms")
                
                if ts_ms is None:
                    continue
                
                record = {
                    "timestamp_ms": int(ts_ms),
                    "ai_action": ai_result.get("action", "unknown"),
                    "ai_sentiment": ai_result.get("sentiment", "neutral"),
                    "ai_confidence": ai_result.get("confidence", 0.0),
                    "ai_entry_zone": ai_result.get("entry_zone"),
                    "ai_invalidation_zone": ai_result.get("invalidation_zone"),
                    "anchor_price": ev.get("anchor_price"),
                }
                
                # Adiciona contexto quantitativo se existir
                quant = ai_payload.get("quant_model", {})
                if quant:
                    record["ml_prob_up"] = quant.get("model_probability_up")
                    record["ml_action_bias"] = quant.get("action_bias")
                    record["ml_confidence"] = quant.get("confidence_score")
                
                ai_records.append(record)
            
            conn.close()
            
            if not ai_records:
                logger.warning("Nenhuma decisão de IA encontrada.")
                return None
            
            df_ai = pd.DataFrame(ai_records)
            logger.info(f"Decisões da IA carregadas: {len(df_ai)} eventos")
            
            return df_ai
            
        except Exception as e:
            logger.error(f"Erro ao acessar banco: {e}")
            return None
    
    def find_price_column(self, df: pd.DataFrame) -> Optional[str]:
        """Encontra coluna de preço no DataFrame."""
        candidates = [
            "enriched.ohlc.close",
            "price_close",
            "close",
            "p",
            "last_price",
            "price"
        ]
        
        for col in candidates:
            if col in df.columns:
                logger.info(f"Coluna de preço identificada: {col}")
                return col
        
        # Busca parcial
        for col in df.columns:
            if any(term in col.lower() for term in ['close', 'price']):
                logger.info(f"Coluna de preço (match parcial): {col}")
                return col
        
        return None
    
    def find_timestamp_column(self, df: pd.DataFrame) -> Optional[str]:
        """Encontra coluna de timestamp no DataFrame."""
        candidates = ["saved_at", "timestamp", "epoch_ms", "timestamp_utc"]
        
        for col in candidates:
            if col in df.columns:
                return col
        
        return None
    
    def add_future_prices(self, df: pd.DataFrame, price_col: str) -> pd.DataFrame:
        """Adiciona preço futuro e calcula labels sem cruzar segmentos."""
        logger.info(f"Calculando preços futuros (horizonte: {self.horizon_minutes} janelas)...")
        df = df.copy()
        if len(df) == 0:
            df["future_price"] = pd.Series(dtype="float64")
            df["future_return"] = pd.Series(dtype="float64")
            df["label_direction"] = pd.Series(dtype="int64")
            df["label_binary"] = pd.Series(dtype="int64")
            return df

        if self.horizon_minutes <= 0:
            df["future_price"] = df[price_col]
            df["future_return"] = 0.0
            df["label_direction"] = 0
            df["label_binary"] = 0
            return df

        # Preço futuro respeitando segmento quando disponível (não cruza lacunas)
        if "segment_id" in df.columns and df["segment_id"].notna().any():
            df["future_price"] = df.groupby("segment_id", dropna=False, sort=False)[
                price_col
            ].shift(-self.horizon_minutes)
        else:
            df["future_price"] = df[price_col].shift(-self.horizon_minutes)

        # Retorno futuro
        df["future_return"] = (df["future_price"] - df[price_col]) / df[price_col]

        # Labels
        df["label_direction"] = df.apply(
            lambda row: compute_label_direction(
                row[price_col] if pd.notna(row[price_col]) else 0,
                row["future_price"] if pd.notna(row["future_price"]) else 0,
                self.threshold_up,
                self.threshold_down,
            ),
            axis=1,
        )

        df["label_binary"] = df.apply(
            lambda row: compute_label_binary(
                row[price_col] if pd.notna(row[price_col]) else 0,
                row["future_price"] if pd.notna(row["future_price"]) else 0,
                self.threshold_up,
            ),
            axis=1,
        )

        # Remove linhas sem futuro somente quando existem amostras completas suficientes
        if df["future_return"].notna().any():
            df = df.dropna(subset=["future_return"]).copy()
        else:
            logger.warning(
                "Horizonte futuro (%d) excede janelas contínuas disponíveis (%d); "
                "preservando linhas limpas sem descartar por future_return.",
                self.horizon_minutes,
                len(df),
            )

        logger.info(f"Após cálculo de labels: {len(df)} linhas")

        if len(df) > 0:
            label_counts = df["label_direction"].value_counts()
            logger.info("Distribuição label_direction:")
            logger.info(f"  +1 (up):   {label_counts.get(1, 0)} ({label_counts.get(1, 0)/len(df)*100:.1f}%)")
            logger.info(f"   0 (flat): {label_counts.get(0, 0)} ({label_counts.get(0, 0)/len(df)*100:.1f}%)")
            logger.info(f"  -1 (down): {label_counts.get(-1, 0)} ({label_counts.get(-1, 0)/len(df)*100:.1f}%)")

        return df
    
    def merge_with_ai_decisions(
        self,
        df_features: pd.DataFrame,
        df_ai: Optional[pd.DataFrame]
    ) -> pd.DataFrame:
        """Combina features com decisões da IA (quando disponível)."""
        if df_ai is None or len(df_ai) == 0:
            logger.warning("Sem decisões de IA para merge. Adicionando colunas vazias.")
            df_features["ai_action"] = None
            df_features["ai_sentiment"] = None
            df_features["ai_confidence"] = None
            return df_features
        
        # Encontra coluna de timestamp nas features
        ts_col = self.find_timestamp_column(df_features)
        
        if ts_col is None:
            logger.warning("Sem coluna de timestamp nas features. Merge não possível.")
            df_features["ai_action"] = None
            df_features["ai_sentiment"] = None
            df_features["ai_confidence"] = None
            return df_features
        
        logger.info(f"Fazendo merge por timestamp (coluna: {ts_col})...")
        
        # Converte timestamps para ms
        df_features = df_features.copy()
        df_features["_ts_ms"] = pd.to_datetime(df_features[ts_col]).astype("int64") // 10**6
        
        # Merge asof (closest match)
        df_features = df_features.sort_values("_ts_ms")
        df_ai = df_ai.sort_values("timestamp_ms")
        
        df_merged = pd.merge_asof(
            df_features,
            df_ai,
            left_on="_ts_ms",
            right_on="timestamp_ms",
            direction="nearest",
            tolerance=300000  # 5 minutos de tolerância
        )
        
        df_merged.drop(columns=["_ts_ms", "timestamp_ms"], errors="ignore", inplace=True)
        
        matched = df_merged["ai_action"].notna().sum()
        logger.info(f"Merge concluído: {matched}/{len(df_merged)} linhas com decisão da IA")
        
        return df_merged
    
    def clean_dataset(self, df: pd.DataFrame, *, preserve_quality_columns: bool = True) -> pd.DataFrame:
        """Limpa dataset removendo colunas desnecessárias, preservando metadados de qualidade."""
        logger.info("Limpando dataset...")
        preserved = set(DatasetConfig.QUALITY_PRESERVE_COLUMNS) if preserve_quality_columns else set()

        cols_to_drop = [
            col for col in DatasetConfig.DROP_COLUMNS
            if col in df.columns and col not in preserved
        ]
        if cols_to_drop:
            df = df.drop(columns=cols_to_drop, errors="ignore")
            logger.info(f"Removidas {len(cols_to_drop)} colunas: {cols_to_drop}")

        initial_cols = len(df.columns)

        # Remove colunas totalmente NaN (exceto colunas de qualidade/identidade preservadas)
        all_na_cols = [c for c in df.columns if c not in preserved and df[c].isna().all()]
        if all_na_cols:
            df = df.drop(columns=all_na_cols, errors="ignore")

        # Só remove colunas constantes quando há amostra grande e nunca remove colunas preservadas/labels
        if len(df) > 10:
            protected = preserved | {"label_direction", "label_binary"}
            nunique = df.nunique()
            cols_single = [
                c for c in nunique[nunique <= 1].index.tolist()
                if c not in protected
            ]
            if cols_single:
                df = df.drop(columns=cols_single, errors="ignore")

        logger.info(f"Colunas após limpeza: {len(df.columns)} (removidas {initial_cols - len(df.columns)})")

        return df

    def generate(self) -> Optional[Path]:
        """Executa pipeline completo de geração de dataset limpo e dataset contaminado."""
        logger.info("=" * 60)
        logger.info("GERAÇÃO DE DATASET PARA TREINAMENTO")
        logger.info("=" * 60)

        # 1. Carrega features e resolve qualidade via window_quality
        df_features = self.load_features()
        if df_features is None or len(df_features) == 0:
            logger.error("Falha ao carregar features.")
            return None

        # 2. Encontra coluna de preço e ordena por timestamp
        price_col = self.find_price_column(df_features)
        if price_col is None:
            logger.error("Coluna de preço não encontrada.")
            return None

        ts_col = self.find_timestamp_column(df_features)
        if ts_col:
            df_features[ts_col] = pd.to_datetime(df_features[ts_col], errors="coerce")
            df_features = df_features.sort_values(ts_col).reset_index(drop=True)
            logger.info(f"Dados ordenados por: {ts_col}")

        # 3. Separa estritamente coorte limpa da contaminada/desconhecida
        clean_mask = (
            df_features["decision_eligible"].map(_strict_bool_true)
            & (df_features["quality_cohort"] == COHORT_CLEAN)
        )
        df_clean_src = df_features[clean_mask].copy().reset_index(drop=True)
        df_contam_src = df_features[~clean_mask].copy().reset_index(drop=True)

        # 4. Salva dataset contaminado/desconhecido em arquivo separado sem apagar nada
        contam_path = self.output_dir / DatasetConfig.CONTAMINATED_FILE
        try:
            df_contam_src.to_parquet(contam_path, index=False, compression="snappy")
            logger.info(f"Dataset contaminado salvo: {contam_path} ({len(df_contam_src)} linhas)")
        except Exception as e:
            logger.error(f"Erro ao salvar Parquet contaminado: {e}")
            contam_path = contam_path.with_suffix(".csv")
            df_contam_src.to_csv(contam_path, index=False)
            logger.info(f"Fallback CSV contaminado salvo: {contam_path}")
        self.last_contaminated_path = contam_path

        # 5. Processa somente dados limpos para training_dataset.parquet
        if len(df_clean_src) > 0:
            df_clean_labeled = self.add_future_prices(df_clean_src, price_col)
        else:
            df_clean_labeled = self.add_future_prices(df_clean_src, price_col)

        df_ai = self.load_ai_decisions()
        df_final = self.merge_with_ai_decisions(df_clean_labeled, df_ai)
        df_final = self.clean_dataset(df_final, preserve_quality_columns=True)

        initial_len = len(df_final)
        if "window_uid" in df_final.columns and len(df_final) > 0:
            df_final = df_final.drop_duplicates(subset=["window_uid"], keep="first")
        else:
            df_final = df_final.drop_duplicates()
        if len(df_final) < initial_len:
            logger.info(f"Removidas {initial_len - len(df_final)} duplicatas")

        output_path = self.output_dir / DatasetConfig.OUTPUT_FILE
        try:
            df_final.to_parquet(output_path, index=False, compression="snappy")
            logger.info(f"Dataset limpo salvo: {output_path}")
            logger.info(f"  Linhas limpas: {len(df_final)}")
            logger.info(f"  Colunas: {len(df_final.columns)}")
        except Exception as e:
            logger.error(f"Erro ao salvar Parquet: {e}")
            csv_path = output_path.with_suffix(".csv")
            df_final.to_csv(csv_path, index=False)
            logger.info(f"Fallback CSV salvo: {csv_path}")
            output_path = csv_path

        self._print_column_summary(df_final)

        return output_path
    
    def _print_column_summary(self, df: pd.DataFrame):
        """Imprime resumo das colunas do dataset."""
        print("\n" + "="*60)
        print("ESTRUTURA DO DATASET")
        print("="*60)
        
        # Agrupa colunas por tipo
        feature_cols = [c for c in df.columns if c not in [
            "label_direction", "label_binary", "future_return",
            "ai_action", "ai_sentiment", "ai_confidence",
            "ai_entry_zone", "ai_invalidation_zone", "anchor_price",
            "ml_prob_up", "ml_action_bias", "ml_confidence"
        ]]
        
        ai_cols = [c for c in df.columns if c.startswith("ai_")]
        ml_cols = [c for c in df.columns if c.startswith("ml_")]
        label_cols = [c for c in df.columns if c.startswith("label_") or c == "future_return"]
        
        print(f"\nFeatures ({len(feature_cols)} colunas):")
        print(f"  {', '.join(feature_cols[:10])}...")
        
        print(f"\nDecisões da IA ({len(ai_cols)} colunas):")
        for col in ai_cols:
            print(f"  - {col}")
        
        print(f"\nContexto ML ({len(ml_cols)} colunas):")
        for col in ml_cols:
            print(f"  - {col}")
        
        print(f"\nLabels ({len(label_cols)} colunas):")
        for col in label_cols:
            print(f"  - {col}")
        
        print("="*60)


# =============================================================================
# MAIN
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Gera dataset para treinamento de modelos quantitativos."
    )
    parser.add_argument(
        "--horizon", "-n",
        type=int,
        default=DatasetConfig.HORIZON_MINUTES,
        help=f"Horizonte de previsão em janelas/minutos (default: {DatasetConfig.HORIZON_MINUTES})"
    )
    parser.add_argument(
        "--threshold-up", "-u",
        type=float,
        default=DatasetConfig.THRESHOLD_UP,
        help=f"Threshold para label +1 (default: {DatasetConfig.THRESHOLD_UP})"
    )
    parser.add_argument(
        "--threshold-down", "-d",
        type=float,
        default=DatasetConfig.THRESHOLD_DOWN,
        help=f"Threshold para label -1 (default: {DatasetConfig.THRESHOLD_DOWN})"
    )
    parser.add_argument(
        "--output-dir", "-o",
        type=str,
        default=str(DatasetConfig.OUTPUT_DIR),
        help=f"Diretório de saída (default: {DatasetConfig.OUTPUT_DIR})"
    )
    
    args = parser.parse_args()
    
    generator = DatasetGenerator(
        horizon_minutes=args.horizon,
        threshold_up=args.threshold_up,
        threshold_down=args.threshold_down,
        output_dir=Path(args.output_dir)
    )
    
    output_path = generator.generate()
    
    if output_path:
        print(f"\n✅ Dataset gerado com sucesso: {output_path}")
        print(f"\nPara ajustar parâmetros, edite:")
        print(f"  - Horizonte: --horizon N (ou DatasetConfig.HORIZON_MINUTES)")
        print(f"  - Thresholds: --threshold-up X --threshold-down Y")
        print(f"\nPróximos passos:")
        print(f"  python ml/train_model.py  # Para treinar modelo XGBoost")
    else:
        print("\n❌ Falha na geração do dataset.")
        sys.exit(1)


if __name__ == "__main__":
    main()
