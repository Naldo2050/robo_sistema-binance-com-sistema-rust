"""Testes de integração herméticos dos Replays A e B1/B2 (Fase 8: T18).

Artefatos externos (não versionados):
- harness ``obs_runner.py``;
- captura A (live sem reconexão) em
  ``backup_previous_observation/live/raw/messages.jsonl``;
- captura B (live com reconexão) em ``live/raw/messages.jsonl``;
- metadados da reconexão B em ``live/metrics/reconnect_metadata.json``.

Resolução de caminhos (sem caminho absoluto de ambiente no código):
- ``CONTINUITY_OBS_ROOT``: raiz da observação (default:
  ``<tempdir>/opencode/obs_reconnect_20261212``);
- overrides individuais: ``CONTINUITY_REPLAY_HARNESS``,
  ``CONTINUITY_REPLAY_CAPTURE_A``, ``CONTINUITY_REPLAY_CAPTURE_B``,
  ``CONTINUITY_REPLAY_META_B``.

Como obter os artefatos com o harness (somente leitura, rede pública):
- Captura A (sem injeção de reconexão)::
    python <obs_runner.py> --mode live --repo . --run-dir <root>/backup_previous_observation \
      --duration-seconds 900 --stable-seconds 240 --post-reconnect-seconds 420 --git-sha <HEAD>
- Captura B + metadados (com injeção de reconexão)::
    python <obs_runner.py> --mode live --repo . --run-dir <root> \
      --duration-seconds 900 --stable-seconds 240 --post-reconnect-seconds 420 \
      --inject-reconnect --git-sha <HEAD>
  O harness grava ``live/raw/messages.jsonl`` e
  ``live/metrics/reconnect_metadata.json``.

As asserções abaixo são ancoradas na captura histórica de 2026-12-12 (números
de janelas, IDs e lacuna exatos). Se os artefatos originais não estiverem
disponíveis, os testes são explicitamente marcados como BLOQUEADOS (skip);
uma nova captura live não substitui silenciosamente a fixture sem recalibrar
as expectativas.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd
import pytest

from ml.generate_dataset import DatasetGenerator
from paper_trading.ledger import PaperLedger
from paper_trading.scorecard import scorecard
from scripts.continuity.compare_replays import compare_projections

REPO_ROOT = Path(__file__).resolve().parents[2]
BASELINE_SHA = "b57e0b76e42ef73225da2905e9e74bbde091ca90"


def _obs_root() -> Path:
    raw = os.environ.get("CONTINUITY_OBS_ROOT", "").strip()
    if raw:
        return Path(raw).expanduser()
    return Path(tempfile.gettempdir()) / "opencode" / "obs_reconnect_20261212"


def _artifact(env_var: str, relative_path: str) -> Path:
    raw = os.environ.get(env_var, "").strip()
    if raw:
        return Path(raw).expanduser()
    return _obs_root() / relative_path


def _harness_path() -> Path:
    return _artifact("CONTINUITY_REPLAY_HARNESS", "harness/obs_runner.py")


def _capture_a_path() -> Path:
    return _artifact(
        "CONTINUITY_REPLAY_CAPTURE_A",
        "backup_previous_observation/live/raw/messages.jsonl",
    )


def _capture_b_path() -> Path:
    return _artifact("CONTINUITY_REPLAY_CAPTURE_B", "live/raw/messages.jsonl")


def _meta_b_path() -> Path:
    return _artifact(
        "CONTINUITY_REPLAY_META_B",
        "live/metrics/reconnect_metadata.json",
    )


def _require_artifact(
    path: Path, *, label: str, env_var: str, how_to: str
) -> None:
    if not path.is_file():
        pytest.skip(
            f"BLOQUEADO: {label} ausente em {path}. Defina {env_var} "
            f"(ou CONTINUITY_OBS_ROOT) apontando para o artefato original. "
            f"Procedimento: {how_to}"
        )


def _replay_env() -> Dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "PYTHONDONTWRITEBYTECODE": "1",
            "LOAD_DOTENV": "0",
            "OBSERVATION_MODE": "1",
            "AI_ENABLED": "false",
            "HYBRID_ENABLED": "false",
            "EXECUTION_ENABLED": "false",
            "BOT_TEST_MODE": "1",
            "FORENSIC_CAPTURE": "0",
            "PAPER_SHADOW_ENABLED": "1",
            "PAPER_MODE": "FOLLOW_SIGNAL",
            "PAPER_COHORT_ID": "OBS_RECONNECT_20261212",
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
        }
    )
    return env


def _run_harness(
    *,
    harness_path: Path,
    run_dir: Path,
    raw_path: Path,
    meta_path: Path | None,
    replay_speed: float,
    queue_capacity: int,
    queue_blocking: bool,
    worker_delay_ms: int,
) -> Dict[str, Any]:
    proj_path = run_dir / "metrics" / "replay_projection.json"
    cmd: List[str] = [
        sys.executable,
        str(harness_path),
        "--mode",
        "replay",
        "--repo",
        str(REPO_ROOT),
        "--run-dir",
        str(run_dir),
        "--raw-path",
        str(raw_path),
        "--replay-speed",
        str(replay_speed),
        "--window-queue-capacity",
        str(queue_capacity),
        "--worker-delay-ms",
        str(worker_delay_ms),
        "--require-no-drops",
        "--projection-out",
        str(proj_path),
        "--git-sha",
        BASELINE_SHA,
    ]
    if meta_path is not None:
        cmd.extend(["--reconnect-metadata-path", str(meta_path)])
    if queue_blocking:
        cmd.append("--window-queue-blocking")

    proc = subprocess.run(
        cmd,
        env=_replay_env(),
        capture_output=True,
        text=True,
        timeout=150,
        check=False,
    )
    assert proc.returncode == 0, (
        f"Harness replay failed rc={proc.returncode}\nSTDOUT:\n{proc.stdout[-2000:]}\nSTDERR:\n{proc.stderr[-2000:]}"
    )
    final_metrics = json.loads(
        (run_dir / "metrics" / "final_metrics.json").read_text(encoding="utf-8")
    )
    projection = json.loads(proj_path.read_text(encoding="utf-8"))
    return {
        "run_dir": run_dir,
        "final": final_metrics,
        "projection": projection,
    }


@pytest.mark.integration
@pytest.mark.timeout(180)
def test_t18_replay_a_no_reconnect_regression_free(tmp_path: Path) -> None:
    harness_path = _harness_path()
    capture_a_path = _capture_a_path()
    _require_artifact(
        harness_path,
        label="harness obs_runner.py",
        env_var="CONTINUITY_REPLAY_HARNESS",
        how_to="copie/aponte o obs_runner.py arquivado da observação de 2026-12-12.",
    )
    _require_artifact(
        capture_a_path,
        label="captura A (live sem reconexão)",
        env_var="CONTINUITY_REPLAY_CAPTURE_A",
        how_to=(
            "gere com `obs_runner.py --mode live --repo <repo> "
            "--run-dir <root>/backup_previous_observation --stable-seconds 240 "
            "--post-reconnect-seconds 420` (sem --inject-reconnect) ou forneça "
            "a captura histórica arquivada; as asserções exigem a fixture original."
        ),
    )

    run_a = _run_harness(
        harness_path=harness_path,
        run_dir=tmp_path / "A",
        raw_path=capture_a_path,
        meta_path=None,
        replay_speed=1.0,
        queue_capacity=4,
        queue_blocking=False,
        worker_delay_ms=0,
    )
    proj = run_a["projection"]
    final = run_a["final"]

    assert final["verdict"]["status"] == "OBSERVED"
    assert final["tripwire"]["blocked_count"] == 0
    assert final["tripwire"]["dns_count"] == 0
    assert final["reconnect_simulated"] == 0

    windows = proj["windows"]
    assert len(windows) == 16
    assert proj["incidents"] == []
    assert sum(1 for w in windows if w["warmup"] and w["warmup"]["kind"] == "INITIAL") == 3
    assert sum(1 for w in windows if w["warmup"] and w["warmup"]["kind"] == "RECONNECT") == 0
    assert sum(1 for w in windows if w["status"] == "FULL") == 12
    assert windows[-1]["status"] == "PARTIAL"
    assert "SHUTDOWN_PARTIAL" in windows[-1]["quality_reasons"]

    warmup_uids = {w["window_uid"] for w in windows if not w["decision_eligible"]}
    assert all(o["window_uid"] not in warmup_uids for o in proj["orders"])
    assert all(t["quality_cohort"] == "CLEAN" and t["data_gap"] is False for t in proj["trades"])
    assert proj["shutdown"]["final_partial_submitted"] is True
    assert proj["shutdown"]["clean_stop"] is False


@pytest.mark.integration
@pytest.mark.timeout(240)
def test_t18_replay_b1_vs_b2_deterministic_end_to_end(tmp_path: Path) -> None:
    harness_path = _harness_path()
    capture_b_path = _capture_b_path()
    meta_b_path = _meta_b_path()
    _require_artifact(
        harness_path,
        label="harness obs_runner.py",
        env_var="CONTINUITY_REPLAY_HARNESS",
        how_to="copie/aponte o obs_runner.py arquivado da observação de 2026-12-12.",
    )
    _require_artifact(
        capture_b_path,
        label="captura B (live com reconexão)",
        env_var="CONTINUITY_REPLAY_CAPTURE_B",
        how_to=(
            "gere com `obs_runner.py --mode live --repo <repo> --run-dir <root> "
            "--stable-seconds 240 --post-reconnect-seconds 420 --inject-reconnect` "
            "ou forneça a captura histórica arquivada; as asserções exigem a fixture original."
        ),
    )
    _require_artifact(
        meta_b_path,
        label="metadados de reconexão B",
        env_var="CONTINUITY_REPLAY_META_B",
        how_to=(
            "o modo live do obs_runner.py grava "
            "<root>/live/metrics/reconnect_metadata.json na mesma execução da captura B."
        ),
    )

    run_b1 = _run_harness(
        harness_path=harness_path,
        run_dir=tmp_path / "B1",
        raw_path=capture_b_path,
        meta_path=meta_b_path,
        replay_speed=1.0,
        queue_capacity=4,
        queue_blocking=False,
        worker_delay_ms=0,
    )
    run_b2 = _run_harness(
        harness_path=harness_path,
        run_dir=tmp_path / "B2",
        raw_path=capture_b_path,
        meta_path=meta_b_path,
        replay_speed=4.0,
        queue_capacity=1,
        queue_blocking=True,
        worker_delay_ms=250,
    )

    cmp_res = compare_projections(run_b1["projection"], run_b2["projection"])
    assert cmp_res["identical"] is True, (
        f"ORDERING_EPOCH_SUSPECT: B1!=B2 {cmp_res['classifications']} {cmp_res['diffs']}"
    )
    assert cmp_res["sha256_left"] == cmp_res["sha256_right"]

    proj = run_b1["projection"]
    windows = proj["windows"]
    assert len(windows) == 13
    assert sum(1 for w in windows if w["status"] == "FULL") == 5
    assert sum(1 for w in windows if w["warmup"] is not None) == 6
    assert sum(1 for w in windows if w["partial"] is not None) == 4
    assert all(w["coverage"]["coverage_ratio"] is None for w in windows)

    # Janelas 4 e 5 compartilham close_ms=1797172680000 mas possuem época/segmento/UID distintos
    assert windows[4]["close_ms"] == 1797172680000
    assert windows[5]["close_ms"] == 1797172680000
    assert windows[4]["connection_epoch"] == 1
    assert windows[5]["connection_epoch"] == 2
    assert windows[4]["window_uid"] != windows[5]["window_uid"]
    assert "PARTIAL_RECONNECT" in windows[4]["quality_reasons"]
    assert "WARMUP_RECONNECT" not in windows[4]["quality_reasons"]
    assert "STREAM_GAP" in windows[5]["quality_reasons"]
    assert "WARMUP_RECONNECT" in windows[5]["quality_reasons"]

    # Lacuna exata da Captura B: 11 agg_ids, 51 raw trades, 2308 ms
    assert len(proj["incidents"]) == 1
    inc = proj["incidents"][0]
    assert inc["agg_id_gap_count"] == 11
    assert inc["trade_seq_gap_count"] == 51
    assert inc["duration_ms"] == 2308

    # Paper trading: 3 ordens, 2 trades CLEAN, 1 trade CONTAMINATED (DATA_GAP no 1o tick pos-gap)
    assert len(proj["orders"]) == 3
    assert len(proj["trades"]) == 3
    clean_trades = [t for t in proj["trades"] if t["quality_cohort"] == "CLEAN"]
    contam_trades = [t for t in proj["trades"] if t["quality_cohort"] == "CONTAMINATED"]
    assert len(clean_trades) == 2
    assert len(contam_trades) == 1
    t_gap = contam_trades[0]
    assert t_gap["side"] == "SHORT"
    assert t_gap["exit_reason"] == "DATA_GAP"
    assert t_gap["data_gap"] is True
    assert "STREAM_GAP" in t_gap["contamination_class"]
    assert inc["incident_id"] in t_gap["crossed_incident_ids"]
    assert t_gap["closed_ts_ms"] == 1797172651548

    # Sinais: nenhuma janela inelegível produziu ordem; janela 2 suprimida via AUDIT_ONLY
    inelig_uids = {w["window_uid"] for w in windows if not w["decision_eligible"]}
    assert all(o["window_uid"] not in inelig_uids for o in proj["orders"])
    assert any(
        s["close_ms"] == 1797172560000 and s["disposition"] == "AUDIT_ONLY"
        for s in proj["signals"]
    )

    # FeatureStore + DatasetGenerator + Ledger/Scorecard reais sobre B1
    b1_dir = run_b1["run_dir"]
    feat_files = list((b1_dir / "features").rglob("*.parquet"))
    assert feat_files
    df_feat = pd.concat([pd.read_parquet(f) for f in feat_files], ignore_index=True)
    assert len(df_feat) == 13  # 1 linha por janela (sem duplicação)

    db_path = b1_dir / "dados" / "paper_ledger.db"
    gen = DatasetGenerator(
        horizon_minutes=15,
        output_dir=b1_dir / "datasets",
        features_dir=b1_dir / "features",
        db_path=db_path,
        ledger_db_path=db_path,
    )
    clean_ds_path = gen.generate()
    assert clean_ds_path is not None and gen.last_contaminated_path is not None
    assert len(pd.read_parquet(clean_ds_path)) == 5
    assert len(pd.read_parquet(gen.last_contaminated_path)) == 8

    ledger = PaperLedger(str(db_path))
    sc_clean = scorecard(ledger.get_closed_trades("OBS_RECONNECT_20261212"))
    ledger.close()
    assert sc_clean.total_trades == 2
    assert sc_clean.contaminated_trades_excluded == 1

    # Shutdown honesto
    assert proj["shutdown"]["final_partial_submitted"] is True
    assert proj["shutdown"]["clean_stop"] is False
    assert proj["shutdown"]["shutdown_status"] == "SHUTDOWN_PARTIAL"


def test_t18_compare_replays_flags_ordering_epoch_divergence() -> None:
    left = {
        "projection_schema": "continuity-replay/v1",
        "fixture": {"name": "B"},
        "windows": [
            {
                "window_uid": "BTCUSDT:fut_agg:e000001:1:w1",
                "connection_epoch": 1,
                "status": "PARTIAL",
                "gap": None,
            }
        ],
        "signals": [],
        "orders": [],
        "trades": [],
        "incidents": [],
        "shutdown": {},
    }
    right = {
        **left,
        "windows": [
            {
                "window_uid": "BTCUSDT:fut_agg:e000002:1:w1",
                "connection_epoch": 2,
                "status": "WARMUP",
                "gap": None,
            }
        ],
    }
    res = compare_projections(left, right)
    assert res["identical"] is False
    assert "ORDERING_EPOCH_SUSPECT" in res["classifications"]
