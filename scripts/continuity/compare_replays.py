"""Compara projeções canônicas de replay (`continuity-replay/v1`) por SHA-256."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional


def canonical_dumps(payload: Dict[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def projection_sha256(payload: Dict[str, Any]) -> str:
    return hashlib.sha256(canonical_dumps(payload).encode("utf-8")).hexdigest()


def _summarize(proj: Dict[str, Any]) -> Dict[str, Any]:
    windows = proj.get("windows") or []
    signals = proj.get("signals") or []
    orders = proj.get("orders") or []
    trades = proj.get("trades") or []
    incidents = proj.get("incidents") or []
    return {
        "schema": proj.get("projection_schema"),
        "windows": len(windows),
        "full_windows": sum(1 for w in windows if w.get("status") == "FULL"),
        "warmup_windows": sum(1 for w in windows if w.get("warmup") is not None),
        "partial_windows": sum(1 for w in windows if w.get("partial") is not None),
        "eligible_windows": sum(1 for w in windows if w.get("decision_eligible") is True),
        "signals": len(signals),
        "eligible_signals": sum(1 for s in signals if s.get("decision_eligible") is True),
        "audit_only_signals": sum(1 for s in signals if s.get("disposition") == "AUDIT_ONLY"),
        "orders": len(orders),
        "trades": len(trades),
        "clean_trades": sum(1 for t in trades if t.get("quality_cohort") == "CLEAN"),
        "contaminated_trades": sum(
            1 for t in trades if t.get("quality_cohort") == "CONTAMINATED"
        ),
        "incidents": len(incidents),
        "shutdown": proj.get("shutdown") or {},
    }


def _classify_divergence(left: Dict[str, Any], right: Dict[str, Any]) -> List[Dict[str, Any]]:
    diffs: List[Dict[str, Any]] = []
    l_wins = left.get("windows") or []
    r_wins = right.get("windows") or []
    if len(l_wins) != len(r_wins):
        diffs.append(
            {
                "section": "windows",
                "classification": "WARMUP_SILENT_DROP",
                "detail": {"left_count": len(l_wins), "right_count": len(r_wins)},
            }
        )
    for idx in range(min(len(l_wins), len(r_wins))):
        lw = l_wins[idx]
        rw = r_wins[idx]
        if lw == rw:
            continue
        code = "ORDERING_EPOCH_SUSPECT"
        if (
            lw.get("connection_epoch") == rw.get("connection_epoch")
            and lw.get("status") != rw.get("status")
        ):
            code = "QUALITY_READ_FROM_GLOBAL_STATE"
        elif bool(lw.get("gap")) != bool(rw.get("gap")):
            code = "GAP_NOT_PROPAGATED"
        diffs.append(
            {
                "section": "windows",
                "index": idx,
                "classification": code,
                "left": lw,
                "right": rw,
            }
        )

    for section, default_code in (
        ("signals", "PROJECTION_DIVERGENCE"),
        ("orders", "INELIGIBLE_ORDER"),
        ("trades", "CONTAMINATED_TRADE_CLEAN"),
        ("incidents", "GAP_NOT_PROPAGATED"),
        ("shutdown", "PROJECTION_DIVERGENCE"),
    ):
        lv = left.get(section)
        rv = right.get(section)
        if lv != rv:
            diffs.append(
                {
                    "section": section,
                    "classification": default_code,
                    "left": lv,
                    "right": rv,
                }
            )
    if left.get("fixture") != right.get("fixture"):
        diffs.append(
            {
                "section": "fixture",
                "classification": "FIXTURE_MISMATCH",
                "left": left.get("fixture"),
                "right": right.get("fixture"),
            }
        )
    return diffs


def compare_projections(left_payload: Dict[str, Any], right_payload: Dict[str, Any]) -> Dict[str, Any]:
    sha_left = projection_sha256(left_payload)
    sha_right = projection_sha256(right_payload)
    identical = sha_left == sha_right
    diffs = [] if identical else _classify_divergence(left_payload, right_payload)
    classifications = sorted({d["classification"] for d in diffs if d.get("classification")})
    return {
        "schema": left_payload.get("projection_schema") or right_payload.get("projection_schema"),
        "identical": identical,
        "sha256_left": sha_left,
        "sha256_right": sha_right,
        "classifications": classifications,
        "diffs": diffs,
        "summary_left": _summarize(left_payload),
        "summary_right": _summarize(right_payload),
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Compara duas projeções canônicas de replay continuity-replay/v1."
    )
    parser.add_argument("--left", required=True, help="Caminho do replay_projection.json esquerdo (B1)")
    parser.add_argument("--right", required=True, help="Caminho do replay_projection.json direito (B2)")
    parser.add_argument("--out", default="", help="Caminho opcional do JSON de comparação")
    args = parser.parse_args(argv)

    left_path = Path(args.left)
    right_path = Path(args.right)
    left_payload = json.loads(left_path.read_text(encoding="utf-8"))
    right_payload = json.loads(right_path.read_text(encoding="utf-8"))

    report = compare_projections(left_payload, right_payload)
    report["left_path"] = str(left_path)
    report["right_path"] = str(right_path)

    rendered = json.dumps(report, indent=2, ensure_ascii=False, sort_keys=True)
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(rendered + "\n", encoding="utf-8")

    print(rendered)
    return 0 if report["identical"] else 1


if __name__ == "__main__":
    sys.exit(main())
