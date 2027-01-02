# scripts/diagnostics/replay_l2_decision_faithful.py
"""Entrypoint offline estritamente read-only para replay fiel de decisao L2 (F-10 / A3).

Le um evento realmente persistido (SQLite do ``EventStore`` em ``mode=ro`` ou
arquivo JSON/JSONL) e executa ``orderbook_core.l2_runtime.replay_l2_decision_faithful``
sem instanciar ``EnhancedMarketBot``, sem publicar sinais, sem chamar IA e sem
modificar o payload historico ou ativar flags.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any, Dict, Optional

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from orderbook_core.l2_runtime import replay_l2_decision_faithful


def _event_has_l2(event: Dict[str, Any]) -> bool:
    return isinstance(event.get("l2_microstructure"), dict) or isinstance(
        event.get("l2_experimental"), dict
    )


def load_persisted_event_readonly(
    source_path: str | Path,
    *,
    event_id: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Carrega um evento persistido sem escrita em disco (SQLite mode=ro ou JSON/JSONL)."""
    path = Path(source_path).resolve()
    if not path.is_file():
        raise FileNotFoundError(f"Arquivo persistido nao encontrado: {path}")

    suffix = path.suffix.lower()
    if suffix in (".db", ".sqlite", ".sqlite3"):
        uri = f"{path.as_uri()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True)
        try:
            cur = conn.execute(
                "SELECT payload FROM events ORDER BY timestamp_ms DESC, id DESC"
            )
            fallback_event: Optional[Dict[str, Any]] = None
            for (raw_payload,) in cur:
                try:
                    evt = json.loads(raw_payload)
                except Exception:
                    continue
                if not isinstance(evt, dict):
                    continue
                if event_id is not None:
                    if str(evt.get("event_id") or "") == str(event_id):
                        return evt
                    continue
                if _event_has_l2(evt):
                    return evt
                if fallback_event is None:
                    fallback_event = evt
            return None if event_id is not None else fallback_event
        finally:
            conn.close()

    if suffix == ".jsonl":
        last_match: Optional[Dict[str, Any]] = None
        fallback_evt: Optional[Dict[str, Any]] = None
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                evt = json.loads(line)
                if not isinstance(evt, dict):
                    continue
                if event_id is not None:
                    if str(evt.get("event_id") or "") == str(event_id):
                        last_match = evt
                else:
                    if _event_has_l2(evt):
                        last_match = evt
                    elif fallback_evt is None:
                        fallback_evt = evt
        return last_match if event_id is not None else (last_match or fallback_evt)

    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    if isinstance(data, dict):
        if event_id is not None and str(data.get("event_id") or "") != str(event_id):
            return None
        return data
    return None


def run_faithful_replay(
    source_path: str | Path,
    *,
    event_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Carrega evento persistido read-only e executa replay fiel sem efeitos colaterais."""
    event = load_persisted_event_readonly(source_path, event_id=event_id)
    return replay_l2_decision_faithful(event)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Replay fiel offline read-only de evento L2 persistido (F-10 / A3)."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--db", help="Caminho para banco SQLite do EventStore (aberto em mode=ro).")
    group.add_argument("--json", help="Caminho para arquivo JSON ou JSONL persistido.")
    parser.add_argument("--event-id", default=None, help="Filtra pelo event_id persistido.")
    args = parser.parse_args(argv)

    source = args.db if args.db else args.json
    result = run_faithful_replay(source, event_id=args.event_id)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0 if result.get("replay_status") == "OK" else 2


if __name__ == "__main__":
    raise SystemExit(main())
