#!/usr/bin/env python3
"""Verifica o resultado JUnit dos replays A/B e falha quando houve skip.

Motivo
------
``tests/integration/test_continuity_replay_ab.py`` protege a fixture histórica
com ``pytest.skip("BLOQUEADO: ...")`` quando os artefatos externos não estão
presentes. Isso é correto para a suíte geral (o repositório não versiona as
capturas), mas um job dedicado de replay que apenas chama ``pytest`` passaria
"verde" com tudo BLOQUEADO — um falso positivo.

Este verificador fecha essa lacuna: lê o ``--junitxml`` do job de replay e
exige que os testes A/B tenham realmente executado (0 skips, 0 falhas) antes de
considerar o pipeline aprovado.

Códigos de saída
----------------
* 0  contrato atendido;
* 3  contrato violado (skip, falha, erro ou contagem insuficiente);
* 4  uso inválido (arquivo ausente/ilegível).
"""

from __future__ import annotations

import argparse
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Dict, Optional, Sequence

EXIT_OK = 0
EXIT_VIOLATION = 3
EXIT_USAGE = 4


def parse_junit(path: Path) -> Dict[str, int]:
    """Agrega contagens de um relatório JUnit XML do pytest."""

    try:
        tree = ET.parse(path)
    except (OSError, ET.ParseError) as exc:
        raise ValueError(f"nao foi possivel ler o JUnit XML {path}: {exc}") from exc

    status_by_tag = {"failure": "failures", "error": "errors", "skipped": "skipped"}
    counts = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0, "passed": 0}
    for case in tree.iter("testcase"):
        counts["tests"] += 1
        status = "passed"
        for child in case:
            mapped = status_by_tag.get(child.tag.lower())
            if mapped is not None:
                status = mapped
                break
        counts[status] += 1
    return counts


def evaluate(
    counts: Dict[str, int],
    *,
    min_passed: int,
    max_skipped: int,
    max_failed: int,
    expect_total: Optional[int],
) -> list[str]:
    """Retorna a lista de violações (vazia quando o contrato é atendido)."""

    problems: list[str] = []
    if expect_total is not None and counts["tests"] != expect_total:
        problems.append(
            f"esperado {expect_total} teste(s) no relatorio, encontrado {counts['tests']}"
        )
    if counts["skipped"] > max_skipped:
        problems.append(
            f"{counts['skipped']} teste(s) pulado(s) (maximo permitido: {max_skipped}). "
            "Skip significa BLOQUEADO: os artefatos de replay nao chegaram ao pytest — "
            "o job nao pode ser considerado aprovado."
        )
    failed = counts["failures"] + counts["errors"]
    if failed > max_failed:
        problems.append(f"{failed} teste(s) com falha/erro (maximo permitido: {max_failed})")
    if counts["passed"] < min_passed:
        problems.append(f"{counts['passed']} teste(s) aprovado(s), minimo exigido {min_passed}")
    return problems


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Falha o job de replay quando os testes A/B foram pulados ou falharam."
    )
    parser.add_argument("junit", help="caminho do JUnit XML gerado pelo pytest")
    parser.add_argument("--min-passed", type=int, default=2)
    parser.add_argument("--max-skipped", type=int, default=0)
    parser.add_argument("--max-failed", type=int, default=0)
    parser.add_argument(
        "--expect-total",
        type=int,
        default=None,
        help="numero exato de testes esperado (opcional)",
    )
    return parser


def run(argv: Optional[Sequence[str]] = None) -> int:
    args = _build_parser().parse_args(argv)
    path = Path(args.junit)
    if not path.is_file():
        print(
            f"ERRO DE USO: relatorio JUnit ausente em {path}. O pytest de replay nao executou.",
            file=sys.stderr,
        )
        return EXIT_USAGE

    try:
        counts = parse_junit(path)
    except ValueError as exc:
        print(f"ERRO DE USO: {exc}", file=sys.stderr)
        return EXIT_USAGE

    summary = (
        f"tests={counts['tests']} passed={counts['passed']} skipped={counts['skipped']} "
        f"failures={counts['failures']} errors={counts['errors']}"
    )
    problems = evaluate(
        counts,
        min_passed=args.min_passed,
        max_skipped=args.max_skipped,
        max_failed=args.max_failed,
        expect_total=args.expect_total,
    )
    if problems:
        print(f"REPLAY NAO COMPROVADO ({summary})", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return EXIT_VIOLATION

    print(f"REPLAY COMPROVADO ({summary})")
    return EXIT_OK


def main() -> int:
    return run(sys.argv[1:])


if __name__ == "__main__":  # pragma: no cover - entrada de CLI
    raise SystemExit(main())
