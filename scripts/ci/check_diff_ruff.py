#!/usr/bin/env python3
"""
check_diff_ruff.py - Gate incremental do Ruff para CI.

Verifica apenas as linhas adicionadas ou modificadas em relacao a uma base git.
Impede a introducao de novas violacoes sem bloquear o build pelas violacoes
legadas pre-existentes no repositorio. As regras de lint sao herdadas de
pyproject.toml, salvo quando --select/--ignore sao informados explicitamente.

Estados de saida:
  PASS             rc=0  auditoria valida, sem diagnosticos.
  PASS_INCREMENTAL rc=0  somente diagnosticos em linhas legadas.
  NOT_APPLICABLE   rc=0  escopo Git verificado, sem arquivos Python aplicaveis.
  FAIL             rc=1  violacoes validas em linhas modificadas.
  ERROR            rc=2  falha operacional, resultado invalido ou escopo
                         inconsistente; nunca e aprovacao silenciosa.

A raiz do repositorio e derivada da localizacao deste script e validada com
`git rev-parse --show-toplevel`; o diretorio do chamador precisa pertencer ao
mesmo worktree. Subprocessos Git e Ruff recebem cwd explicito e UTF-8.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Dict, List, Optional, Set

GIT_TIMEOUT_S = 60
RUFF_TIMEOUT_S = 300

FILE_RE = re.compile(r"^\+\+\+ b/(.+)$")
HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")


class GateError(Exception):
    """Erro operacional ou de interpretacao que resulta em ERROR (rc=2)."""


def _norm_key(path: Path) -> str:
    """Chave normalizada para comparacao de caminhos, respeitando o SO."""
    resolved = str(path.resolve())
    if os.name == "nt":
        return os.path.normcase(resolved)
    return resolved


def _run(cmd: List[str], cwd: Path, timeout: int) -> subprocess.CompletedProcess:
    """Executa subprocesso com cwd e UTF-8 explicitos, sem shell."""
    try:
        result = subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            encoding="utf-8",
            errors="strict",
            timeout=timeout,
            check=False,
        )
    except FileNotFoundError as exc:
        raise GateError(f"Executavel nao encontrado: {cmd[0]}") from exc
    except subprocess.TimeoutExpired as exc:
        raise GateError(f"Timeout de {timeout}s ao executar: {cmd[0]}") from exc
    except UnicodeDecodeError as exc:
        raise GateError(f"Saida de {cmd[0]} nao e UTF-8 valido") from exc
    except OSError as exc:
        raise GateError(f"Erro ao executar {cmd[0]}: {exc}") from exc
    if result.stdout is None:
        raise GateError(f"stdout ausente ao executar: {cmd[0]}")
    return result


def _git_toplevel(cwd: Path) -> Path:
    result = _run(["git", "rev-parse", "--show-toplevel"], cwd=cwd, timeout=GIT_TIMEOUT_S)
    if result.returncode != 0:
        raise GateError(
            f"git rev-parse --show-toplevel falhou em {cwd}: {result.stderr.strip()}"
        )
    out = result.stdout.strip()
    if not out:
        raise GateError("git rev-parse --show-toplevel retornou vazio")
    return Path(out).resolve()


def _resolve_repo_root(script_path: Path, caller_cwd: Path) -> Path:
    """Determina e valida a raiz proprietaria do script e do chamador."""
    try:
        script_root = script_path.resolve().parents[2]
    except (IndexError, OSError) as exc:
        raise GateError("Nao foi possivel determinar a raiz do script") from exc
    script_top = _git_toplevel(script_root)
    if _norm_key(script_root) != _norm_key(script_top):
        raise GateError(
            f"Script fora da raiz Git esperada: script={script_root} toplevel={script_top}"
        )
    caller_top = _git_toplevel(caller_cwd)
    if _norm_key(caller_top) != _norm_key(script_top):
        raise GateError(
            "Worktree/repositorio incompativel com o script: "
            f"chamador={caller_top} script={script_top}"
        )
    return script_top


def _unquote_git_path(path: str) -> str:
    """Decodifica caminho entre aspas estilo C emitido pelo Git, sem perdas."""
    if not (path.startswith('"') and path.endswith('"') and len(path) >= 2):
        return path
    body = path[1:-1]
    out = bytearray()
    i = 0
    while i < len(body):
        ch = body[i]
        if ch != "\\":
            out.extend(ch.encode("utf-8"))
            i += 1
            continue
        i += 1
        if i >= len(body):
            raise GateError("Caminho Git com escape invalido")
        esc = body[i]
        i += 1
        if esc in "01234567":
            digits = esc
            while len(digits) < 3 and i < len(body) and body[i] in "01234567":
                digits += body[i]
                i += 1
            out.append(int(digits, 8))
        elif esc == "t":
            out.append(9)
        elif esc == "n":
            out.append(10)
        elif esc == "r":
            out.append(13)
        elif esc in ('"', "\\"):
            out.extend(esc.encode("ascii"))
        else:
            raise GateError(f"Escape Git nao suportado: \\{esc}")
    try:
        return out.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise GateError("Caminho Git nao e UTF-8 valido") from exc


def _parse_diff(diff_text: str) -> Dict[str, Set[int]]:
    """Mapeia caminho repo-relativo para linhas novas/alteradas (lado novo)."""
    modified_lines: Dict[str, Set[int]] = {}
    current_file = None
    for line in diff_text.splitlines():
        file_match = FILE_RE.match(line)
        if file_match:
            current_file = _unquote_git_path(file_match.group(1))
            modified_lines.setdefault(current_file, set())
            continue
        if current_file is None:
            continue
        hunk_match = HUNK_RE.match(line)
        if hunk_match:
            start = int(hunk_match.group(1))
            count = int(hunk_match.group(2) or 1)
            if count > 0:
                modified_lines[current_file].update(range(start, start + count))
    return modified_lines


def _git_diff(base: str, head: str, root: Path) -> str:
    if head == "HEAD" or not head:
        result = _run(["git", "-c", "core.quotePath=false", "diff", "-U0", base],
                      cwd=root, timeout=GIT_TIMEOUT_S)
        if result.returncode != 0:
            raise GateError(f"Falha ao executar git diff -U0 {base}: {result.stderr.strip()}")
        return result.stdout
    result = _run(["git", "-c", "core.quotePath=false", "diff", "-U0", f"{base}...{head}"],
                  cwd=root, timeout=GIT_TIMEOUT_S)
    if result.returncode == 0:
        return result.stdout
    first_err = result.stderr.strip()
    fallback = _run(["git", "-c", "core.quotePath=false", "diff", "-U0", base, head],
                    cwd=root, timeout=GIT_TIMEOUT_S)
    if fallback.returncode != 0:
        raise GateError(
            f"Falha ao executar git diff (three-dot: {first_err}; "
            f"two-dot: {fallback.stderr.strip()})"
        )
    print(f"INFO: fallback explicito de git diff three-dot para two-dot ({base} {head}).")
    return fallback.stdout


def _git_untracked(root: Path) -> List[str]:
    result = _run(
        ["git", "-c", "core.quotePath=false", "ls-files", "--others", "--exclude-standard", "-z"],
        cwd=root, timeout=GIT_TIMEOUT_S,
    )
    if result.returncode != 0:
        raise GateError(f"Falha ao executar git ls-files: {result.stderr.strip()}")
    return [p for p in result.stdout.split("\0") if p]


def _git_deleted(base: str, head: str, root: Path) -> Set[str]:
    ref = base if head == "HEAD" or not head else f"{base}...{head}"
    cmd = [
        "git", "-c", "core.quotePath=false", "diff", "--name-only",
        "--diff-filter=D", "-z", ref,
    ]
    result = _run(cmd, cwd=root, timeout=GIT_TIMEOUT_S)
    if result.returncode == 0:
        return {p for p in result.stdout.split("\0") if p}
    if ref == base:
        raise GateError(f"Falha ao verificar arquivos deletados: {result.stderr.strip()}")
    first_err = result.stderr.strip()
    fallback_cmd = [*cmd[:-1], base, head]
    fallback = _run(fallback_cmd, cwd=root, timeout=GIT_TIMEOUT_S)
    if fallback.returncode != 0:
        raise GateError(
            f"Falha ao verificar arquivos deletados (three-dot: {first_err}; "
            f"two-dot: {fallback.stderr.strip()})"
        )
    print("INFO: fallback explicito de git diff --name-only three-dot para two-dot.")
    return {p for p in fallback.stdout.split("\0") if p}


def _count_lines(path: Path) -> int:
    # Apenas contagem de linhas; nenhum identificador de mapeamento e derivado
    # deste conteudo, por isso errors="replace" nao afeta o mapeamento.
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        return len(fh.readlines())


def get_modified_lines(base: str, head: str = "HEAD", root: Optional[Path] = None) -> Dict[str, Set[int]]:
    """Retorna linhas adicionadas/modificadas por arquivo, na raiz validada."""
    if root is None:
        root = _resolve_repo_root(Path(__file__), Path.cwd())
    modified_lines = _parse_diff(_git_diff(base, head, root))
    if head == "HEAD" or not head:
        for rel in _git_untracked(root):
            if rel.endswith(".py"):
                path = root / rel
                if path.exists():
                    modified_lines[rel] = set(range(1, _count_lines(path) + 1))
    return modified_lines


def _resolve_ruff_bin(ruff_bin: str) -> List[str]:
    if ruff_bin == "ruff":
        resolved = shutil.which("ruff")
        return [resolved] if resolved else [sys.executable, "-m", "ruff"]
    return [ruff_bin]


def _ruff_cmd(base_cmd: List[str], py_files: List[str], select: Optional[str],
              ignore: Optional[str], show_files: bool = False) -> List[str]:
    cmd = [*base_cmd, "check", "--show-files" if show_files else "--output-format=json"]
    if select:
        cmd.append(f"--select={select}")
    if ignore:
        cmd.append(f"--ignore={ignore}")
    cmd.extend(py_files)
    return cmd


def _confirm_scope(root: Path, py_files: List[str], base_cmd: List[str],
                   select: Optional[str], ignore: Optional[str]) -> None:
    """Confirma via `ruff check --show-files` que o escopo foi considerado."""
    result = _run(_ruff_cmd(base_cmd, py_files, select, ignore, show_files=True),
                  cwd=root, timeout=RUFF_TIMEOUT_S)
    if result.returncode != 0:
        raise GateError(
            f"Ruff --show-files falhou (rc={result.returncode}): {result.stderr.strip()[:500]}"
        )
    reported = set()
    for line in result.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        path = Path(line)
        if not path.is_absolute():
            path = root / path
        reported.add(_norm_key(path))
    expected = {_norm_key(root / rel) for rel in py_files}
    missing = sorted(expected - reported)
    extra = sorted(reported - expected)
    if missing or extra:
        raise GateError(
            f"Escopo Ruff divergente: MISSING={len(missing)} EXTRA={len(extra)}; "
            f"missing={missing[:5]} extra={extra[:5]}"
        )


def _build_path_map(py_files: List[str], root: Path) -> Dict[str, str]:
    mapping: Dict[str, str] = {}
    for rel in py_files:
        key = _norm_key(root / rel)
        previous = mapping.get(key)
        if previous is not None and previous != rel:
            raise GateError(f"Caminhos ambiguos apos normalizacao: {previous} e {rel}")
        mapping[key] = rel
    return mapping


def _map_diagnostic_path(filename: str, root: Path, mapping: Dict[str, str]) -> Optional[str]:
    """Mapeia caminho absoluto/relativo do Ruff para arquivo selecionado."""
    path = Path(filename)
    if not path.is_absolute():
        path = root / path
    try:
        resolved = path.resolve()
    except OSError:
        return None
    return mapping.get(_norm_key(resolved))


def _is_valid_diagnostic(item) -> bool:
    if not isinstance(item, dict):
        return False
    filename = item.get("filename")
    if not isinstance(filename, str) or not filename:
        return False
    location = item.get("location")
    if not isinstance(location, dict):
        return False
    row = location.get("row")
    if isinstance(row, bool) or not isinstance(row, int) or row <= 0:
        return False
    code = item.get("code")
    return isinstance(code, str) and bool(code)


def _print_counts(total_raw: int, new: int, legacy: int, unmapped: int,
                  invalid: int, other: int) -> None:
    print(
        f"TOTAL_RAW={total_raw} NEW_VIOLATIONS={new} LEGACY_VIOLATIONS={legacy} "
        f"UNMAPPED={unmapped} INVALID={invalid} OTHER={other}"
    )


def _audit(base: str, head: str, select: Optional[str], ignore: Optional[str],
           ruff_bin: str) -> int:
    root = _resolve_repo_root(Path(__file__), Path.cwd())
    modified_lines = get_modified_lines(base, head, root=root)

    candidates = [f for f in modified_lines if f.endswith(".py")]
    py_files: List[str] = []
    deleted = _git_deleted(base, head, root)
    deleted_files = sorted(f for f in deleted if f.endswith(".py"))
    for rel in candidates:
        if (root / rel).exists():
            py_files.append(rel)
        elif rel not in deleted:
            raise GateError(
                f"Arquivo Python modificado ausente e nao deletado no diff: {rel}"
            )

    if not py_files:
        print("ESTADO=NOT_APPLICABLE")
        print("Escopo Git verificado; nenhum arquivo Python aplicavel no diff.")
        if deleted_files:
            print(f"INFO: {len(deleted_files)} arquivo(s) Python deletado(s) ignorado(s).")
        _print_counts(0, 0, 0, 0, 0, 0)
        return 0

    base_cmd = _resolve_ruff_bin(ruff_bin)
    _confirm_scope(root, py_files, base_cmd, select, ignore)
    result = _run(_ruff_cmd(base_cmd, py_files, select, ignore), cwd=root,
                  timeout=RUFF_TIMEOUT_S)
    ruff_rc = result.returncode
    if ruff_rc not in (0, 1):
        raise GateError(
            f"Ruff retornou rc={ruff_rc} (somente 0 ou 1 sao normais): "
            f"{result.stderr.strip()[:500]}"
        )
    stdout = result.stdout
    if stdout is None or not stdout.strip():
        raise GateError(f"Ruff rc={ruff_rc} com stdout vazio ou ausente")
    try:
        data = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise GateError(f"JSON invalido do Ruff: {exc}") from exc
    if not isinstance(data, list):
        raise GateError("JSON do Ruff nao e uma lista de diagnosticos")
    if ruff_rc == 1 and not data:
        raise GateError("Ruff rc=1 com JSON [] e inconsistente")
    if ruff_rc == 0 and data:
        raise GateError("Ruff rc=0 com diagnosticos e inconsistente")

    mapping = _build_path_map(py_files, root)
    new_violations: List[Dict] = []
    legacy_violations: List[Dict] = []
    unmapped: List[Dict] = []
    invalid: List = []
    other = 0
    for item in data:
        if not _is_valid_diagnostic(item):
            invalid.append(item)
            continue
        rel = _map_diagnostic_path(item["filename"], root, mapping)
        if rel is None:
            unmapped.append(item)
            continue
        row = item["location"]["row"]
        entry = {
            "file": rel,
            "line": row,
            "col": item["location"].get("column", 0),
            "code": item["code"],
            "message": item.get("message", ""),
        }
        if row in modified_lines.get(rel, set()):
            new_violations.append(entry)
        else:
            legacy_violations.append(entry)

    total_raw = len(data)
    _print_counts(total_raw, len(new_violations), len(legacy_violations),
                  len(unmapped), len(invalid), other)
    if total_raw != len(new_violations) + len(legacy_violations) + len(unmapped) + len(invalid) + other:
        raise GateError("Balanco de conservacao dos diagnosticos nao fecha")

    if invalid or unmapped:
        print("ESTADO=ERROR")
        print(
            f"Diagnosticos nao interpretaveis ou fora do escopo: "
            f"INVALID={len(invalid)} UNMAPPED={len(unmapped)}",
            file=sys.stderr,
        )
        return 2
    if new_violations:
        print("ESTADO=FAIL")
        print(f"FALHA: {len(new_violations)} nova(s) violacao(oes) do Ruff encontrada(s) no diff:")
        for v in new_violations:
            print(f"  {v['file']}:{v['line']}:{v['col']} [{v['code']}] {v['message']}")
        print(f"({len(legacy_violations)} violacoes pre-existentes em linhas intocadas foram ignoradas)")
        return 1
    if legacy_violations:
        print("ESTADO=PASS_INCREMENTAL")
        print(
            f"SUCESSO: Nenhuma nova violacao do Ruff nas "
            f"{sum(len(lines) for lines in modified_lines.values())} linha(s) alterada(s) "
            f"em {len(py_files)} arquivo(s) Python."
        )
        print(f"({len(legacy_violations)} violacoes pre-existentes em linhas intocadas foram ignoradas)")
        return 0
    print("ESTADO=PASS")
    print(f"Auditoria valida sem diagnosticos em {len(py_files)} arquivo(s) Python.")
    return 0


def run_ruff_incremental(
    base: str,
    head: str = "HEAD",
    select: Optional[str] = None,
    ignore: Optional[str] = None,
    ruff_bin: str = "ruff",
) -> int:
    """Executa o gate incremental; erros operacionais retornam 2, nunca PASS."""
    try:
        return _audit(base, head, select, ignore, ruff_bin)
    except GateError as exc:
        print("ESTADO=ERROR", file=sys.stderr)
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print("ESTADO=ERROR", file=sys.stderr)
        print(f"ERROR: falha inesperada {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


def main():
    parser = argparse.ArgumentParser(description="Verifica novas violacoes do Ruff nas linhas alteradas.")
    parser.add_argument("--base", default="origin/main", help="Commit ou branch base para o diff (padrao: origin/main)")
    parser.add_argument("--head", default="HEAD", help="Commit ou branch head (padrao: HEAD)")
    parser.add_argument(
        "--select",
        default=None,
        help="Regras selecionadas do Ruff (padrao: herdar pyproject.toml)",
    )
    parser.add_argument(
        "--ignore",
        default=None,
        help="Regras ignoradas do Ruff (padrao: herdar pyproject.toml)",
    )
    parser.add_argument("--ruff-bin", default="ruff", help="Caminho do binario do Ruff (padrao: ruff)")
    args = parser.parse_args()

    sys.exit(run_ruff_incremental(
        base=args.base,
        head=args.head,
        select=args.select,
        ignore=args.ignore,
        ruff_bin=args.ruff_bin,
    ))


if __name__ == "__main__":
    main()
