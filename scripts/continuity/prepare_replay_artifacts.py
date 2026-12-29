#!/usr/bin/env python3
"""Prepara (stage + verifica) os artefatos externos dos replays A/B1/B2 (Fase 8: T18).

Contexto
--------
``tests/integration/test_continuity_replay_ab.py`` depende de quatro artefatos
externos que **não** são versionados no repositório:

* harness ``obs_runner.py``;
* captura A (live sem reconexão): ``backup_previous_observation/live/raw/messages.jsonl``;
* captura B (live com reconexão): ``live/raw/messages.jsonl``;
* metadados da reconexão B: ``live/metrics/reconnect_metadata.json``.

Sem esses arquivos o teste faz ``pytest.skip(... BLOQUEADO ...)``. Este script
existe para que um pipeline dedicado possa *obter* os artefatos de uma fonte
configurável, *validar presença e integridade antes do pytest* e *falhar com
mensagem clara* quando eles são obrigatórios e estão ausentes.

O que este script NÃO faz
-------------------------
* Não gera, sintetiza ou "simula" capturas históricas. Os números esperados no
  teste A/B (janelas, IDs, lacuna de 2308 ms, etc.) só existem na fixture
  original de 2026-12-12.
* Não aceita artefatos sem ``sha256`` pinado em manifesto: integridade é
  obrigatória, não opcional.
* Não grava nada dentro do repositório por padrão (``--workdir`` cai em
  ``tempfile.mkdtemp()``).

Fonte suportada (``--source`` / ``CONTINUITY_REPLAY_SOURCE``)
-------------------------------------------------------------
* diretório local com os artefatos nas posições relativas acima;
* arquivo local ``.zip``/``.tar``/``.tar.gz``/``.tgz`` contendo esses caminhos;
* URL ``https://`` de um arquivo compactado (mesmas extensões). O download é
  verificado linha a linha? Não: é verificado por ``sha256``/``size`` do
  manifesto antes de qualquer uso; falha de hash aborta com código 3.

Manifesto (``--manifest`` / ``CONTINUITY_REPLAY_MANIFEST``, arquivo ou URL)::

    {
      "schema": "continuity-replay-manifest/v1",
      "fixture": "OBS_RECONNECT_20261212",
      "artifacts": {
        "harness":   {"path": "harness/obs_runner.py", "sha256": "<hex>", "size": 12345},
        "capture_a": {"path": "backup_previous_observation/live/raw/messages.jsonl",
                      "sha256": "<hex>", "min_lines": 1000},
        "capture_b": {"path": "live/raw/messages.jsonl", "sha256": "<hex>"},
        "meta_b":    {"path": "live/metrics/reconnect_metadata.json", "sha256": "<hex>"}
      }
    }

``path`` e ``size``/``min_lines`` são opcionais (path tem default acima). O
manifesto deve ser produzido **uma única vez** a partir do arquivo histórico
arquivado (``--write-manifest``) e então fixado (commit ou secret de
configuração), nunca recalculado no CI a partir do próprio download — isso
anularia a verificação de proveniência.

Códigos de saída
----------------
* 0  artefatos presentes e íntegros;
* 2  ausentes / fonte não configurada (requisito obrigatório não atendido);
* 3  falha de integridade (hash, tamanho, estrutura JSONL/JSON, manifesto);
* 4  erro de uso (argumentos inválidos).

Uso típico em CI::

    python scripts/continuity/prepare_replay_artifacts.py \
        --source "$CONTINUITY_REPLAY_SOURCE" \
        --manifest "$CONTINUITY_REPLAY_MANIFEST" \
        --print-env shell > /tmp/continuity_env.sh
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shlex
import shutil
import sys
import tarfile
import tempfile
import urllib.parse
import urllib.request
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Sequence

MANIFEST_SCHEMA = "continuity-replay-manifest/v1"

EXIT_OK = 0
EXIT_MISSING = 2
EXIT_INTEGRITY = 3
EXIT_USAGE = 4

DEFAULT_RELATIVE_PATHS: Dict[str, str] = {
    "harness": "harness/obs_runner.py",
    "capture_a": "backup_previous_observation/live/raw/messages.jsonl",
    "capture_b": "live/raw/messages.jsonl",
    "meta_b": "live/metrics/reconnect_metadata.json",
}

ENV_VAR_BY_ARTIFACT: Dict[str, str] = {
    "harness": "CONTINUITY_REPLAY_HARNESS",
    "capture_a": "CONTINUITY_REPLAY_CAPTURE_A",
    "capture_b": "CONTINUITY_REPLAY_CAPTURE_B",
    "meta_b": "CONTINUITY_REPLAY_META_B",
}

ARTIFACT_LABELS: Dict[str, str] = {
    "harness": "harness obs_runner.py",
    "capture_a": "captura A (live sem reconexao)",
    "capture_b": "captura B (live com reconexao)",
    "meta_b": "metadados de reconexao B",
}

ARCHIVE_SUFFIXES = (".tar.gz", ".tgz", ".tar", ".zip")


class ArtifactError(Exception):
    """Falha de presença/integridade dos artefatos (código de saída próprio)."""

    exit_code = EXIT_INTEGRITY


class MissingArtifactError(ArtifactError):
    """Artefato obrigatório ausente ou fonte não configurada."""

    exit_code = EXIT_MISSING


class UsageError(Exception):
    """Argumentos/configuração inválidos."""

    exit_code = EXIT_USAGE


@dataclass
class ArtifactCheck:
    """Resultado da verificação de um artefato individual."""

    name: str
    path: Path
    sha256: str
    size: int
    extra: Dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "path": str(self.path),
            "sha256": self.sha256,
            "size": self.size,
        }
        payload.update(self.extra)
        return payload


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    """SHA-256 em streaming (não carrega capturas inteiras em memória)."""

    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _is_url(value: str) -> bool:
    parsed = urllib.parse.urlparse(value)
    return parsed.scheme in {"http", "https"}


def _looks_like_archive(value: str) -> bool:
    lowered = value.lower()
    return lowered.endswith(ARCHIVE_SUFFIXES)


def _download(url: str, dest_dir: Path) -> Path:
    """Baixa ``url`` para ``dest_dir`` sem seguir esquemas inesperados."""

    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in {"http", "https"}:
        raise UsageError(f"esquema nao suportado em --source: {parsed.scheme!r}")

    filename = Path(urllib.parse.unquote(parsed.path)).name or "artifacts.download"
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / filename
    request = urllib.request.Request(url, headers={"User-Agent": "continuity-replay-artifacts/1"})
    try:
        with urllib.request.urlopen(request, timeout=120) as response:  # noqa: S310 (esquema validado)
            with dest.open("wb") as out:
                shutil.copyfileobj(response, out)
    except Exception as exc:  # urllib raises a wide family of exceptions
        raise MissingArtifactError(
            f"BLOQUEADO: falha ao baixar {url!r}: {exc}. Verifique a fonte configurada "
            "em CONTINUITY_REPLAY_SOURCE (arquivo morto acessível) e a rede do runner."
        ) from exc
    return dest


def _safe_extract(archive: Path, dest_dir: Path) -> None:
    """Extrai ``archive`` recusando membros que escapam de ``dest_dir``."""

    dest_dir.mkdir(parents=True, exist_ok=True)
    resolved_dest = dest_dir.resolve()
    lowered = archive.name.lower()

    if lowered.endswith(".zip"):
        with zipfile.ZipFile(archive) as zf:
            for member in zf.namelist():
                target = (dest_dir / member).resolve()
                if target != resolved_dest and resolved_dest not in target.parents:
                    raise ArtifactError(f"BLOQUEADO: membro suspeito no zip: {member!r}")
            zf.extractall(dest_dir)
        return

    if lowered.endswith(ARCHIVE_SUFFIXES):
        with tarfile.open(archive) as tf:
            for tar_entry in tf.getmembers():
                target = (dest_dir / tar_entry.name).resolve()
                if target != resolved_dest and resolved_dest not in target.parents:
                    raise ArtifactError(f"BLOQUEADO: membro suspeito no tar: {tar_entry.name!r}")
                if tar_entry.isdev() or tar_entry.issym() or tar_entry.islnk():
                    raise ArtifactError(
                        f"BLOQUEADO: tar contem link/dispositivo nao permitido: {tar_entry.name!r}"
                    )
            try:
                tf.extractall(dest_dir, filter="data")
            except TypeError:  # Python < 3.11.4 nao aceita 'filter'
                tf.extractall(dest_dir)
        return

    raise UsageError(f"formato de arquivo nao suportado: {archive.name!r}")


def stage_source(source: str, workdir: Optional[Path]) -> Path:
    """Materializa ``source`` em um diretório local e devolve a raiz dos artefatos."""

    if _is_url(source):
        if not _looks_like_archive(source):
            raise UsageError(
                "BLOQUEADO: --source remoto deve apontar para um arquivo .zip/.tar/.tar.gz/.tgz "
                f"(recebido {source!r}). Apontar para uma pagina/API nao e suportado."
            )
        base = workdir or Path(tempfile.mkdtemp(prefix="continuity_artifacts_"))
        downloaded = _download(source, base / "download")
        extracted = base / "artifacts"
        _safe_extract(downloaded, extracted)
        return _maybe_descend(extracted, tuple(DEFAULT_RELATIVE_PATHS.values()))

    path = Path(source).expanduser()
    if path.is_dir():
        return path
    if path.is_file():
        if not _looks_like_archive(path.name):
            raise UsageError(
                f"BLOQUEADO: --source aponta para arquivo nao compactado ({path}). "
                "Use um diretorio ou um .zip/.tar/.tar.gz/.tgz."
            )
        base = workdir or Path(tempfile.mkdtemp(prefix="continuity_artifacts_"))
        extracted = base / "artifacts"
        _safe_extract(path, extracted)
        return _maybe_descend(extracted, tuple(DEFAULT_RELATIVE_PATHS.values()))

    raise MissingArtifactError(
        f"BLOQUEADO: fonte de artefatos inexistente: {path}. Configure "
        "CONTINUITY_REPLAY_SOURCE (diretorio, arquivo compactado ou URL https) apontando "
        "para o arquivo morto da observacao de 2026-12-12."
    )


def _maybe_descend(root: Path, relative_paths: Sequence[str]) -> Path:
    """Desce um nivel quando o arquivo compactado tem um diretorio raiz unico."""

    if all((root / rel).is_file() for rel in relative_paths):
        return root
    children = (
        [child for child in sorted(root.iterdir()) if child.is_dir()] if root.is_dir() else []
    )
    matching = [
        child for child in children if all((child / rel).is_file() for rel in relative_paths)
    ]
    if len(matching) == 1:
        return matching[0]
    return root


def _read_manifest_document(location: str, workdir: Optional[Path]) -> Dict[str, Any]:
    if _is_url(location):
        base = workdir or Path(tempfile.mkdtemp(prefix="continuity_manifest_"))
        downloaded = _download(location, base)
        try:
            return json.loads(downloaded.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ArtifactError(f"manifesto invalido (JSON) em {location!r}: {exc}") from exc

    path = Path(location).expanduser()
    if not path.is_file():
        raise MissingArtifactError(
            f"BLOQUEADO: manifesto de artefatos ausente em {path}. Defina "
            "CONTINUITY_REPLAY_MANIFEST (arquivo ou URL https) com os sha256 do arquivo "
            "historico; sem manifesto nao ha verificacao de integridade."
        )
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ArtifactError(f"manifesto invalido (JSON) em {path}: {exc}") from exc


def load_manifest(location: str, workdir: Optional[Path] = None) -> Dict[str, Any]:
    """Carrega e valida o esquema do manifesto, devolvendo entradas normalizadas."""

    document = _read_manifest_document(location, workdir)
    if not isinstance(document, dict):
        raise ArtifactError("manifesto invalido: raiz deve ser um objeto JSON")
    schema = document.get("schema")
    if schema != MANIFEST_SCHEMA:
        raise ArtifactError(
            f"manifesto invalido: schema esperado {MANIFEST_SCHEMA!r}, recebido {schema!r}"
        )
    raw_artifacts = document.get("artifacts")
    if not isinstance(raw_artifacts, dict) or not raw_artifacts:
        raise ArtifactError("manifesto invalido: campo 'artifacts' vazio ou ausente")

    unknown = sorted(set(raw_artifacts) - set(DEFAULT_RELATIVE_PATHS))
    if unknown:
        raise ArtifactError(f"manifesto invalido: artefatos desconhecidos: {unknown}")
    missing = sorted(set(DEFAULT_RELATIVE_PATHS) - set(raw_artifacts))
    if missing:
        raise ArtifactError(
            "manifesto invalido: artefatos obrigatorios ausentes: "
            f"{missing} (esperado: {sorted(DEFAULT_RELATIVE_PATHS)})"
        )

    normalized: Dict[str, Dict[str, Any]] = {}
    for name, entry in raw_artifacts.items():
        if not isinstance(entry, dict):
            raise ArtifactError(f"manifesto invalido: entrada {name!r} deve ser objeto")
        digest = str(entry.get("sha256", "")).strip().lower()
        if len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest):
            raise ArtifactError(
                f"manifesto invalido: {name!r} exige 'sha256' hexadecimal de 64 caracteres"
            )
        relative = str(entry.get("path") or DEFAULT_RELATIVE_PATHS[name])
        if Path(relative).is_absolute() or ".." in Path(relative).parts:
            raise ArtifactError(
                f"manifesto invalido: {name!r} usa caminho absoluto ou com '..' ({relative!r}); "
                "caminhos devem ser relativos a raiz dos artefatos"
            )
        size = entry.get("size")
        if size is not None:
            try:
                size = int(size)
            except (TypeError, ValueError) as exc:
                raise ArtifactError(f"manifesto invalido: {name!r} 'size' nao inteiro") from exc
            if size < 0:
                raise ArtifactError(f"manifesto invalido: {name!r} 'size' negativo")
        min_lines = entry.get("min_lines")
        if min_lines is not None:
            try:
                min_lines = int(min_lines)
            except (TypeError, ValueError) as exc:
                raise ArtifactError(
                    f"manifesto invalido: {name!r} 'min_lines' nao inteiro"
                ) from exc
        normalized[name] = {
            "path": relative,
            "sha256": digest,
            "size": size,
            "min_lines": min_lines,
        }

    return {
        "schema": schema,
        "fixture": document.get("fixture"),
        "artifacts": normalized,
        "raw": document,
    }


def resolve_artifact_paths(root: Path, manifest: Mapping[str, Any]) -> Dict[str, Path]:
    """Mapeia nome lógico -> caminho absoluto, preservando overrides do manifesto."""

    resolved: Dict[str, Path] = {}
    for name, entry in manifest["artifacts"].items():
        resolved[name] = root / str(entry["path"])
    return resolved


def missing_artifacts(paths: Mapping[str, Path]) -> list[str]:
    return [name for name, path in paths.items() if not path.is_file()]


def _verify_jsonl(path: Path, name: str, min_lines: Optional[int]) -> Dict[str, Any]:
    """Checagem estrutural mínima: primeira/última linha parseáveis + contagem."""

    text = path.read_text(encoding="utf-8", errors="replace")
    lines = [line for line in text.splitlines() if line.strip()]
    if not lines:
        raise ArtifactError(f"integridade: {name} ({path}) esta vazio")
    for label, line in (("primeira", lines[0]), ("ultima", lines[-1])):
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ArtifactError(
                f"integridade: {name} ({path}) tem a {label} linha invalida como JSON: {exc}"
            ) from exc
        if not isinstance(parsed, dict):
            raise ArtifactError(
                f"integridade: {name} ({path}) {label} linha nao e objeto JSON "
                f"(encontrado {type(parsed).__name__})"
            )
    if min_lines is not None and len(lines) < min_lines:
        raise ArtifactError(
            f"integridade: {name} ({path}) tem {len(lines)} linhas, abaixo do minimo "
            f"declarado no manifesto ({min_lines})"
        )
    return {"lines": len(lines), "ends_with_newline": text.endswith("\n")}


def _verify_metadata_json(path: Path, name: str) -> Dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ArtifactError(f"integridade: {name} ({path}) nao e JSON valido: {exc}") from exc
    if not isinstance(payload, dict) or not payload:
        raise ArtifactError(
            f"integridade: {name} ({path}) deve ser objeto JSON nao vazio "
            "(metadados de reconexao da captura B)"
        )
    return {"keys": sorted(payload)[:8]}


def verify_artifacts(
    paths: Mapping[str, Path],
    manifest: Mapping[str, Any],
    *,
    check_structure: bool = True,
) -> Dict[str, ArtifactCheck]:
    """Verifica presença, sha256, tamanho e (opcionalmente) estrutura."""

    absent = missing_artifacts(paths)
    if absent:
        details = "; ".join(
            f"{ARTIFACT_LABELS[name]} -> {paths[name]} (defina {ENV_VAR_BY_ARTIFACT[name]})"
            for name in absent
        )
        raise MissingArtifactError(
            f"BLOQUEADO: artefatos obrigatorios ausentes: {', '.join(absent)}. Detalhes: {details}"
        )

    checks: Dict[str, ArtifactCheck] = {}
    for name, path in paths.items():
        entry = manifest["artifacts"][name]
        size = path.stat().st_size
        expected_size = entry.get("size")
        if expected_size is not None and size != expected_size:
            raise ArtifactError(
                f"integridade: {name} ({path}) tem {size} bytes, manifesto declara {expected_size}"
            )
        digest = sha256_file(path)
        if digest != entry["sha256"]:
            raise ArtifactError(
                f"integridade: sha256 de {name} ({path}) diverge do manifesto "
                f"(calculado {digest}, esperado {entry['sha256']}). Os artefatos nao sao a "
                "fixture historica esperada; nao continue: recalibrar assercoes e proibido."
            )
        extra: Dict[str, Any] = {}
        if check_structure:
            if name in {"capture_a", "capture_b"}:
                extra.update(_verify_jsonl(path, name, entry.get("min_lines")))
            elif name == "meta_b":
                extra.update(_verify_metadata_json(path, name))
        checks[name] = ArtifactCheck(name=name, path=path, sha256=digest, size=size, extra=extra)
    return checks


def build_env_map(checks: Mapping[str, ArtifactCheck]) -> Dict[str, str]:
    """Variáveis ``CONTINUITY_*`` que o teste A/B consome.

    ``CONTINUITY_OBS_ROOT`` só é emitido quando todos os artefatos estão sob uma
    mesma raiz que respeita o layout padrão; caso o manifesto use caminhos
    customizados, apenas os overrides individuais são exportados (o teste aceita
    ambos).
    """

    candidates: set[Path] = set()
    for name, check in checks.items():
        relative = Path(DEFAULT_RELATIVE_PATHS[name]).parts
        parts = check.path.parts
        if len(parts) >= len(relative) and parts[-len(relative) :] == relative:
            candidates.add(Path(*parts[: -len(relative)]))

    env: Dict[str, str] = {}
    if len(candidates) == 1:
        env["CONTINUITY_OBS_ROOT"] = str(candidates.pop())
    for name, check in checks.items():
        env[ENV_VAR_BY_ARTIFACT[name]] = str(check.path)
    return env


def write_manifest_from_paths(paths: Mapping[str, Path], destination: Path) -> Dict[str, Any]:
    """Gera manifesto a partir de artefatos já localizados (uso único, manual).

    O manifesto produzido aqui deve ser tratado como *pin de proveniência*:
    gere-o a partir do arquivo morto original e depois apenas verifique.
    """

    artifacts: Dict[str, Any] = {}
    for name, path in paths.items():
        if not path.is_file():
            raise MissingArtifactError(
                f"BLOQUEADO: nao e possivel gerar manifesto: falta {name} ({path})"
            )
        entry: Dict[str, Any] = {
            # Caminho relativo ao obs root: manifesto portavel, sem path de maquina pessoal.
            "path": DEFAULT_RELATIVE_PATHS[name],
            "sha256": sha256_file(path),
            "size": path.stat().st_size,
        }
        if name in {"capture_a", "capture_b"}:
            text = path.read_text(encoding="utf-8", errors="replace")
            entry["min_lines"] = sum(1 for line in text.splitlines() if line.strip())
        artifacts[name] = entry
    document = {
        "schema": MANIFEST_SCHEMA,
        "fixture": "OBS_RECONNECT_20261212",
        "artifacts": artifacts,
    }
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return document


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Stage + verificacao de integridade dos artefatos externos dos replays A/B. "
            "Falha com codigo 2 quando ausentes e 3 quando corrompidos."
        )
    )
    parser.add_argument(
        "--source",
        default=os.environ.get("CONTINUITY_REPLAY_SOURCE", "").strip(),
        help="diretorio, arquivo .zip/.tar(.gz) ou URL https do arquivo morto "
        "(default: $CONTINUITY_REPLAY_SOURCE)",
    )
    parser.add_argument(
        "--manifest",
        default=os.environ.get("CONTINUITY_REPLAY_MANIFEST", "").strip(),
        help="manifesto JSON com sha256 (arquivo ou URL https); default: "
        "$CONTINUITY_REPLAY_MANIFEST",
    )
    parser.add_argument(
        "--obs-root",
        default="",
        help="verifica artefatos ja posicionados neste diretorio (ignora --source)",
    )
    parser.add_argument(
        "--workdir",
        default=os.environ.get("CONTINUITY_REPLAY_WORKDIR", "").strip(),
        help="diretorio de extracao/download (default: tempfile.mkdtemp)",
    )
    parser.add_argument("--fixture", default="", help="fixture esperada (checagem do manifesto)")
    parser.add_argument(
        "--print-env",
        choices=("none", "shell", "json"),
        default="none",
        help="imprime as variaveis CONTINUITY_* para uso pelo pytest",
    )
    parser.add_argument(
        "--report",
        default="",
        help="grava o relatorio JSON da verificacao no caminho indicado",
    )
    parser.add_argument(
        "--write-manifest",
        default="",
        help="(manual) gera manifesto a partir dos artefatos encontrados e sai",
    )
    parser.add_argument(
        "--no-structure-check",
        action="store_true",
        help="verifica apenas sha256/tamanho (nao recomendado)",
    )
    return parser


def run(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        workdir = Path(args.workdir).expanduser() if args.workdir else None

        if args.obs_root:
            root = Path(args.obs_root).expanduser()
            if not root.is_dir():
                raise MissingArtifactError(
                    f"BLOQUEADO: --obs-root inexistente: {root}. Nao assuma caminhos temporarios "
                    "de maquina local; monte/baixe o arquivo morto no runner."
                )
        elif args.source:
            root = stage_source(args.source, workdir)
        else:
            raise MissingArtifactError(
                "BLOQUEADO: nenhuma fonte de artefatos configurada. Defina "
                "CONTINUITY_REPLAY_SOURCE (diretorio, .zip/.tar.gz ou URL https do arquivo morto "
                "da observacao de 2026-12-12) ou CONTINUITY_OBS_ROOT para um path montado. "
                "Sem artefatos os testes A/B ficam BLOQUEADOS e o job de replay nao pode rodar."
            )

        default_paths = {name: root / rel for name, rel in DEFAULT_RELATIVE_PATHS.items()}

        if args.write_manifest:
            document = write_manifest_from_paths(default_paths, Path(args.write_manifest))
            print(
                json.dumps(
                    {
                        "status": "MANIFEST_WRITTEN",
                        "manifest": str(Path(args.write_manifest)),
                        "artifacts": {
                            name: {"sha256": entry["sha256"], "size": entry["size"]}
                            for name, entry in document["artifacts"].items()
                        },
                    },
                    indent=2,
                )
            )
            return EXIT_OK

        if not args.manifest:
            raise MissingArtifactError(
                "BLOQUEADO: manifesto ausente. Defina --manifest/CONTINUITY_REPLAY_MANIFEST com "
                "os sha256 pinados do arquivo historico; verificacao de integridade e obrigatoria."
            )

        manifest = load_manifest(args.manifest, workdir)
        if args.fixture and manifest.get("fixture") != args.fixture:
            raise ArtifactError(
                f"manifesto refere fixture {manifest.get('fixture')!r}, esperado {args.fixture!r}"
            )

        paths = resolve_artifact_paths(root, manifest)
        checks = verify_artifacts(paths, manifest, check_structure=not args.no_structure_check)
        env_map = build_env_map(checks)

        report = {
            "status": "OK",
            "fixture": manifest.get("fixture"),
            "root": str(root),
            "manifest": args.manifest,
            "artifacts": {name: check.as_dict() for name, check in checks.items()},
            "env": env_map,
        }
        if args.report:
            destination = Path(args.report)
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(
                json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )

        if args.print_env == "json":
            print(json.dumps(env_map, indent=2, sort_keys=True))
        elif args.print_env == "shell":
            for key in sorted(env_map):
                print(f"export {key}={shlex.quote(env_map[key])}")
        else:
            print(json.dumps(report, indent=2, sort_keys=True))
        return EXIT_OK

    except UsageError as exc:
        print(f"ERRO DE USO: {exc}", file=sys.stderr)
        return exc.exit_code
    except ArtifactError as exc:
        print(str(exc), file=sys.stderr)
        return exc.exit_code


def main() -> int:
    return run(sys.argv[1:])


if __name__ == "__main__":  # pragma: no cover - entrada de CLI
    raise SystemExit(main())
