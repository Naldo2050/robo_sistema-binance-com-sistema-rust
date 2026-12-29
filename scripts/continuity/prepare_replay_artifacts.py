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
* Não gera, sintetiza ou "simula" capturas históricas.
* Não aceita artefatos sem ``sha256`` pinado em manifesto.
* Não grava nada dentro do repositório (``--workdir`` cai em ``tempfile.mkdtemp()``).
* Não garante autenticidade do manifesto por si só: baixar manifesto e pacote da
  mesma origem não prova nada. O pin do manifesto é ``--manifest-sha256`` (obrigatório
  para manifesto remoto) e deve vir de fonte confiável (commit, variável de repositório,
  configuração do operador).

Fonte suportada (``--source`` / ``CONTINUITY_REPLAY_SOURCE``)
-------------------------------------------------------------
* diretório local com os artefatos nas posições relativas acima;
* arquivo local ``.zip`` / ``.tar`` / ``.tar.gz`` / ``.tgz``;
* URL ``https://`` de um desses arquivos compactados.

``http://`` é **negado por padrão** (``--allow-insecure-http`` para liberar, com risco
de MITM documentado). Formatos ``.tar.bz2``/``.tar.xz`` não são aceitos.

Política de rede e SSRF
-----------------------
* cada *hop* de redirecionamento é validado (esquema + destino), não só a URL final;
* no máximo 3 redirecionamentos;
* hosts cujo IP resolvido seja loopback/privado/link-local/multicast/reservado são
  bloqueados (proteção contra SSRF, inclusive metadados de nuvem ``169.254.169.254``);
* ``--allow-private-host`` libera apenas a **origem configurada** (e redirects para o
  mesmo host); um redirect para outro host privado continua bloqueado;
* limitação residual: não há pinagem de IP; DNS rebinding entre a checagem e a
  conexão não é impedido.

Limites de recursos (proteção contra zip bomb e exaustão de disco)
-----------------------------------------------------------------
| opção | default | efeito |
| --- | --- | --- |
| ``--max-archive-bytes`` | 512 MiB | arquivo compactado lido/baixado (declarado **e** efetivo) |
| ``--max-extracted-bytes`` | 2 GiB | soma **efetivamente escrita** na extração |
| ``--max-single-file-bytes`` | 1 GiB | um artefato/membro |
| ``--max-members`` | 200 | quantidade de membros |
| ``--max-compression-ratio`` | 200 | razão descompactado/compactado |

Membros inseguros ou ambíguos são rejeitados: absolutos, com ``..``, links, hardlinks,
dispositivos, FIFOs, nomes com NUL, e **colisões** após normalização (NFC, ``\\``→``/``,
remoção de ``./`` e ``/`` final, *casefold*), inclusive conflito arquivo-vs-diretório.

Códigos de saída
----------------
* 0  artefatos presentes e íntegros;
* 2  ausentes / configuração obrigatória ausente (fonte, manifesto, pin);
* 3  integridade, autenticidade, limite de recursos ou política de rede violada;
* 4  erro de uso (argumentos inválidos).
"""

from __future__ import annotations

import argparse
import hashlib
import io
import ipaddress
import json
import os
import re
import shlex
import shutil
import socket
import stat
import sys
import tarfile
import tempfile
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any, Callable, Dict, Mapping, Optional, Sequence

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
UNSUPPORTED_ARCHIVE_SUFFIXES = (".tar.bz2", ".tbz2", ".tar.xz", ".txz", ".7z", ".rar", ".gz")

MIB = 1024 * 1024
MAX_REDIRECTS = 3
# Prazo TOTAL de um download (o timeout de socket é por operação de leitura, então um
# servidor "slow-drip" poderia manter a transferência indefinidamente sem este limite).
DOWNLOAD_TOTAL_TIMEOUT_SECONDS = 300
MAX_METADATA_BYTES = 8 * MIB

DEFAULT_MAX_ARCHIVE_BYTES = 512 * MIB
DEFAULT_MAX_EXTRACTED_BYTES = 2048 * MIB
DEFAULT_MAX_SINGLE_FILE_BYTES = 1024 * MIB
DEFAULT_MAX_MEMBERS = 200
DEFAULT_MAX_COMPRESSION_RATIO = 200.0

_CHUNK = 1024 * 1024
_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


class ArtifactError(Exception):
    """Falha de presença/integridade/limite/política (código de saída próprio)."""

    exit_code = EXIT_INTEGRITY


class MissingArtifactError(ArtifactError):
    """Artefato obrigatório ausente ou configuração obrigatória não fornecida."""

    exit_code = EXIT_MISSING


class UsageError(Exception):
    """Argumentos/configuração inválidos."""

    exit_code = EXIT_USAGE


def _noop() -> None:
    return None


@dataclass(frozen=True)
class ArchiveLimits:
    """Limites de recursos aplicados a download, extração e leitura de artefatos."""

    max_archive_bytes: int = DEFAULT_MAX_ARCHIVE_BYTES
    max_extracted_bytes: int = DEFAULT_MAX_EXTRACTED_BYTES
    max_single_file_bytes: int = DEFAULT_MAX_SINGLE_FILE_BYTES
    max_members: int = DEFAULT_MAX_MEMBERS
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO


@dataclass(frozen=True)
class NetworkPolicy:
    """Política de rede: HTTPS obrigatório por padrão e SSRF bloqueado."""

    allow_insecure_http: bool = False
    allow_private_host: bool = False
    initial_host: Optional[str] = None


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


def sha256_file(path: Path, chunk_size: int = _CHUNK) -> str:
    """SHA-256 em streaming (não carrega capturas inteiras em memória)."""

    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _is_url(value: str) -> bool:
    return urllib.parse.urlparse(value).scheme in {"http", "https"}


def _looks_like_archive(value: str) -> bool:
    return value.lower().endswith(ARCHIVE_SUFFIXES)


def _safe_filename(url: str) -> str:
    raw_name = Path(urllib.parse.unquote(urllib.parse.urlparse(url).path)).name
    sanitized = _SAFE_FILENAME_RE.sub("_", raw_name).strip("._")
    return sanitized[:100] if sanitized else "artifacts.download"


# ---------------------------------------------------------------------------
# Política de rede (por hop) e SSRF
# ---------------------------------------------------------------------------


def _ip_is_blocked(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    return any(
        (
            ip.is_loopback,
            ip.is_private,
            ip.is_link_local,
            ip.is_multicast,
            ip.is_reserved,
            ip.is_unspecified,
        )
    )


def _resolve_host_ips(host: str) -> list[str]:
    try:
        infos = socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
    except socket.gaierror as exc:
        raise MissingArtifactError(
            f"BLOQUEADO: nao foi possivel resolver o host {host!r} ({exc}). "
            "Verifique DNS/rede do runner e a fonte configurada."
        ) from exc
    return sorted({str(info[4][0]) for info in infos})


def assert_url_policy(
    url: str,
    *,
    role: str,
    policy: NetworkPolicy,
) -> None:
    """Valida um único hop: esquema permitido e destino não privado (SSRF)."""

    parsed = urllib.parse.urlparse(url)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        raise ArtifactError(
            f"BLOQUEADO: {role} usa esquema nao permitido ({scheme or 'vazio'!r}) em {url!r}; "
            "apenas http/https."
        )
    if scheme == "http" and not policy.allow_insecure_http:
        raise UsageError(
            f"BLOQUEADO: {role} usa http:// ({url!r}) e HTTP e negado por padrao por risco de "
            "MITM. Use https:// ou passe --allow-insecure-http explicitamente."
        )
    host = parsed.hostname or ""
    if not host:
        raise ArtifactError(f"BLOQUEADO: {role} sem host valido: {url!r}")

    same_as_initial = (
        policy.initial_host is not None and host.lower() == policy.initial_host.lower()
    )
    if policy.allow_private_host and same_as_initial:
        return

    try:
        literal = [ipaddress.ip_address(host)]
    except ValueError:
        literal = [ipaddress.ip_address(item) for item in _resolve_host_ips(host)]

    blocked = [str(ip) for ip in literal if _ip_is_blocked(ip)]
    if blocked:
        raise ArtifactError(
            f"BLOQUEADO: {role} aponta para endereco privado/loopback/link-local "
            f"({', '.join(blocked)}) em {url!r}; possivel SSRF. Use --allow-private-host "
            "apenas quando a fonte for confiavel (ex.: runner self-hosted)."
        )


class _ValidatingRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Valida **cada** hop de redirecionamento antes de segui-lo."""

    max_redirections = MAX_REDIRECTS
    max_repeats = MAX_REDIRECTS

    def __init__(self, policy: NetworkPolicy) -> None:
        super().__init__()
        self._policy = policy
        self.hops: list[str] = []

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        assert_url_policy(
            str(newurl), role=f"redirecionamento {len(self.hops) + 1}", policy=self._policy
        )
        self.hops.append(str(newurl))
        return super().redirect_request(req, fp, code, msg, headers, newurl)


# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------


def _download(
    url: str,
    dest_dir: Path,
    limits: ArchiveLimits,
    policy: NetworkPolicy,
) -> Path:
    """Baixa ``url`` com política por hop, teto de bytes e limpeza de parcial."""

    assert_url_policy(url, role="origem", policy=policy)

    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / _safe_filename(url)
    partial = dest.with_name(dest.name + ".part")
    handler = _ValidatingRedirectHandler(policy)
    opener = urllib.request.build_opener(handler)
    request = urllib.request.Request(url, headers={"User-Agent": "continuity-replay-artifacts/1"})
    total = 0
    deadline = time.monotonic() + DOWNLOAD_TOTAL_TIMEOUT_SECONDS

    def _discard() -> None:
        """Remove download parcial (nunca deixa .part nem destino incompleto)."""
        partial.unlink(missing_ok=True)
        dest.unlink(missing_ok=True)

    try:
        with opener.open(request, timeout=120) as response:  # noqa: S310 (esquema validado)
            # Revalidação defensiva do URL efetivo (o handler já validou cada hop).
            assert_url_policy(response.geturl(), role="URL final", policy=policy)
            declared = response.headers.get("Content-Length")
            if declared is not None:
                try:
                    declared_bytes = int(declared)
                except (TypeError, ValueError):
                    declared_bytes = -1
                if declared_bytes > limits.max_archive_bytes:
                    raise ArtifactError(
                        f"BLOQUEADO: Content-Length {declared_bytes} excede o limite "
                        f"--max-archive-bytes ({limits.max_archive_bytes})."
                    )
            # ``read1`` devolve assim que houver dados (uma leitura de socket), em vez de
            # esperar o buffer/corpo inteiro: sem isso o prazo total nunca seria checado
            # durante um servidor slow-drip.
            reader = getattr(response, "read1", None) or response.read
            with partial.open("wb") as out:
                while True:
                    if time.monotonic() > deadline:
                        raise ArtifactError(
                            f"BLOQUEADO: download de {url!r} excedeu o prazo total de "
                            f"{DOWNLOAD_TOTAL_TIMEOUT_SECONDS}s (protecao contra slow-drip); "
                            "transferencia abortada."
                        )
                    chunk = reader(_CHUNK)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > limits.max_archive_bytes:
                        raise ArtifactError(
                            f"BLOQUEADO: download de {url!r} excedeu --max-archive-bytes "
                            f"({limits.max_archive_bytes}); transferencia abortada."
                        )
                    out.write(chunk)
        os.replace(partial, dest)
    except ArtifactError:
        _discard()
        raise
    except urllib.error.HTTPError as exc:
        _discard()
        raise MissingArtifactError(
            f"BLOQUEADO: resposta HTTP {exc.code} ({exc.reason}) para {url!r}. "
            "Verifique CONTINUITY_REPLAY_SOURCE e a rede do runner."
        ) from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        _discard()
        raise MissingArtifactError(
            f"BLOQUEADO: falha ao baixar {url!r}: {exc}. Verifique a fonte configurada "
            "em CONTINUITY_REPLAY_SOURCE e a rede do runner."
        ) from exc
    except ValueError as exc:  # redirecionamento recusado pelo handler do urllib
        _discard()
        raise ArtifactError(
            f"BLOQUEADO: redirecionamento invalido ao baixar {url!r}: {exc}"
        ) from exc
    except BaseException:
        _discard()
        raise
    return dest


# ---------------------------------------------------------------------------
# Extração com orçamento efetivo e rejeição de colisões
# ---------------------------------------------------------------------------


def _normalize_member_key(name: str) -> str:
    """Chave canônica para detectar duplicatas e colisões de nome."""

    text = unicodedata.normalize("NFC", name).replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    text = text.lstrip("/").rstrip("/")
    return text.casefold()


def _validate_member_name(name: str, *, kind: str) -> str:
    if not name or name.strip() == "":
        raise ArtifactError(f"BLOQUEADO: {kind} contem membro com nome vazio.")
    if "\x00" in name:
        raise ArtifactError(f"BLOQUEADO: {kind} contem NUL no nome do membro: {name!r}")
    if Path(name).is_absolute() or re.match(r"^[A-Za-z]:", name):
        raise ArtifactError(f"BLOQUEADO: membro absoluto no {kind}: {name!r}")
    if ".." in Path(name.replace("\\", "/")).parts:
        raise ArtifactError(f"BLOQUEADO: membro suspeito no {kind}: {name!r}")
    key = _normalize_member_key(name)
    if not key:
        raise ArtifactError(f"BLOQUEADO: membro com nome invalido no {kind}: {name!r}")
    return key


def _check_member_keys(entries: Sequence[tuple[str, str, bool]], *, kind: str) -> None:
    """Rejeita duplicatas e colisões após normalização (NFC, ``\\``→``/``, casefold).

    ``entries`` é ``(nome_original, chave_normalizada, is_dir)``. Colisão
    arquivo-vs-diretório (ex.: ``a`` e ``a/b``) também é rejeitada, para não
    depender de qual sistema de arquivos o runner usa.
    """

    seen: Dict[str, tuple[str, bool]] = {}
    for raw_name, key, is_dir in entries:
        if key in seen:
            raise ArtifactError(
                f"BLOQUEADO: {kind} com membros duplicados/colidentes apos normalizacao: "
                f"{seen[key][0]!r} e {raw_name!r} (chave {key!r})."
            )
        seen[key] = (raw_name, is_dir)

    file_keys = {key for key, (_, is_dir) in seen.items() if not is_dir}
    for key, (raw_name, _) in seen.items():
        parts = key.split("/")
        for index in range(1, len(parts)):
            prefix = "/".join(parts[:index])
            if prefix in file_keys:
                raise ArtifactError(
                    f"BLOQUEADO: {kind} com conflito arquivo/diretorio em {prefix!r} "
                    f"(arquivo {seen[prefix][0]!r} e membro {raw_name!r})."
                )


def _ensure_target_inside(dest_dir: Path, name: str, *, kind: str) -> Path:
    resolved_dest = dest_dir.resolve()
    target = (dest_dir / name.replace("\\", "/")).resolve()
    if target != resolved_dest and resolved_dest not in target.parents:
        raise ArtifactError(f"BLOQUEADO: membro suspeito no {kind}: {name!r}")
    return target


def _write_member(
    stream: IO[bytes],
    target: Path,
    *,
    budget_left: int,
    expected_size: Optional[int],
    name: str,
) -> int:
    """Escreve um membro respeitando o orçamento **efetivo**; remove parcial em erro."""

    written = 0
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        with target.open("wb") as out:
            while True:
                chunk = stream.read(_CHUNK)
                if not chunk:
                    break
                written += len(chunk)
                if written > budget_left:
                    raise ArtifactError(
                        f"BLOQUEADO: extracao excedeu --max-extracted-bytes ao escrever "
                        f"{name!r} (limite efetivo de bytes)."
                    )
                out.write(chunk)
        if expected_size is not None and written != expected_size:
            raise ArtifactError(
                f"BLOQUEADO: membro {name!r} escreveu {written} bytes, mas o cabecalho "
                f"declara {expected_size}; arquivo compactado inconsistente."
            )
    except BaseException:
        target.unlink(missing_ok=True)
        raise
    return written


def _check_archive_budget(
    *,
    archive_size: int,
    declared_total: int,
    members: int,
    limits: ArchiveLimits,
    kind: str,
) -> None:
    if members > limits.max_members:
        raise ArtifactError(
            f"BLOQUEADO: {kind} com {members} membros excede --max-members ({limits.max_members})."
        )
    if declared_total > limits.max_extracted_bytes:
        raise ArtifactError(
            f"BLOQUEADO: {kind} expandiria {declared_total} bytes, acima de "
            f"--max-extracted-bytes ({limits.max_extracted_bytes})."
        )
    if archive_size > 0 and declared_total / archive_size > limits.max_compression_ratio:
        raise ArtifactError(
            f"BLOQUEADO: razao de compressao {declared_total / archive_size:.1f}x excede "
            f"--max-compression-ratio ({limits.max_compression_ratio}); possivel zip bomb."
        )


def _extract_zip(archive: Path, dest_dir: Path, limits: ArchiveLimits) -> None:
    with zipfile.ZipFile(archive) as zf:
        infos = zf.infolist()
        keys: list[tuple[str, str, bool]] = []
        declared_total = 0
        for info in infos:
            key = _validate_member_name(info.filename, kind="zip")
            keys.append((info.filename, key, info.is_dir()))
            if stat.S_ISLNK((info.external_attr >> 16) & 0o170000):
                raise ArtifactError(
                    f"BLOQUEADO: zip contem link simbolico ({info.filename!r}); nao suportado."
                )
            if info.file_size > limits.max_single_file_bytes:
                raise ArtifactError(
                    f"BLOQUEADO: membro {info.filename!r} declara {info.file_size} bytes, acima "
                    f"de --max-single-file-bytes ({limits.max_single_file_bytes})."
                )
            declared_total += info.file_size
        _check_member_keys(keys, kind="zip")
        _check_archive_budget(
            archive_size=archive.stat().st_size,
            declared_total=declared_total,
            members=len(infos),
            limits=limits,
            kind="zip",
        )

        written_total = 0
        for info in infos:
            target = _ensure_target_inside(dest_dir, info.filename, kind="zip")
            if info.is_dir():
                target.mkdir(parents=True, exist_ok=True)
                continue
            with zf.open(info) as src:
                written = _write_member(
                    src,
                    target,
                    budget_left=limits.max_extracted_bytes - written_total,
                    expected_size=info.file_size,
                    name=info.filename,
                )
            written_total += written


def _extract_tar(archive: Path, dest_dir: Path, limits: ArchiveLimits) -> None:
    with tarfile.open(archive) as tf:
        members = tf.getmembers()
        keys: list[tuple[str, str, bool]] = []
        declared_total = 0
        for tar_entry in members:
            key = _validate_member_name(tar_entry.name, kind="tar")
            keys.append((tar_entry.name, key, tar_entry.isdir()))
            if tar_entry.isdev() or tar_entry.isfifo():
                raise ArtifactError(
                    f"BLOQUEADO: tar contem dispositivo/FIFO nao permitido: {tar_entry.name!r}"
                )
            if tar_entry.issym() or tar_entry.islnk():
                raise ArtifactError(f"BLOQUEADO: tar contem link nao permitido: {tar_entry.name!r}")
            if not (tar_entry.isreg() or tar_entry.isdir()):
                raise ArtifactError(
                    f"BLOQUEADO: tar contem membro de tipo nao suportado: {tar_entry.name!r}"
                )
            if tar_entry.size > limits.max_single_file_bytes:
                raise ArtifactError(
                    f"BLOQUEADO: membro {tar_entry.name!r} declara {tar_entry.size} bytes, acima "
                    f"de --max-single-file-bytes ({limits.max_single_file_bytes})."
                )
            declared_total += tar_entry.size
        _check_member_keys(keys, kind="tar")
        _check_archive_budget(
            archive_size=archive.stat().st_size,
            declared_total=declared_total,
            members=len(members),
            limits=limits,
            kind="tar",
        )

        written_total = 0
        for tar_entry in members:
            target = _ensure_target_inside(dest_dir, tar_entry.name, kind="tar")
            if tar_entry.isdir():
                target.mkdir(parents=True, exist_ok=True)
                continue
            src = tf.extractfile(tar_entry)
            if src is None:  # pragma: no cover - já filtrado por isreg()
                raise ArtifactError(
                    f"BLOQUEADO: nao foi possivel ler o membro {tar_entry.name!r} do tar."
                )
            with src:
                written = _write_member(
                    src,
                    target,
                    budget_left=limits.max_extracted_bytes - written_total,
                    expected_size=tar_entry.size,
                    name=tar_entry.name,
                )
            written_total += written


def _safe_extract(archive: Path, dest_dir: Path, limits: ArchiveLimits) -> None:
    """Extrai ``archive`` com validação de membros e orçamento efetivo de bytes."""

    size = archive.stat().st_size
    if size > limits.max_archive_bytes:
        raise ArtifactError(
            f"BLOQUEADO: arquivo compactado com {size} bytes excede --max-archive-bytes "
            f"({limits.max_archive_bytes})."
        )
    dest_dir.mkdir(parents=True, exist_ok=True)
    lowered = archive.name.lower()

    try:
        if lowered.endswith(".zip"):
            _extract_zip(archive, dest_dir, limits)
            return
        if lowered.endswith(ARCHIVE_SUFFIXES):
            _extract_tar(archive, dest_dir, limits)
            return
    except (zipfile.BadZipFile, tarfile.TarError, EOFError) as exc:
        raise ArtifactError(
            f"BLOQUEADO: arquivo compactado invalido ou corrompido ({archive.name}): {exc}"
        ) from exc

    if lowered.endswith(UNSUPPORTED_ARCHIVE_SUFFIXES):
        raise UsageError(
            f"BLOQUEADO: formato comprimido nao suportado ({archive.name!r}). "
            f"Aceitos: {', '.join(ARCHIVE_SUFFIXES)}."
        )
    raise UsageError(f"formato de arquivo nao suportado: {archive.name!r}")


# ---------------------------------------------------------------------------
# Staging com cleanup em falha
# ---------------------------------------------------------------------------


def _prepare_base(workdir: Optional[Path]) -> tuple[Path, bool]:
    if workdir is not None:
        workdir.mkdir(parents=True, exist_ok=True)
        return workdir, False
    return Path(tempfile.mkdtemp(prefix="continuity_artifacts_")), True


def _stage_archive(
    archive_path: Path,
    workdir: Optional[Path],
    limits: ArchiveLimits,
) -> tuple[Path, Callable[[], None]]:
    base, owned = _prepare_base(workdir)
    run_dir = Path(tempfile.mkdtemp(prefix="run_", dir=str(base)))

    def cleanup() -> None:
        shutil.rmtree(run_dir, ignore_errors=True)
        if owned:
            shutil.rmtree(base, ignore_errors=True)

    try:
        extracted = run_dir / "artifacts"
        _safe_extract(archive_path, extracted, limits)
        return _maybe_descend(extracted, tuple(DEFAULT_RELATIVE_PATHS.values())), cleanup
    except BaseException:
        cleanup()
        raise


def stage_source(
    source: str,
    workdir: Optional[Path],
    limits: ArchiveLimits,
    policy: NetworkPolicy,
) -> tuple[Path, Callable[[], None]]:
    """Materializa ``source`` localmente; devolve ``(raiz, cleanup)``."""

    if _is_url(source):
        if not _looks_like_archive(source):
            raise UsageError(
                "BLOQUEADO: --source remoto deve apontar para um arquivo .zip/.tar/.tar.gz/.tgz "
                f"(recebido {source!r}). Apontar para uma pagina/API nao e suportado."
            )
        base, owned = _prepare_base(workdir)
        run_dir = Path(tempfile.mkdtemp(prefix="run_", dir=str(base)))

        def cleanup_remote() -> None:
            shutil.rmtree(run_dir, ignore_errors=True)
            if owned:
                shutil.rmtree(base, ignore_errors=True)

        try:
            downloaded = _download(source, run_dir / "download", limits, policy)
            extracted = run_dir / "artifacts"
            _safe_extract(downloaded, extracted, limits)
            return (
                _maybe_descend(extracted, tuple(DEFAULT_RELATIVE_PATHS.values())),
                cleanup_remote,
            )
        except BaseException:
            cleanup_remote()
            raise

    path = Path(source).expanduser()
    if path.is_dir():
        return path, _noop
    if path.is_file():
        if not _looks_like_archive(path.name):
            hint = (
                " Formato comprimido nao suportado; aceitos: " + ", ".join(ARCHIVE_SUFFIXES) + "."
                if path.name.lower().endswith(UNSUPPORTED_ARCHIVE_SUFFIXES)
                else ""
            )
            raise UsageError(
                f"BLOQUEADO: --source aponta para arquivo nao compactado ({path}).{hint}"
            )
        return _stage_archive(path, workdir, limits)

    raise MissingArtifactError(
        f"BLOQUEADO: fonte de artefatos inexistente: {path}. Configure "
        "CONTINUITY_REPLAY_SOURCE (diretorio, arquivo compactado ou URL https) apontando "
        "para o arquivo morto da observacao de 2026-12-12."
    )


def _maybe_descend(root: Path, relative_paths: Sequence[str]) -> Path:
    """Desce um nível quando o pacote tem um diretório raiz único."""

    if all((root / rel).is_file() for rel in relative_paths):
        return root
    children = (
        [child for child in sorted(root.iterdir()) if child.is_dir()] if root.is_dir() else []
    )
    matching = [
        child for child in children if all((child / rel).is_file() for rel in relative_paths)
    ]
    return matching[0] if len(matching) == 1 else root


# ---------------------------------------------------------------------------
# Manifesto: pin de autenticidade
# ---------------------------------------------------------------------------


def _read_manifest_bytes(
    location: str,
    limits: ArchiveLimits,
    policy: NetworkPolicy,
) -> tuple[bytes, bool]:
    """Devolve ``(bytes, remoto)``; download de manifesto é sempre isolado e limpo."""

    if _is_url(location):
        scratch = Path(tempfile.mkdtemp(prefix="continuity_manifest_"))
        try:
            downloaded = _download(location, scratch, limits, policy)
            if downloaded.stat().st_size > limits.max_single_file_bytes:
                raise ArtifactError(
                    f"BLOQUEADO: manifesto {location!r} excede --max-single-file-bytes."
                )
            return downloaded.read_bytes(), True
        finally:
            shutil.rmtree(scratch, ignore_errors=True)

    path = Path(location).expanduser()
    if not path.is_file():
        raise MissingArtifactError(
            f"BLOQUEADO: manifesto de artefatos ausente em {path}. Defina "
            "CONTINUITY_REPLAY_MANIFEST (arquivo ou URL https) com os sha256 do arquivo "
            "historico; sem manifesto nao ha verificacao de integridade."
        )
    if path.stat().st_size > limits.max_single_file_bytes:
        raise ArtifactError(f"BLOQUEADO: manifesto {path} excede --max-single-file-bytes.")
    return path.read_bytes(), False


def load_manifest(
    location: str,
    *,
    limits: Optional[ArchiveLimits] = None,
    policy: Optional[NetworkPolicy] = None,
    expected_sha256: Optional[str] = None,
) -> Dict[str, Any]:
    """Carrega/valida o manifesto e seu pin de autenticidade (``sha256``)."""

    active_limits = limits or ArchiveLimits()
    active_policy = policy or NetworkPolicy()
    document_bytes, remote = _read_manifest_bytes(location, active_limits, active_policy)
    manifest_sha = hashlib.sha256(document_bytes).hexdigest()

    if expected_sha256:
        if manifest_sha != expected_sha256:
            raise ArtifactError(
                f"BLOQUEADO: sha256 do manifesto diverge do pin "
                f"(calculado {manifest_sha}, esperado {expected_sha256}). "
                "Nao continue: a lista de hashes dos artefatos nao e a esperada."
            )
    elif remote:
        raise MissingArtifactError(
            "BLOQUEADO: manifesto remoto sem --manifest-sha256/CONTINUITY_REPLAY_MANIFEST_SHA256. "
            "Baixar manifesto e pacote da mesma origem nao garante autenticidade; fixe o sha256 "
            "do manifesto em fonte confiavel (commit, variavel de repositorio ou config do "
            "operador)."
        )

    try:
        document = json.loads(document_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ArtifactError(f"manifesto invalido (JSON) em {location!r}: {exc}") from exc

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
        if not _HEX64_RE.match(digest):
            raise ArtifactError(
                f"manifesto invalido: {name!r} exige 'sha256' hexadecimal de 64 caracteres"
            )
        relative = str(entry.get("path") or DEFAULT_RELATIVE_PATHS[name])
        path_key = _normalize_member_key(relative)
        if Path(relative).is_absolute() or ".." in Path(relative.replace("\\", "/")).parts:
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
            "path_key": path_key,
            "sha256": digest,
            "size": size,
            "min_lines": min_lines,
        }

    keys = [(entry["path"], entry["path_key"], False) for entry in normalized.values()]
    _check_member_keys(keys, kind="manifesto")

    return {
        "schema": schema,
        "fixture": document.get("fixture"),
        "artifacts": normalized,
        "manifest_sha256": manifest_sha,
        "remote": remote,
        "raw": document,
    }


# ---------------------------------------------------------------------------
# Verificação de artefatos (hash + estrutura no mesmo descritor)
# ---------------------------------------------------------------------------


def resolve_artifact_paths(root: Path, manifest: Mapping[str, Any]) -> Dict[str, Path]:
    """Resolve os caminhos garantindo que ficam **dentro** da raiz (sem escape por link).

    A checagem de symlink no componente final existe em ``verify_artifacts``; aqui o
    alvo é o link em **diretório intermediário** (ex.: ``live -> /etc``), que faria o
    hash/parse lerem arquivos fora da raiz quando a fonte é um diretório local ou
    ``--obs-root``.
    """

    resolved_root = root.resolve()
    paths: Dict[str, Path] = {}
    for name, entry in manifest["artifacts"].items():
        relative = str(entry["path"])
        candidate = (root / relative).resolve()
        if candidate != resolved_root and resolved_root not in candidate.parents:
            raise ArtifactError(
                f"BLOQUEADO: {name} ({relative}) resolve para fora da raiz dos artefatos "
                f"({candidate} nao esta sob {resolved_root}); link simbolico em diretorio "
                "intermediario nao e permitido."
            )
        paths[name] = root / relative
    return paths


def missing_artifacts(paths: Mapping[str, Path]) -> list[str]:
    return [name for name, path in paths.items() if not path.is_file()]


def _scan_jsonl(handle: io.BufferedReader, name: str, path: Path) -> Dict[str, Any]:
    count = 0
    first_line: Optional[str] = None
    last_line: Optional[str] = None
    ends_with_newline = False
    for raw_bytes in handle:
        ends_with_newline = raw_bytes.endswith(b"\n")
        raw = raw_bytes.decode("utf-8", errors="replace")
        if not raw.strip():
            continue
        count += 1
        if first_line is None:
            first_line = raw
        last_line = raw

    if count == 0 or first_line is None or last_line is None:
        raise ArtifactError(f"integridade: {name} ({path}) esta vazio")
    for label, line in (("primeira", first_line), ("ultima", last_line)):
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
    return {"lines": count, "ends_with_newline": ends_with_newline}


def _scan_metadata(handle: io.BufferedReader, name: str, path: Path) -> Dict[str, Any]:
    payload_bytes = handle.read(MAX_METADATA_BYTES + 1)
    if len(payload_bytes) > MAX_METADATA_BYTES:
        raise ArtifactError(
            f"integridade: {name} ({path}) excede o tamanho maximo esperado de metadados (8 MiB)"
        )
    try:
        payload = json.loads(payload_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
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
    limits: Optional[ArchiveLimits] = None,
) -> Dict[str, ArtifactCheck]:
    """Verifica presença, sha256, tamanho e estrutura **no mesmo descritor**.

    O hash e a validação estrutural usam o mesmo *file descriptor*: não há
    reabertura por caminho entre as duas etapas. ``fstat`` antes/depois detecta
    alteração de tamanho/mtime durante a leitura, mas não impede que o caminho
    seja trocado por outro arquivo depois desta verificação (o pytest reabre o
    caminho, e um atacante com escrita no diretório poderia substituí-lo).
    """

    active_limits = limits or ArchiveLimits()

    absent = missing_artifacts(paths)
    if absent:
        details = "; ".join(
            f"{ARTIFACT_LABELS[name]} -> {paths[name]} (defina {ENV_VAR_BY_ARTIFACT[name]})"
            for name in absent
        )
        raise MissingArtifactError(
            f"BLOQUEADO: artefatos obrigatorios ausentes: {', '.join(absent)}. Detalhes: {details}"
        )

    for name, path in paths.items():
        if path.is_symlink():
            raise ArtifactError(
                f"integridade: {name} ({path}) e um link simbolico; artefatos devem ser "
                "arquivos regulares dentro da raiz."
            )

    checks: Dict[str, ArtifactCheck] = {}
    for name, path in paths.items():
        entry = manifest["artifacts"][name]
        expected_size = entry.get("size")
        extra: Dict[str, Any] = {}
        digest_holder: Dict[str, str] = {}

        with path.open("rb") as handle:
            stat_before = os.fstat(handle.fileno())
            if stat_before.st_size > active_limits.max_single_file_bytes:
                raise ArtifactError(
                    f"integridade: {name} ({path}) tem {stat_before.st_size} bytes, acima de "
                    f"--max-single-file-bytes ({active_limits.max_single_file_bytes})"
                )
            if expected_size is not None and stat_before.st_size != expected_size:
                raise ArtifactError(
                    f"integridade: {name} ({path}) tem {stat_before.st_size} bytes, "
                    f"manifesto declara {expected_size}"
                )

            digest = hashlib.sha256()
            for chunk in iter(lambda: handle.read(_CHUNK), b""):
                digest.update(chunk)
            digest_holder["sha256"] = digest.hexdigest()
            if digest_holder["sha256"] != entry["sha256"]:
                raise ArtifactError(
                    f"integridade: sha256 de {name} ({path}) diverge do manifesto "
                    f"(calculado {digest_holder['sha256']}, esperado {entry['sha256']}). "
                    "Os artefatos nao sao a fixture historica esperada; recalibrar assercoes "
                    "e proibido."
                )

            handle.seek(0)
            if check_structure:
                if name in {"capture_a", "capture_b"}:
                    extra.update(_scan_jsonl(handle, name, path))
                    if entry.get("min_lines") is not None and extra["lines"] < entry["min_lines"]:
                        raise ArtifactError(
                            f"integridade: {name} ({path}) tem {extra['lines']} linhas, abaixo do "
                            f"minimo declarado no manifesto ({entry['min_lines']})"
                        )
                elif name == "meta_b":
                    extra.update(_scan_metadata(handle, name, path))

            stat_after = os.fstat(handle.fileno())
            if (stat_after.st_size, stat_after.st_mtime_ns) != (
                stat_before.st_size,
                stat_before.st_mtime_ns,
            ):
                raise ArtifactError(
                    f"integridade: {name} ({path}) mudou durante a verificacao "
                    f"(tamanho {stat_before.st_size} -> {stat_after.st_size}); repetir depois."
                )

        checks[name] = ArtifactCheck(
            name=name,
            path=path,
            sha256=digest_holder["sha256"],
            size=stat_before.st_size,
            extra=extra,
        )
    return checks


def build_env_map(checks: Mapping[str, ArtifactCheck]) -> Dict[str, str]:
    """Variáveis ``CONTINUITY_*`` consumidas pelo teste A/B."""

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


def _count_jsonl_lines(path: Path) -> int:
    total = 0
    with path.open("rb") as handle:
        for raw_bytes in handle:
            if raw_bytes.strip():
                total += 1
    return total


def write_manifest_from_paths(paths: Mapping[str, Path], destination: Path) -> Dict[str, Any]:
    """Gera manifesto a partir de artefatos locais (uso único, manual)."""

    artifacts: Dict[str, Any] = {}
    for name, path in paths.items():
        if not path.is_file():
            raise MissingArtifactError(
                f"BLOQUEADO: nao e possivel gerar manifesto: falta {name} ({path})"
            )
        entry: Dict[str, Any] = {
            "path": DEFAULT_RELATIVE_PATHS[name],
            "sha256": sha256_file(path),
            "size": path.stat().st_size,
        }
        if name in {"capture_a", "capture_b"}:
            entry["min_lines"] = _count_jsonl_lines(path)
        artifacts[name] = entry
    document = {
        "schema": MANIFEST_SCHEMA,
        "fixture": "OBS_RECONNECT_20261212",
        "artifacts": artifacts,
    }
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return document


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _positive_int(raw: str) -> int:
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError(f"inteiro invalido: {raw!r}") from exc
    if value <= 0:
        raise argparse.ArgumentTypeError(f"deve ser > 0: {value}")
    return value


def _positive_float(raw: str) -> float:
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError(f"numero invalido: {raw!r}") from exc
    if value <= 0:
        raise argparse.ArgumentTypeError(f"deve ser > 0: {value}")
    return value


def _hex64(raw: str) -> str:
    value = raw.strip().lower()
    if not _HEX64_RE.match(value):
        raise argparse.ArgumentTypeError("sha256 deve ter 64 caracteres hexadecimais")
    return value


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Stage + verificacao de integridade/autenticidade dos artefatos dos replays A/B. "
            "Falha com codigo 2 quando ausentes, 3 quando corrompidos/inseguros e 4 no uso."
        )
    )
    parser.add_argument(
        "--source",
        default=os.environ.get("CONTINUITY_REPLAY_SOURCE", "").strip(),
        help="diretorio, .zip/.tar(.gz) ou URL https do arquivo morto (default: env)",
    )
    parser.add_argument(
        "--manifest",
        default=os.environ.get("CONTINUITY_REPLAY_MANIFEST", "").strip(),
        help="manifesto JSON com sha256 (arquivo ou URL https); default: env",
    )
    parser.add_argument(
        "--manifest-sha256",
        type=_hex64,
        default=(os.environ.get("CONTINUITY_REPLAY_MANIFEST_SHA256", "").strip() or None),
        help="pin sha256 do manifesto; OBRIGATORIO para manifesto remoto (default: env)",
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
    parser.add_argument("--report", default="", help="grava o relatorio JSON da verificacao")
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
    parser.add_argument(
        "--allow-insecure-http",
        action="store_true",
        default=_env_flag("CONTINUITY_REPLAY_ALLOW_INSECURE_HTTP"),
        help="permite http:// (risco de MITM; negado por padrao)",
    )
    parser.add_argument(
        "--allow-private-host",
        action="store_true",
        default=_env_flag("CONTINUITY_REPLAY_ALLOW_PRIVATE_HOST"),
        help="permite host privado/loopback na origem configurada (ex.: runner self-hosted)",
    )
    parser.add_argument(
        "--max-archive-bytes",
        type=_positive_int,
        default=DEFAULT_MAX_ARCHIVE_BYTES,
        help=f"tamanho maximo do arquivo compactado/baixado (default {DEFAULT_MAX_ARCHIVE_BYTES})",
    )
    parser.add_argument(
        "--max-extracted-bytes",
        type=_positive_int,
        default=DEFAULT_MAX_EXTRACTED_BYTES,
        help=f"orcamento efetivo de bytes escritos na extracao (default {DEFAULT_MAX_EXTRACTED_BYTES})",
    )
    parser.add_argument(
        "--max-single-file-bytes",
        type=_positive_int,
        default=DEFAULT_MAX_SINGLE_FILE_BYTES,
        help=f"tamanho maximo de um artefato/membro (default {DEFAULT_MAX_SINGLE_FILE_BYTES})",
    )
    parser.add_argument(
        "--max-members",
        type=_positive_int,
        default=DEFAULT_MAX_MEMBERS,
        help=f"numero maximo de membros (default {DEFAULT_MAX_MEMBERS})",
    )
    parser.add_argument(
        "--max-compression-ratio",
        type=_positive_float,
        default=DEFAULT_MAX_COMPRESSION_RATIO,
        help=f"razao maxima descompactado/compactado (default {DEFAULT_MAX_COMPRESSION_RATIO})",
    )
    return parser


def _limits_from_args(args: argparse.Namespace) -> ArchiveLimits:
    return ArchiveLimits(
        max_archive_bytes=args.max_archive_bytes,
        max_extracted_bytes=args.max_extracted_bytes,
        max_single_file_bytes=args.max_single_file_bytes,
        max_members=args.max_members,
        max_compression_ratio=args.max_compression_ratio,
    )


def run(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    cleanup: Callable[[], None] = _noop
    succeeded = False
    try:
        if args.manifest_sha256 and not _HEX64_RE.match(str(args.manifest_sha256)):
            raise UsageError(
                "--manifest-sha256 invalido: esperado sha256 hexadecimal de 64 caracteres"
            )
        limits = _limits_from_args(args)
        workdir = Path(args.workdir).expanduser() if args.workdir else None
        source_policy = NetworkPolicy(
            allow_insecure_http=args.allow_insecure_http,
            allow_private_host=args.allow_private_host,
            initial_host=(
                urllib.parse.urlparse(args.source).hostname if _is_url(args.source) else None
            ),
        )
        manifest_policy = NetworkPolicy(
            allow_insecure_http=args.allow_insecure_http,
            allow_private_host=args.allow_private_host,
            initial_host=(
                urllib.parse.urlparse(args.manifest).hostname if _is_url(args.manifest) else None
            ),
        )

        if args.obs_root:
            root = Path(args.obs_root).expanduser()
            if not root.is_dir():
                raise MissingArtifactError(
                    f"BLOQUEADO: --obs-root inexistente: {root}. Nao assuma caminhos temporarios "
                    "de maquina local; monte/baixe o arquivo morto no runner."
                )
        elif args.source:
            root, cleanup = stage_source(args.source, workdir, limits, source_policy)
        else:
            raise MissingArtifactError(
                "BLOQUEADO: nenhuma fonte de artefatos configurada. Defina "
                "CONTINUITY_REPLAY_SOURCE (diretorio, .zip/.tar.gz ou URL https do arquivo morto "
                "da observacao de 2026-12-12) ou CONTINUITY_OBS_ROOT para um path montado."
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
            succeeded = True
            return EXIT_OK

        if not args.manifest:
            raise MissingArtifactError(
                "BLOQUEADO: manifesto ausente. Defina --manifest/CONTINUITY_REPLAY_MANIFEST com "
                "os sha256 pinados do arquivo historico."
            )

        manifest = load_manifest(
            args.manifest,
            limits=limits,
            policy=manifest_policy,
            expected_sha256=args.manifest_sha256,
        )
        if args.fixture and manifest.get("fixture") != args.fixture:
            raise ArtifactError(
                f"manifesto refere fixture {manifest.get('fixture')!r}, esperado {args.fixture!r}"
            )

        paths = resolve_artifact_paths(root, manifest)
        checks = verify_artifacts(
            paths,
            manifest,
            check_structure=not args.no_structure_check,
            limits=limits,
        )
        env_map = build_env_map(checks)

        report = {
            "status": "OK",
            "fixture": manifest.get("fixture"),
            "root": str(root),
            "manifest": args.manifest,
            "manifest_sha256": manifest.get("manifest_sha256"),
            "manifest_remote": manifest.get("remote"),
            "manifest_pinned": bool(args.manifest_sha256),
            "policy": {
                "allow_insecure_http": args.allow_insecure_http,
                "allow_private_host": args.allow_private_host,
            },
            "limits": {
                "max_archive_bytes": limits.max_archive_bytes,
                "max_extracted_bytes": limits.max_extracted_bytes,
                "max_single_file_bytes": limits.max_single_file_bytes,
                "max_members": limits.max_members,
                "max_compression_ratio": limits.max_compression_ratio,
            },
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
        succeeded = True
        return EXIT_OK

    except UsageError as exc:
        print(f"ERRO DE USO: {exc}", file=sys.stderr)
        return exc.exit_code
    except ArtifactError as exc:
        print(str(exc), file=sys.stderr)
        return exc.exit_code
    finally:
        # Em sucesso os artefatos ficam no workdir (o pytest os consome depois);
        # em falha, nada de parcial: remove o diretório de execução criado aqui.
        if not succeeded:
            cleanup()


def main() -> int:
    return run(sys.argv[1:])


if __name__ == "__main__":  # pragma: no cover - entrada de CLI
    raise SystemExit(main())
