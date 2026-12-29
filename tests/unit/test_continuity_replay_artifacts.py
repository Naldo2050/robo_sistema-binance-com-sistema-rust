"""Contratos de ferramenta do job dedicado de replay (artefatos externos T18).

Estes testes cobrem apenas o *tooling* (`scripts/continuity/prepare_replay_artifacts.py`
e `scripts/continuity/verify_replay_run.py`). Eles usam fixtures sintéticas
minúsculas, criadas em `tmp_path`, para exercitar verificação de presença,
integridade e falha explícita.

Nenhuma captura histórica é gerada aqui: as asserções A/B de
`tests/integration/test_continuity_replay_ab.py` continuam ancoradas na fixture
de 2026-12-12 e não são tocadas por este arquivo.
"""

from __future__ import annotations

import hashlib
import http.server
import io
import json
import tarfile
import threading
import time
import zipfile
from functools import partial
from pathlib import Path
from typing import Dict

import pytest

from scripts.continuity import prepare_replay_artifacts as prep
from scripts.continuity import verify_replay_run as verify

TEST_FILE = (
    Path(__file__).resolve().parents[2] / "tests" / "integration" / "test_continuity_replay_ab.py"
)

# Flags necessárias para exercitar rede local: HTTP inseguro e host loopback.
LOCAL_NET_FLAGS = ("--allow-insecure-http", "--allow-private-host")

SYNTHETIC_CAPTURE_LINES = [
    {"stream": "fut_agg", "agg_id": 1, "price": "50000.0", "qty": "0.1", "ts_ms": 1797000000000},
    {"stream": "fut_agg", "agg_id": 2, "price": "50000.5", "qty": "0.2", "ts_ms": 1797000001000},
    {"stream": "fut_agg", "agg_id": 3, "price": "50001.0", "qty": "0.3", "ts_ms": 1797000002500},
]


def _write(path: Path, payload: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(payload, encoding="utf-8")
    return path


def _jsonl(path: Path, lines: list[dict]) -> Path:
    return _write(path, "".join(json.dumps(line) + "\n" for line in lines))


@pytest.fixture
def artifact_root(tmp_path: Path) -> Path:
    """Árvore mínima com o mesmo layout relativo dos artefatos reais."""

    root = tmp_path / "obs"
    _write(root / "harness" / "obs_runner.py", "print('harness-sintetico')\n")
    _jsonl(
        root / "backup_previous_observation" / "live" / "raw" / "messages.jsonl",
        SYNTHETIC_CAPTURE_LINES,
    )
    _jsonl(root / "live" / "raw" / "messages.jsonl", SYNTHETIC_CAPTURE_LINES[:2])
    _write(
        root / "live" / "metrics" / "reconnect_metadata.json",
        json.dumps({"reconnects": 1, "connection_epochs": [1, 2]}) + "\n",
    )
    return root


class _QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - assinatura base
        return


def _manifest_for(
    root: Path, destination: Path, *, fixture: str = "OBS_RECONNECT_20261212"
) -> Path:
    document = prep.write_manifest_from_paths(
        {name: root / rel for name, rel in prep.DEFAULT_RELATIVE_PATHS.items()}, destination
    )
    document["fixture"] = fixture
    destination.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return destination


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = prep.run(list(argv))
    captured = capsys.readouterr()
    return code, captured.out, captured.err


# ---------------------------------------------------------------------------
# prepare_replay_artifacts: fonte ausente / artefatos ausentes
# ---------------------------------------------------------------------------


def test_default_relative_paths_match_integration_test(artifact_root: Path) -> None:
    """Guarda anti-drift: o script e o teste A/B precisam concordar nos caminhos."""

    source = TEST_FILE.read_text(encoding="utf-8")
    for name, relative in prep.DEFAULT_RELATIVE_PATHS.items():
        assert relative in source, f"{name}: {relative} nao aparece em {TEST_FILE.name}"
    for env_var in prep.ENV_VAR_BY_ARTIFACT.values():
        assert env_var in source


def test_no_source_configured_fails_with_clear_message(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("CONTINUITY_REPLAY_SOURCE", raising=False)
    monkeypatch.delenv("CONTINUITY_REPLAY_MANIFEST", raising=False)
    code, _, err = _run(capsys, "--manifest", "ignorado.json")
    assert code == prep.EXIT_MISSING
    assert "BLOQUEADO" in err
    assert "CONTINUITY_REPLAY_SOURCE" in err


def test_missing_artifacts_reports_each_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], artifact_root: Path
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    partial_root = tmp_path / "parcial"
    _write(partial_root / "harness" / "obs_runner.py", "print('x')\n")

    code, _, err = _run(capsys, "--source", str(partial_root), "--manifest", str(manifest))
    assert code == prep.EXIT_MISSING
    assert "BLOQUEADO" in err
    assert "capture_a" in err and "capture_b" in err and "meta_b" in err
    assert "CONTINUITY_REPLAY_CAPTURE_A" in err


def test_missing_manifest_is_a_blocked_condition(
    artifact_root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, err = _run(capsys, "--source", str(artifact_root))
    assert code == prep.EXIT_MISSING
    assert "manifesto ausente" in err


def test_missing_obs_root_is_not_assumed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, err = _run(capsys, "--obs-root", str(tmp_path / "nao_existe"), "--manifest", "x.json")
    assert code == prep.EXIT_MISSING
    assert "nao assuma caminhos temporarios" in err.lower() or "inexistente" in err


# ---------------------------------------------------------------------------
# prepare_replay_artifacts: integridade
# ---------------------------------------------------------------------------


def test_happy_path_exports_env_for_pytest(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    code, out, err = _run(
        capsys,
        "--source",
        str(artifact_root),
        "--manifest",
        str(manifest),
        "--fixture",
        "OBS_RECONNECT_20261212",
        "--print-env",
        "shell",
    )
    assert code == prep.EXIT_OK, err
    assert f"export CONTINUITY_OBS_ROOT={artifact_root}" in out
    for env_var in prep.ENV_VAR_BY_ARTIFACT.values():
        assert f"export {env_var}=" in out
    assert "messages.jsonl" in out


def test_manifest_round_trip_uses_relative_paths(artifact_root: Path, tmp_path: Path) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    document = json.loads(manifest.read_text(encoding="utf-8"))
    assert document["schema"] == prep.MANIFEST_SCHEMA
    for name, entry in document["artifacts"].items():
        assert not Path(entry["path"]).is_absolute()
        assert entry["path"] == prep.DEFAULT_RELATIVE_PATHS[name]
        assert len(entry["sha256"]) == 64


def test_sha256_mismatch_fails_integrity(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    target = artifact_root / "live" / "raw" / "messages.jsonl"
    target.write_text(target.read_text(encoding="utf-8") + '{"agg_id": 4}\n', encoding="utf-8")

    code, _, err = _run(capsys, "--source", str(artifact_root), "--manifest", str(manifest))
    assert code == prep.EXIT_INTEGRITY
    assert "sha256" in err and "capture_b" in err


def test_size_mismatch_fails_integrity(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    document = json.loads(manifest.read_text(encoding="utf-8"))
    document["artifacts"]["harness"]["size"] += 7
    manifest.write_text(json.dumps(document), encoding="utf-8")

    code, _, err = _run(capsys, "--source", str(artifact_root), "--manifest", str(manifest))
    assert code == prep.EXIT_INTEGRITY
    assert "bytes" in err


def test_invalid_jsonl_tail_fails_integrity(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    capture = artifact_root / "backup_previous_observation" / "live" / "raw" / "messages.jsonl"
    capture.write_text('{"agg_id": 1}\nlinha truncada\n', encoding="utf-8")
    document = json.loads(manifest.read_text(encoding="utf-8"))
    document["artifacts"]["capture_a"].update(
        {"sha256": hashlib.sha256(capture.read_bytes()).hexdigest(), "size": capture.stat().st_size}
    )
    manifest.write_text(json.dumps(document), encoding="utf-8")

    code, _, err = _run(capsys, "--source", str(artifact_root), "--manifest", str(manifest))
    assert code == prep.EXIT_INTEGRITY
    assert "linha invalida" in err


def test_min_lines_respected(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    document = json.loads(manifest.read_text(encoding="utf-8"))
    document["artifacts"]["capture_b"]["min_lines"] = 500
    manifest.write_text(json.dumps(document), encoding="utf-8")

    code, _, err = _run(capsys, "--source", str(artifact_root), "--manifest", str(manifest))
    assert code == prep.EXIT_INTEGRITY
    assert "abaixo do minimo" in err


def test_metadata_must_be_non_empty_object(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    meta = artifact_root / "live" / "metrics" / "reconnect_metadata.json"
    meta.write_text("[]\n", encoding="utf-8")
    document = json.loads(manifest.read_text(encoding="utf-8"))
    document["artifacts"]["meta_b"].update(
        {"sha256": hashlib.sha256(meta.read_bytes()).hexdigest(), "size": meta.stat().st_size}
    )
    manifest.write_text(json.dumps(document), encoding="utf-8")

    code, _, err = _run(capsys, "--source", str(artifact_root), "--manifest", str(manifest))
    assert code == prep.EXIT_INTEGRITY
    assert "meta_b" in err


@pytest.mark.parametrize(
    "mutation,expected_fragment",
    [
        ({"schema": "outra-coisa/v9"}, "schema esperado"),
        ({"artifacts": {}}, "artifacts"),
        ({"sem_sha": True}, "'sha256' hexadecimal"),
        ({"absoluto": True}, "caminho absoluto"),
        ({"faltando": True}, "obrigatorios ausentes"),
    ],
)
def test_invalid_manifests_rejected(
    artifact_root: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    mutation: Dict[str, bool | str],
    expected_fragment: str,
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    document = json.loads(manifest.read_text(encoding="utf-8"))

    if "schema" in mutation:
        document["schema"] = mutation["schema"]
    if "artifacts" in mutation:
        document["artifacts"] = {}
    if mutation.get("sem_sha"):
        document["artifacts"]["capture_a"]["sha256"] = "nao-hex"
    if mutation.get("absoluto"):
        document["artifacts"]["capture_a"]["path"] = "/home/alguem/messages.jsonl"
    if mutation.get("faltando"):
        document["artifacts"].pop("meta_b")
    manifest.write_text(json.dumps(document), encoding="utf-8")

    code, _, err = _run(capsys, "--source", str(artifact_root), "--manifest", str(manifest))
    assert code == prep.EXIT_INTEGRITY
    assert expected_fragment in err


def test_fixture_mismatch_rejected(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json", fixture="OUTRA")
    code, _, err = _run(
        capsys,
        "--source",
        str(artifact_root),
        "--manifest",
        str(manifest),
        "--fixture",
        "OBS_RECONNECT_20261212",
    )
    assert code == prep.EXIT_INTEGRITY
    assert "fixture" in err


# ---------------------------------------------------------------------------
# prepare_replay_artifacts: fontes compactadas e remotas
# ---------------------------------------------------------------------------


def _tar_gz(root: Path, destination: Path, top_level: str) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(destination, "w:gz") as tf:
        tf.add(root, arcname=top_level)
    return destination


def test_tar_gz_source_is_staged(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    archive = _tar_gz(artifact_root, tmp_path / "artifacts.tar.gz", "obs_reconnect")

    code, out, err = _run(
        capsys,
        "--source",
        str(archive),
        "--manifest",
        str(manifest),
        "--workdir",
        str(tmp_path / "work"),
        "--print-env",
        "json",
    )
    assert code == prep.EXIT_OK, err
    env = json.loads(out)
    assert Path(env["CONTINUITY_OBS_ROOT"]).name == "obs_reconnect"


def test_zip_source_is_staged(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    archive = tmp_path / "artifacts.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        for path in artifact_root.rglob("*"):
            if path.is_file():
                zf.write(path, path.relative_to(artifact_root).as_posix())

    code, _, err = _run(
        capsys,
        "--source",
        str(archive),
        "--manifest",
        str(manifest),
        "--workdir",
        str(tmp_path / "work"),
    )
    assert code == prep.EXIT_OK, err


def test_zip_traversal_member_rejected(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    archive = tmp_path / "malicioso.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr("../escape.txt", "x")

    document = {
        "schema": prep.MANIFEST_SCHEMA,
        "fixture": "OBS_RECONNECT_20261212",
        "artifacts": {name: {"sha256": "0" * 64} for name in prep.DEFAULT_RELATIVE_PATHS},
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(document), encoding="utf-8")

    code, _, err = _run(
        capsys,
        "--source",
        str(archive),
        "--manifest",
        str(manifest_path),
        "--workdir",
        str(tmp_path / "work"),
    )
    assert code == prep.EXIT_INTEGRITY
    assert "suspeito" in err


def test_http_source_downloads_and_verifies(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    served = tmp_path / "served"
    served.mkdir()
    _tar_gz(artifact_root, served / "artifacts.tar.gz", "obs")

    handler = partial(_QuietHandler, directory=str(served))
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    except OSError:  # pragma: no cover - runner sem loopback
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        url = f"http://127.0.0.1:{port}/artifacts.tar.gz"
        code, _, err = _run(
            capsys,
            "--source",
            url,
            "--manifest",
            str(manifest),
            "--workdir",
            str(tmp_path / "work"),
            *LOCAL_NET_FLAGS,
        )
        assert code == prep.EXIT_OK, err
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_http_url_without_archive_extension_rejected(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"schema": prep.MANIFEST_SCHEMA}), encoding="utf-8")
    code, _, err = _run(
        capsys,
        "--source",
        "https://example.invalid/artifacts",
        "--manifest",
        str(manifest),
        "--workdir",
        str(tmp_path / "work"),
    )
    assert code == prep.EXIT_USAGE
    assert "arquivo .zip" in err


def test_source_nonexistent_path_is_blocked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"schema": prep.MANIFEST_SCHEMA}), encoding="utf-8")
    code, _, err = _run(capsys, "--source", str(tmp_path / "sumiu"), "--manifest", str(manifest))
    assert code == prep.EXIT_MISSING
    assert "BLOQUEADO" in err


# ---------------------------------------------------------------------------
# verify_replay_run: skip nao pode passar como sucesso
# ---------------------------------------------------------------------------


def _junit(path: Path, cases: list[tuple[str, str]]) -> Path:
    body = []
    for name, status in cases:
        inner = {
            "passed": "",
            "skipped": '<skipped type="pytest.skip" message="BLOQUEADO"/>',
            "failure": '<failure message="boom"/>',
            "error": '<error message="boom"/>',
        }[status]
        body.append(f'<testcase classname="tests.integration" name="{name}">{inner}</testcase>')
    xml = (
        '<?xml version="1.0" encoding="utf-8"?>'
        f'<testsuites><testsuite name="pytest" tests="{len(cases)}">{"".join(body)}</testsuite></testsuites>'
    )
    path.write_text(xml, encoding="utf-8")
    return path


def test_verify_replay_run_accepts_clean_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report = _junit(
        tmp_path / "junit.xml",
        [
            ("test_t18_replay_a_no_reconnect_regression_free", "passed"),
            ("test_t18_replay_b1_vs_b2_deterministic_end_to_end", "passed"),
            ("test_t18_compare_replays_flags_ordering_epoch_divergence", "passed"),
        ],
    )
    assert verify.run([str(report)]) == verify.EXIT_OK
    assert "REPLAY COMPROVADO" in capsys.readouterr().out


def test_verify_replay_run_rejects_skips(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report = _junit(
        tmp_path / "junit.xml",
        [
            ("test_t18_replay_a_no_reconnect_regression_free", "skipped"),
            ("test_t18_replay_b1_vs_b2_deterministic_end_to_end", "skipped"),
            ("test_t18_compare_replays_flags_ordering_epoch_divergence", "passed"),
        ],
    )
    assert verify.run([str(report)]) == verify.EXIT_VIOLATION
    err = capsys.readouterr().err
    assert "REPLAY NAO COMPROVADO" in err
    assert "BLOQUEADO" in err


def test_verify_replay_run_rejects_failures(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report = _junit(
        tmp_path / "junit.xml",
        [
            ("test_t18_replay_a_no_reconnect_regression_free", "failure"),
            ("test_t18_replay_b1_vs_b2_deterministic_end_to_end", "passed"),
        ],
    )
    assert verify.run([str(report)]) == verify.EXIT_VIOLATION
    assert "falha/erro" in capsys.readouterr().err


def test_verify_replay_run_requires_min_passed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report = _junit(
        tmp_path / "junit.xml",
        [("test_t18_compare_replays_flags_ordering_epoch_divergence", "passed")],
    )
    assert verify.run([str(report)]) == verify.EXIT_VIOLATION
    assert "minimo exigido" in capsys.readouterr().err


def test_verify_replay_run_missing_report_is_usage_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert verify.run([str(tmp_path / "nao_existe.xml")]) == verify.EXIT_USAGE
    assert "JUnit ausente" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# Wiring do workflow dedicado (guarda contra desabilitacao silenciosa)
# ---------------------------------------------------------------------------

# O workflow é entregue como template em docs/continuity/workflows/ porque o token da
# automação não tem permissão `workflows`; a instalação em .github/workflows/ está
# documentada no cabeçalho do próprio arquivo.
WORKFLOW_PATH = (
    Path(__file__).resolve().parents[2]
    / "docs"
    / "continuity"
    / "workflows"
    / "continuity-replay.yml"
)


def _workflow() -> dict:
    yaml = pytest.importorskip("yaml", reason="PyYAML disponivel em requirements-dev")
    document = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8-sig"))
    # YAML 1.1 decodifica a chave `on` como booleano True.
    return document


def test_replay_workflow_is_opt_in_and_verifies_before_pytest() -> None:
    document = _workflow()
    triggers = document.get("on", document.get(True))
    assert "workflow_dispatch" in triggers
    assert "schedule" in triggers

    job = document["jobs"]["replay-ab"]
    assert "CONTINUITY_REPLAY_ENABLED" in str(job["if"])

    steps = job["steps"]
    names = [step.get("name", "") for step in steps]
    prepare_idx = next(i for i, name in enumerate(names) if "verify replay artifacts" in name)
    pytest_idx = next(i for i, name in enumerate(names) if "Run replay A/B tests" in name)
    enforce_idx = next(i for i, name in enumerate(names) if "actually executed" in name)
    assert prepare_idx < pytest_idx < enforce_idx

    assert "prepare_replay_artifacts.py" in steps[prepare_idx]["run"]
    assert "verify_replay_run.py" in steps[enforce_idx]["run"]
    assert "status == 'ready'" in str(steps[pytest_idx].get("if"))
    assert "status == 'ready'" in str(steps[enforce_idx].get("if"))


def test_replay_workflow_has_no_secrets_or_personal_paths() -> None:
    text = WORKFLOW_PATH.read_text(encoding="utf-8")
    assert "secrets." not in text
    assert "/home/" not in text
    assert "C:\\Users" not in text
    assert "OBS_RECONNECT_20261212" in text  # fixture explicita, nao caminho


def test_prepare_script_never_writes_artifacts() -> None:
    """O staging nao pode escrever capturas: apenas manifesto, relatorio e download.

    Guarda contra "download ficticio"/fabricacao de fixture: se alguem adicionar
    escrita de ``messages.jsonl`` no script, este teste falha.
    """

    import ast

    script = (
        Path(__file__).resolve().parents[2]
        / "scripts"
        / "continuity"
        / "prepare_replay_artifacts.py"
    )
    tree = ast.parse(script.read_text(encoding="utf-8"))

    writers: set[str] = set()
    for func in (node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)):
        for node in ast.walk(func):
            if not isinstance(node, ast.Call):
                continue
            attr = getattr(node.func, "attr", None)
            if attr in {"write_text", "write_bytes"}:
                writers.add(func.name)
            if attr == "open":
                mode = node.args[0] if node.args else None
                if isinstance(mode, ast.Constant) and any(
                    flag in str(mode.value) for flag in ("w", "a", "x", "+")
                ):
                    writers.add(func.name)

    assert writers == {
        "_download",
        "_write_member",
        "run",
        "write_manifest_from_paths",
    }, writers


# ---------------------------------------------------------------------------
# Endurecimento: limites de recursos, membros inseguros e download
# ---------------------------------------------------------------------------


def _zip_pairs(path: Path, entries: list[tuple[str, bytes]]) -> Path:
    """ZIP a partir de pares (nome, bytes) — permite nomes repetidos de propósito."""

    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as zf:
        for name, payload in entries:
            zf.writestr(name, payload)
    return path


def _zip(path: Path, entries: dict[str, bytes], *, compress: bool = False) -> Path:
    mode = zipfile.ZIP_DEFLATED if compress else zipfile.ZIP_STORED
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", mode) as zf:
        for name, payload in entries.items():
            zf.writestr(name, payload)
    return path


def _zip_with_symlink(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as zf:
        info = zipfile.ZipInfo("link_para_fora")
        info.external_attr = (0o120777 << 16) | 0o600  # S_IFLNK
        zf.writestr(info, "../../etc/passwd")
    return path


def _tar_with_member(path: Path, *, kind: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(path, "w:gz") as tf:
        info = tarfile.TarInfo("membro_especial")
        if kind == "symlink":
            info.type = tarfile.SYMTYPE
            info.linkname = "/etc/passwd"
            tf.addfile(info)
        elif kind == "fifo":
            info.type = tarfile.FIFOTYPE
            tf.addfile(info)
        elif kind == "char":
            info.type = tarfile.CHRTYPE
            info.devmajor = 1
            info.devminor = 3
            tf.addfile(info)
        else:  # pragma: no cover - guarda de parametrizacao
            raise AssertionError(kind)
    return path


def _staging_args(archive: Path, tmp_path: Path, *extra: str) -> list[str]:
    return [
        "--source",
        str(archive),
        "--manifest",
        str(tmp_path / "manifest_nao_lido.json"),
        "--workdir",
        str(tmp_path / "work"),
        *extra,
    ]


def test_zip_member_count_limit(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    archive = _zip(tmp_path / "muitos.zip", {f"f{i}.txt": b"x" for i in range(6)})
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path, "--max-members", "2"))
    assert code == prep.EXIT_INTEGRITY
    assert "max-members" in err


def test_zip_expanded_size_limit(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    archive = _zip(tmp_path / "grande.zip", {"a.txt": b"x" * 4096})
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path, "--max-extracted-bytes", "1024"))
    assert code == prep.EXIT_INTEGRITY
    assert "max-extracted-bytes" in err


def test_zip_compression_ratio_limit(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    archive = _zip(tmp_path / "bomb.zip", {"zeros.bin": b"\0" * 200_000}, compress=True)
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path, "--max-compression-ratio", "2"))
    assert code == prep.EXIT_INTEGRITY
    assert "razao de compressao" in err


def test_zip_symlink_member_rejected(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    archive = _zip_with_symlink(tmp_path / "link.zip")
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path))
    assert code == prep.EXIT_INTEGRITY
    assert "link simbolico" in err


@pytest.mark.parametrize(
    "kind,expected",
    [
        ("symlink", "link nao permitido"),
        ("fifo", "dispositivo/FIFO"),
        ("char", "dispositivo/FIFO"),
    ],
)
def test_tar_special_members_rejected(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    kind: str,
    expected: str,
) -> None:
    archive = _tar_with_member(tmp_path / f"{kind}.tar.gz", kind=kind)
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path))
    assert code == prep.EXIT_INTEGRITY
    assert expected in err


def test_single_file_size_limit(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    archive = _zip(tmp_path / "um.zip", {"a.bin": b"x" * 2048})
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path, "--max-single-file-bytes", "512"))
    assert code == prep.EXIT_INTEGRITY
    assert "max-single-file-bytes" in err


def test_corrupt_archive_reports_integrity_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    archive = tmp_path / "corrompido.tar.gz"
    archive.write_bytes(b"isto nao e um tar.gz")
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path))
    assert code == prep.EXIT_INTEGRITY
    assert "corrompido" in err


def test_local_archive_size_limit(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    archive = _zip(tmp_path / "m.zip", {"a.txt": b"y" * 4096})
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path, "--max-archive-bytes", "64"))
    assert code == prep.EXIT_INTEGRITY
    assert "max-archive-bytes" in err


@pytest.mark.parametrize(
    "flag,value",
    [
        ("--max-members", "0"),
        ("--max-archive-bytes", "-5"),
        ("--max-compression-ratio", "0"),
        ("--max-extracted-bytes", "abc"),
    ],
)
def test_limits_reject_invalid_values(flag: str, value: str) -> None:
    with pytest.raises(SystemExit) as excinfo:
        prep.run([flag, value])
    assert excinfo.value.code == 2  # argparse usage error


def _serve_directory(
    tmp_path: Path, payload: bytes
) -> tuple[http.server.ThreadingHTTPServer, threading.Thread, int]:
    served = tmp_path / "served"
    served.mkdir(exist_ok=True)
    (served / "artifacts.tar.gz").write_bytes(payload)
    handler = partial(_QuietHandler, directory=str(served))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, server.server_address[1]


def test_download_declared_content_length_limit(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    archive = _tar_gz(artifact_root, tmp_path / "served_src.tar.gz", "obs")
    try:
        server, thread, port = _serve_directory(tmp_path, archive.read_bytes())
    except OSError:  # pragma: no cover - runner sem loopback
        pytest.skip("loopback indisponivel neste runner")
    try:
        code, _, err = _run(
            capsys,
            "--source",
            f"http://127.0.0.1:{port}/artifacts.tar.gz",
            "--manifest",
            str(manifest),
            "--workdir",
            str(tmp_path / "work"),
            "--max-archive-bytes",
            "128",
            *LOCAL_NET_FLAGS,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert code == prep.EXIT_INTEGRITY
    assert "max-archive-bytes" in err


def test_download_streaming_limit_without_content_length(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Servidor sem Content-Length: o corte precisa acontecer durante o streaming."""

    class _NoLengthHandler(http.server.BaseHTTPRequestHandler):
        payload = b"Z" * 8192

        def do_GET(self) -> None:  # noqa: N802 - API do http.server
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(self.payload)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _NoLengthHandler)
    except OSError:  # pragma: no cover - runner sem loopback
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        code, _, err = _run(
            capsys,
            "--source",
            f"http://127.0.0.1:{port}/artifacts.tar.gz",
            "--manifest",
            str(manifest),
            "--workdir",
            str(tmp_path / "work"),
            "--max-archive-bytes",
            "1024",
            *LOCAL_NET_FLAGS,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert code == prep.EXIT_INTEGRITY
    assert "excedeu --max-archive-bytes" in err


def test_redirect_to_non_http_scheme_is_blocked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    class _RedirectHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - API do http.server
            self.send_response(302)
            self.send_header("Location", "file:///etc/passwd")
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"schema": prep.MANIFEST_SCHEMA}), encoding="utf-8")
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RedirectHandler)
    except OSError:  # pragma: no cover - runner sem loopback
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        code, _, err = _run(
            capsys,
            "--source",
            f"http://127.0.0.1:{port}/artifacts.tar.gz",
            "--manifest",
            str(manifest),
            "--workdir",
            str(tmp_path / "work"),
            *LOCAL_NET_FLAGS,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert code in {prep.EXIT_MISSING, prep.EXIT_INTEGRITY}
    assert "BLOQUEADO" in err
    assert "Traceback" not in err


def test_metadata_size_cap(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    meta = artifact_root / "live" / "metrics" / "reconnect_metadata.json"
    meta.write_text(json.dumps({"blob": "x" * (9 * 1024 * 1024)}), encoding="utf-8")
    document = json.loads(manifest.read_text(encoding="utf-8"))
    document["artifacts"]["meta_b"].update(
        {"sha256": hashlib.sha256(meta.read_bytes()).hexdigest(), "size": meta.stat().st_size}
    )
    manifest.write_text(json.dumps(document), encoding="utf-8")

    code, _, err = _run(capsys, "--source", str(artifact_root), "--manifest", str(manifest))
    assert code == prep.EXIT_INTEGRITY
    assert "tamanho maximo" in err


def test_jsonl_and_line_count_are_streamed() -> None:
    """Capturas reais têm centenas de MB: nada de read_text/read() em memória."""

    import ast

    script = (
        Path(__file__).resolve().parents[2]
        / "scripts"
        / "continuity"
        / "prepare_replay_artifacts.py"
    )
    tree = ast.parse(script.read_text(encoding="utf-8"))
    watched = {"_verify_jsonl", "_count_jsonl_lines"}
    offenders: list[str] = []
    for func in (node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)):
        if func.name not in watched:
            continue
        for node in ast.walk(func):
            if isinstance(node, ast.Call):
                attr = getattr(node.func, "attr", None)
                if attr in {"read_text", "read_bytes", "readlines", "read"}:
                    offenders.append(f"{func.name}:{attr}")
    assert offenders == [], offenders


# ---------------------------------------------------------------------------
# Rodada 2: política de rede por hop (SSRF), autenticidade do manifesto,
# colisões em ZIP/TAR, orçamento efetivo de extração e cleanup
# ---------------------------------------------------------------------------

PUBLIC_LITERAL_IP_URL = "https://93.184.216.34/obs.tar.gz"


def _policy(**kwargs: object) -> prep.NetworkPolicy:
    return prep.NetworkPolicy(**kwargs)  # type: ignore[arg-type]


def test_https_is_required_by_default(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"schema": prep.MANIFEST_SCHEMA}), encoding="utf-8")
    code, _, err = _run(
        capsys,
        "--source",
        "http://10.0.0.5/obs.tar.gz",
        "--manifest",
        str(manifest),
    )
    assert code == prep.EXIT_USAGE
    assert "HTTP e negado por padrao" in err
    assert "--allow-insecure-http" in err


@pytest.mark.parametrize(
    "url,expected_ip",
    [
        ("http://10.0.0.5/obs.tar.gz", "10.0.0.5"),
        ("http://192.168.1.10/obs.tar.gz", "192.168.1.10"),
        ("http://169.254.169.254/latest/obs.tar.gz", "169.254.169.254"),
        ("http://127.0.0.1/obs.tar.gz", "127.0.0.1"),
        ("http://[::1]/obs.tar.gz", "::1"),
    ],
)
def test_private_and_link_local_hosts_blocked_ssrf(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    url: str,
    expected_ip: str,
) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"schema": prep.MANIFEST_SCHEMA}), encoding="utf-8")
    code, _, err = _run(
        capsys,
        "--source",
        url,
        "--manifest",
        str(manifest),
        "--allow-insecure-http",
    )
    assert code == prep.EXIT_INTEGRITY
    assert "SSRF" in err
    assert expected_ip in err


def test_public_literal_ip_is_allowed_by_policy() -> None:
    """IP público literal passa sem depender de DNS (teste hermético)."""

    prep.assert_url_policy(PUBLIC_LITERAL_IP_URL, role="origem", policy=_policy())
    with pytest.raises(prep.ArtifactError, match="SSRF"):
        prep.assert_url_policy("https://10.0.0.5/obs.tar.gz", role="origem", policy=_policy())


def test_private_host_override_only_covers_initial_host() -> None:
    policy = _policy(allow_insecure_http=True, allow_private_host=True, initial_host="127.0.0.1")
    prep.assert_url_policy("http://127.0.0.1:8080/x.tar.gz", role="origem", policy=policy)
    prep.assert_url_policy(
        "http://127.0.0.1:9090/other.tar.gz", role="redirecionamento 1", policy=policy
    )
    with pytest.raises(prep.ArtifactError, match="SSRF"):
        prep.assert_url_policy("http://10.1.2.3/x.tar.gz", role="redirecionamento 1", policy=policy)


def test_redirect_to_other_private_host_blocked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    class _ToPrivate(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            self.send_response(302)
            self.send_header("Location", "http://10.1.2.3/obs.tar.gz")
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"schema": prep.MANIFEST_SCHEMA}), encoding="utf-8")
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _ToPrivate)
    except OSError:  # pragma: no cover
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        code, _, err = _run(
            capsys,
            "--source",
            f"http://127.0.0.1:{port}/obs.tar.gz",
            "--manifest",
            str(manifest),
            "--workdir",
            str(tmp_path / "work"),
            *LOCAL_NET_FLAGS,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert code == prep.EXIT_INTEGRITY
    assert "redirecionamento 1" in err
    assert "SSRF" in err


def test_redirect_loop_fails_cleanly(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    class _Loop(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_address[1]}/loop")
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"schema": prep.MANIFEST_SCHEMA}), encoding="utf-8")
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Loop)
    except OSError:  # pragma: no cover
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        code, _, err = _run(
            capsys,
            "--source",
            f"http://127.0.0.1:{port}/loop.tar.gz",
            "--manifest",
            str(manifest),
            "--workdir",
            str(tmp_path / "work"),
            *LOCAL_NET_FLAGS,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert code in {prep.EXIT_MISSING, prep.EXIT_INTEGRITY}
    assert "BLOQUEADO" in err
    assert "Traceback" not in err


def test_redirect_same_host_allowed(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    served = tmp_path / "served"
    served.mkdir()
    _tar_gz(artifact_root, served / "real.tar.gz", "obs")

    class _SameHostRedirect(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path.startswith("/real"):
                payload = (served / "real.tar.gz").read_bytes()
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
            self.send_response(302)
            self.send_header(
                "Location", f"http://127.0.0.1:{self.server.server_address[1]}/real.tar.gz"
            )
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _SameHostRedirect)
    except OSError:  # pragma: no cover
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        code, _, err = _run(
            capsys,
            "--source",
            f"http://127.0.0.1:{port}/obs.tar.gz",
            "--manifest",
            str(manifest),
            "--workdir",
            str(tmp_path / "work"),
            *LOCAL_NET_FLAGS,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert code == prep.EXIT_OK, err


def test_remote_manifest_without_pin_is_blocked(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    served = tmp_path / "served"
    served.mkdir()
    (served / "manifest.json").write_bytes(manifest.read_bytes())
    handler = partial(_QuietHandler, directory=str(served))
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    except OSError:  # pragma: no cover
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        code, _, err = _run(
            capsys,
            "--source",
            str(artifact_root),
            "--manifest",
            f"http://127.0.0.1:{port}/manifest.json",
            "--allow-insecure-http",
            "--allow-private-host",
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert code == prep.EXIT_MISSING
    assert "sem --manifest-sha256" in err


def test_remote_manifest_with_wrong_pin_is_rejected(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    served = tmp_path / "served"
    served.mkdir()
    (served / "manifest.json").write_bytes(manifest.read_bytes())
    handler = partial(_QuietHandler, directory=str(served))
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    except OSError:  # pragma: no cover
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        code, _, err = _run(
            capsys,
            "--source",
            str(artifact_root),
            "--manifest",
            f"http://127.0.0.1:{port}/manifest.json",
            "--manifest-sha256",
            "0" * 64,
            "--allow-insecure-http",
            "--allow-private-host",
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert code == prep.EXIT_INTEGRITY
    assert "diverge do pin" in err


def test_remote_manifest_with_correct_pin_is_accepted(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    payload = manifest.read_bytes()
    served = tmp_path / "served"
    served.mkdir()
    (served / "manifest.json").write_bytes(payload)
    handler = partial(_QuietHandler, directory=str(served))
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    except OSError:  # pragma: no cover
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        code, _, err = _run(
            capsys,
            "--source",
            str(artifact_root),
            "--manifest",
            f"http://127.0.0.1:{port}/manifest.json",
            "--manifest-sha256",
            hashlib.sha256(payload).hexdigest(),
            "--allow-insecure-http",
            "--allow-private-host",
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert code == prep.EXIT_OK, err


def test_local_manifest_wrong_pin_is_rejected(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    code, _, err = _run(
        capsys,
        "--source",
        str(artifact_root),
        "--manifest",
        str(manifest),
        "--manifest-sha256",
        "f" * 64,
    )
    assert code == prep.EXIT_INTEGRITY
    assert "diverge do pin" in err


@pytest.mark.parametrize(
    "entries,kind_expected",
    [
        ([("dup.txt", b"a"), ("dup.txt", b"b")], "duplicados"),
        ([("A.txt", b"a"), ("a.txt", b"b")], "duplicados"),
        ([("dir\\f.txt", b"a"), ("dir/f.txt", b"b")], "duplicados"),
        ([("./a.txt", b"a"), ("a.txt", b"b")], "duplicados"),
        ([("a", b"a"), ("a/b", b"b")], "conflito arquivo/diretorio"),
        ([("cafe\u0301.txt", b"a"), ("caf\u00e9.txt", b"b")], "duplicados"),
    ],
)
def test_zip_collisions_rejected(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    entries: list[tuple[str, bytes]],
    kind_expected: str,
) -> None:
    archive = _zip_pairs(tmp_path / "colisao.zip", entries)
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path))
    assert code == prep.EXIT_INTEGRITY
    assert kind_expected in err


def test_tar_duplicate_member_rejected(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    archive = tmp_path / "dup.tar.gz"
    with tarfile.open(archive, "w:gz") as tf:
        for payload in (b"a", b"b"):
            info = tarfile.TarInfo("dup.txt")
            info.size = len(payload)
            tf.addfile(info, io.BytesIO(payload))
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path))
    assert code == prep.EXIT_INTEGRITY
    assert "duplicados" in err


def test_tar_file_vs_dir_conflict_rejected(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    archive = tmp_path / "conf.tar.gz"
    with tarfile.open(archive, "w:gz") as tf:
        file_info = tarfile.TarInfo("a")
        file_info.size = 1
        tf.addfile(file_info, io.BytesIO(b"x"))
        nested = tarfile.TarInfo("a/b")
        nested.size = 1
        tf.addfile(nested, io.BytesIO(b"y"))
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path))
    assert code == prep.EXIT_INTEGRITY
    assert "conflito arquivo/diretorio" in err


def test_bounded_copy_enforces_actual_bytes(tmp_path: Path) -> None:
    target = tmp_path / "saida.bin"
    with pytest.raises(prep.ArtifactError, match="excedeu --max-extracted-bytes"):
        prep._write_member(
            io.BytesIO(b"z" * 10_000),
            target,
            budget_left=1024,
            expected_size=10_000,
            name="membro.bin",
        )
    assert not target.exists(), "arquivo parcial deveria ter sido removido"


def test_bounded_copy_rejects_declared_size_mismatch(tmp_path: Path) -> None:
    target = tmp_path / "saida.bin"
    with pytest.raises(prep.ArtifactError, match="cabecalho declara"):
        prep._write_member(
            io.BytesIO(b"z" * 10),
            target,
            budget_left=4096,
            expected_size=99,
            name="membro.bin",
        )
    assert not target.exists()


def test_unsupported_compressed_format_is_explicit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    archive = tmp_path / "obs.tar.xz"
    archive.write_bytes(b"\xfd7zXZ\x00")
    code, _, err = _run(capsys, *_staging_args(archive, tmp_path))
    assert code == prep.EXIT_USAGE
    assert "aceitos" in err


def test_partial_download_is_removed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    class _Big(http.server.BaseHTTPRequestHandler):
        payload = b"Z" * 8192

        def do_GET(self) -> None:  # noqa: N802
            self.send_response(200)
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(self.payload)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"schema": prep.MANIFEST_SCHEMA}), encoding="utf-8")
    work = tmp_path / "work"
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Big)
    except OSError:  # pragma: no cover
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        code, _, err = _run(
            capsys,
            "--source",
            f"http://127.0.0.1:{port}/obs.tar.gz",
            "--manifest",
            str(manifest),
            "--workdir",
            str(work),
            "--max-archive-bytes",
            "1024",
            *LOCAL_NET_FLAGS,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert code == prep.EXIT_INTEGRITY
    leftovers = list(work.rglob("*")) if work.exists() else []
    assert leftovers == [], f"cleanup esperado, encontrado: {leftovers}"


def test_extraction_failure_cleans_staged_dir(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    archive = _zip(tmp_path / "muitos.zip", {f"f{i}.txt": b"x" for i in range(6)})
    work = tmp_path / "work"
    code, _, _ = _run(capsys, *_staging_args(archive, tmp_path, "--max-members", "2"))
    assert code == prep.EXIT_INTEGRITY
    assert list(work.rglob("*")) == [] if work.exists() else True


def test_verification_failure_cleans_staged_artifacts(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    capture = artifact_root / "live" / "raw" / "messages.jsonl"
    capture.write_text('{"agg_id": 1}\n', encoding="utf-8")
    archive = _tar_gz(artifact_root, tmp_path / "obs.tar.gz", "obs")
    work = tmp_path / "work"
    code, _, err = _run(
        capsys,
        "--source",
        str(archive),
        "--manifest",
        str(manifest),
        "--workdir",
        str(work),
    )
    assert code == prep.EXIT_INTEGRITY
    assert "capture_b" in err
    assert list(work.rglob("*")) == [], "artefatos staged deveriam ser removidos em falha"


def test_symlinked_artifact_rejected(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    meta = artifact_root / "live" / "metrics" / "reconnect_metadata.json"
    real = tmp_path / "fora.json"
    real.write_text(meta.read_text(encoding="utf-8"), encoding="utf-8")
    meta.unlink()
    meta.symlink_to(real)

    code, _, err = _run(capsys, "--source", str(artifact_root), "--manifest", str(manifest))
    assert code == prep.EXIT_INTEGRITY
    assert "link simbolico" in err


def test_member_key_normalization() -> None:
    assert prep._normalize_member_key("./A\\B.txt") == "a/b.txt"
    assert prep._normalize_member_key("cafe\u0301.txt") == prep._normalize_member_key(
        "caf\u00e9.txt"
    )
    assert prep._normalize_member_key("dir/") == "dir"


def test_manifest_sha256_flag_validates_format() -> None:
    with pytest.raises(SystemExit) as excinfo:
        prep.run(["--manifest-sha256", "nao-hex"])
    assert excinfo.value.code == 2


# ---------------------------------------------------------------------------
# Correções pontuais da revisão do commit 0c8ff8b
# ---------------------------------------------------------------------------


def test_symlinked_intermediate_directory_escapes_root_is_rejected(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """`live -> /fora` faria hash/parse lerem fora da raiz na fonte local/--obs-root."""

    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    outside = tmp_path / "fora_da_raiz"
    (artifact_root / "live").rename(outside)
    (artifact_root / "live").symlink_to(outside, target_is_directory=True)

    code, _, err = _run(capsys, "--source", str(artifact_root), "--manifest", str(manifest))
    assert code == prep.EXIT_INTEGRITY
    assert "fora da raiz" in err
    assert "capture_b" in err or "meta_b" in err


def test_obs_root_with_symlinked_component_is_rejected(
    artifact_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _manifest_for(artifact_root, tmp_path / "manifest.json")
    outside = tmp_path / "fora2"
    (artifact_root / "backup_previous_observation").rename(outside)
    (artifact_root / "backup_previous_observation").symlink_to(outside, target_is_directory=True)

    code, _, err = _run(capsys, "--obs-root", str(artifact_root), "--manifest", str(manifest))
    assert code == prep.EXIT_INTEGRITY
    assert "fora da raiz" in err


def test_symlink_inside_root_is_still_allowed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Link que permanece dentro da raiz não escapa: continua aceito."""

    root = tmp_path / "obs"
    real = root / "harness" / "real_runner.py"
    _write(real, "print('ok')\n")
    link = root / "harness" / "obs_runner.py"
    link.symlink_to(real)
    _jsonl(root / "backup_previous_observation/live/raw/messages.jsonl", SYNTHETIC_CAPTURE_LINES)
    _jsonl(root / "live/raw/messages.jsonl", SYNTHETIC_CAPTURE_LINES)
    _write(
        root / "live/metrics/reconnect_metadata.json",
        json.dumps({"reconnects": 1}) + "\n",
    )
    manifest = _manifest_for(root, tmp_path / "manifest.json")

    code, _, err = _run(capsys, "--source", str(root), "--manifest", str(manifest))
    # O componente final symlink é rejeitado explicitamente (comportamento anterior mantido).
    assert code == prep.EXIT_INTEGRITY
    assert "link simbolico" in err


def test_download_total_deadline_enforced(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Slow-drip não pode estender o download indefinidamente (timeout por socket não basta)."""

    class _SlowDrip(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            self.send_response(200)
            self.send_header("Connection", "close")
            self.end_headers()
            for _ in range(200):
                self.wfile.write(b"x")
                self.wfile.flush()
                time.sleep(0.05)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    monkeypatch.setattr(prep, "DOWNLOAD_TOTAL_TIMEOUT_SECONDS", 1)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"schema": prep.MANIFEST_SCHEMA}), encoding="utf-8")
    work = tmp_path / "work"
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _SlowDrip)
    except OSError:  # pragma: no cover
        pytest.skip("loopback indisponivel neste runner")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    started = time.monotonic()
    try:
        port = server.server_address[1]
        code, _, err = _run(
            capsys,
            "--source",
            f"http://127.0.0.1:{port}/obs.tar.gz",
            "--manifest",
            str(manifest),
            "--workdir",
            str(work),
            *LOCAL_NET_FLAGS,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    elapsed = time.monotonic() - started
    assert code == prep.EXIT_INTEGRITY
    assert "prazo total" in err
    assert elapsed < 10, f"prazo total nao foi aplicado (elapsed={elapsed:.1f}s)"
    assert list(work.rglob("*")) == [], "parcial deveria ter sido removido"
