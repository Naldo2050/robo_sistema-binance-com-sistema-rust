from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from scripts.ci import check_diff_ruff as gate  # noqa: E402


def completed(rc=0, stdout="", stderr=""):
    return subprocess.CompletedProcess(args=[], returncode=rc, stdout=stdout, stderr=stderr)


def diagnostic(filename, row=2, code="F401"):
    return {
        "filename": str(filename),
        "location": {"row": row, "column": 1},
        "code": code,
        "message": "diagnostico de teste",
    }


def ruff_json(items):
    return json.dumps(items, ensure_ascii=False)


def make_diff(modified):
    chunks = []
    for rel, lines in modified.items():
        chunks.append(f"+++ b/{rel}\n")
        for row in sorted(lines):
            chunks.append(f"@@ -{row} +{row} @@\n")
    return "".join(chunks)


class ProcessDouble:
    def __init__(
        self,
        *,
        diff_result,
        ls_result,
        deleted_result,
        show_result,
        ruff_result,
        git_exception=None,
        ls_exception=None,
        ruff_exception=None,
    ):
        self.diff_result = diff_result
        self.ls_result = ls_result
        self.deleted_result = deleted_result
        self.show_result = show_result
        self.ruff_result = ruff_result
        self.git_exception = git_exception
        self.ls_exception = ls_exception
        self.ruff_exception = ruff_exception
        self.calls = []

    def __call__(self, cmd, **kwargs):
        cmd = list(cmd)
        self.calls.append((cmd, kwargs))
        if cmd[0] == "git" and "ls-files" in cmd:
            if self.ls_exception is not None:
                raise self.ls_exception
            return self.ls_result
        if cmd[0] == "git" and "diff" in cmd:
            if self.git_exception is not None:
                raise self.git_exception
            if "--name-only" in cmd:
                return self.deleted_result
            return self.diff_result
        if "check" in cmd and (
            "--show-files" in cmd or "--output-format=json" in cmd
        ):
            if self.ruff_exception is not None:
                raise self.ruff_exception
            if "--show-files" in cmd:
                return self.show_result
            return self.ruff_result
        raise AssertionError(f"Comando inesperado: {cmd}")


def invoke(
    tmp_path,
    capsys,
    *,
    modified=None,
    files=None,
    diff_text=None,
    untracked=(),
    deleted=(),
    ruff_result=None,
    show_files=None,
    diff_result=None,
    ls_result=None,
    git_exception=None,
    ls_exception=None,
    ruff_exception=None,
    select=None,
    ignore=None,
    head="HEAD",
):
    root = tmp_path / "repo"
    root.mkdir()
    if modified is None:
        modified = {"pkg/mod.py": {2}}
    if files is None:
        files = {
            rel: "".join(f"linha {row}\n" for row in range(1, 8))
            for rel in modified
        }
    for rel, content in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    if diff_text is None:
        diff_text = make_diff(modified)
    if ruff_result is None:
        ruff_result = completed(0, "[]")
    if show_files is None:
        show_files = [str(root / rel) for rel in files if rel.endswith(".py")]
    show_result = completed(0, "".join(f"{path}\n" for path in show_files))
    if diff_result is None:
        diff_result = completed(0, diff_text)
    if ls_result is None:
        ls_stdout = "\0".join(untracked) + ("\0" if untracked else "")
        ls_result = completed(0, ls_stdout)
    deleted_stdout = "\0".join(deleted) + ("\0" if deleted else "")
    double = ProcessDouble(
        diff_result=diff_result,
        ls_result=ls_result,
        deleted_result=completed(0, deleted_stdout),
        show_result=show_result,
        ruff_result=ruff_result,
        git_exception=git_exception,
        ls_exception=ls_exception,
        ruff_exception=ruff_exception,
    )
    with (
        patch.object(gate, "_resolve_repo_root", return_value=root),
        patch.object(gate.subprocess, "run", side_effect=double),
    ):
        rc = gate.run_ruff_incremental(
            base="base-sha",
            head=head,
            select=select,
            ignore=ignore,
            ruff_bin="ruff-double",
        )
    captured = capsys.readouterr()
    return SimpleNamespace(
        rc=rc,
        stdout=captured.out,
        stderr=captured.err,
        calls=double.calls,
        root=root,
    )


def assert_state(result, rc, state):
    assert result.rc == rc
    assert f"ESTADO={state}" in result.stdout + result.stderr


def test_01_ruff_clean_is_pass(tmp_path, capsys):
    result = invoke(tmp_path, capsys, ruff_result=completed(0, "[]"))
    assert_state(result, 0, "PASS")
    assert "TOTAL_RAW=0 NEW_VIOLATIONS=0 LEGACY_VIOLATIONS=0" in result.stdout


@pytest.mark.parametrize(
    ("scenario", "row", "expected_rc", "expected_state"),
    [("02", 2, 1, "FAIL"), ("03", 1, 0, "PASS_INCREMENTAL")],
    ids=["02-new-violation", "03-legacy-only"],
)
def test_02_03_new_and_legacy_states(
    tmp_path, capsys, scenario, row, expected_rc, expected_state
):
    assert scenario in {"02", "03"}
    root = tmp_path / "repo"
    payload = [diagnostic(root / "pkg/mod.py", row=row)]
    result = invoke(
        tmp_path,
        capsys,
        ruff_result=completed(1, ruff_json(payload)),
    )
    assert_state(result, expected_rc, expected_state)
    assert "TOTAL_RAW=1" in result.stdout


@pytest.mark.parametrize(
    ("scenario", "rc", "payload_kind"),
    [
        ("04", 2, "empty"),
        ("05", 2, "legacy"),
        ("06", 2, "new"),
        ("07", 1, "empty"),
        ("08", 0, "empty"),
        ("09", 0, "none"),
        ("10", 1, "malformed"),
        ("11", 1, "object"),
        ("12", 1, "null"),
        ("13", 1, "scalar-item"),
    ],
    ids=[
        "04-rc2-empty",
        "05-rc2-legacy-json",
        "06-rc2-new-json",
        "07-rc1-empty",
        "08-rc0-empty",
        "09-stdout-none",
        "10-malformed-json",
        "11-json-object",
        "12-json-null",
        "13-json-scalar-item",
    ],
)
def test_04_to_13_invalid_ruff_results_are_errors(
    tmp_path, capsys, scenario, rc, payload_kind
):
    root = tmp_path / "repo"
    payloads = {
        "empty": "",
        "legacy": ruff_json([diagnostic(root / "pkg/mod.py", row=1)]),
        "new": ruff_json([diagnostic(root / "pkg/mod.py", row=2)]),
        "none": None,
        "malformed": "{not-json",
        "object": "{}",
        "null": "null",
        "scalar-item": "[1]",
    }
    assert scenario in {f"{number:02d}" for number in range(4, 14)}
    result = invoke(
        tmp_path,
        capsys,
        ruff_result=completed(rc, payloads[payload_kind], "ruff failure"),
    )
    assert_state(result, 2, "ERROR")


def test_14_diagnostic_without_filename_is_error(tmp_path, capsys):
    item = diagnostic("unused")
    del item["filename"]
    result = invoke(tmp_path, capsys, ruff_result=completed(1, ruff_json([item])))
    assert_state(result, 2, "ERROR")
    assert "INVALID=1" in result.stdout


def test_15_diagnostic_without_location_row_is_error(tmp_path, capsys):
    item = diagnostic("unused")
    item["location"] = {"column": 1}
    result = invoke(tmp_path, capsys, ruff_result=completed(1, ruff_json([item])))
    assert_state(result, 2, "ERROR")
    assert "INVALID=1" in result.stdout


@pytest.mark.parametrize("row", [0, -1, True, "2", None], ids=["zero", "negative", "bool", "string", "null"])
def test_16_invalid_rows_are_errors(tmp_path, capsys, row):
    item = diagnostic("unused", row=1)
    item["location"]["row"] = row
    result = invoke(tmp_path, capsys, ruff_result=completed(1, ruff_json([item])))
    assert_state(result, 2, "ERROR")
    assert "INVALID=1" in result.stdout


def test_17_unmapped_path_is_error_not_legacy(tmp_path, capsys):
    root = tmp_path / "repo"
    item = diagnostic(root / "other/not-selected.py", row=1)
    result = invoke(tmp_path, capsys, ruff_result=completed(1, ruff_json([item])))
    assert_state(result, 2, "ERROR")
    assert "UNMAPPED=1" in result.stdout
    assert "LEGACY_VIOLATIONS=0" in result.stdout


@pytest.mark.parametrize(
    ("scenario", "exception_kind"),
    [("18", "missing-ruff"), ("19", "ruff-timeout"), ("21", "decode")],
    ids=["18-ruff-not-found", "19-ruff-timeout", "21-unicode-decode"],
)
def test_18_19_21_ruff_operational_exceptions(
    tmp_path, capsys, scenario, exception_kind
):
    exceptions = {
        "missing-ruff": FileNotFoundError(2, "Ruff ausente"),
        "ruff-timeout": subprocess.TimeoutExpired("ruff-double", 1),
        "decode": UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid"),
    }
    assert scenario in {"18", "19", "21"}
    result = invoke(
        tmp_path,
        capsys,
        ruff_exception=exceptions[exception_kind],
    )
    assert_state(result, 2, "ERROR")
    assert "Traceback" not in result.stderr


def test_20_git_timeout_is_error(tmp_path, capsys):
    result = invoke(
        tmp_path,
        capsys,
        git_exception=subprocess.TimeoutExpired("git", 1),
    )
    assert_state(result, 2, "ERROR")


def test_22_invalid_git_base_is_error(tmp_path, capsys):
    result = invoke(
        tmp_path,
        capsys,
        diff_result=completed(128, "", "fatal: bad revision"),
    )
    assert_state(result, 2, "ERROR")
    assert "bad revision" in result.stderr


def test_23_git_ls_files_failure_is_error(tmp_path, capsys):
    result = invoke(
        tmp_path,
        capsys,
        ls_result=completed(128, "", "fatal: ls-files failed"),
    )
    assert_state(result, 2, "ERROR")
    assert "ls-files failed" in result.stderr


def test_24_no_applicable_python_file_is_not_applicable(tmp_path, capsys):
    result = invoke(tmp_path, capsys, modified={"README.md": {1}})
    assert_state(result, 0, "NOT_APPLICABLE")
    assert not any("check" in cmd for cmd, _ in result.calls)


def test_25_untracked_python_file_is_audited(tmp_path, capsys):
    root = tmp_path / "repo"
    item = diagnostic(root / "new.py", row=1)
    result = invoke(
        tmp_path,
        capsys,
        modified={},
        files={"new.py": "import os\n"},
        untracked=["new.py"],
        ruff_result=completed(1, ruff_json([item])),
    )
    assert_state(result, 1, "FAIL")
    assert "new.py:1:1" in result.stdout


def test_26_real_deleted_python_diff_is_not_applicable(tmp_path, capsys):
    deleted_diff = (
        "diff --git a/old.py b/old.py\n"
        "--- a/old.py\n"
        "+++ /dev/null\n"
        "@@ -1,2 +0,0 @@\n"
    )
    result = invoke(
        tmp_path,
        capsys,
        modified={},
        files={},
        diff_text=deleted_diff,
        deleted=["old.py"],
    )
    assert_state(result, 0, "NOT_APPLICABLE")
    assert "1 arquivo(s) Python deletado(s)" in result.stdout


@pytest.mark.parametrize(
    ("scenario", "relative_path"),
    [
        ("27", "dir with space/mod (x).py"),
        ("28", "diretório/módulo.py"),
    ],
    ids=["27-spaces-parentheses", "28-utf8-path"],
)
def test_27_28_special_paths_map_deterministically(
    tmp_path, capsys, scenario, relative_path
):
    assert scenario in {"27", "28"}
    root = tmp_path / "repo"
    item = diagnostic(root / relative_path, row=2)
    result = invoke(
        tmp_path,
        capsys,
        modified={relative_path: {2}},
        ruff_result=completed(1, ruff_json([item])),
    )
    assert_state(result, 1, "FAIL")
    assert f"{relative_path}:2:1" in result.stdout


def test_29_same_basename_in_distinct_directories_is_unambiguous(tmp_path, capsys):
    root = tmp_path / "repo"
    first = "pkg/a/mod.py"
    second = "pkg/b/mod.py"
    items = [
        diagnostic(root / first, row=1, code="F401"),
        diagnostic(root / second, row=2, code="F821"),
    ]
    result = invoke(
        tmp_path,
        capsys,
        modified={first: {1}, second: {1}},
        ruff_result=completed(1, ruff_json(items)),
    )
    assert_state(result, 1, "FAIL")
    assert "NEW_VIOLATIONS=1 LEGACY_VIOLATIONS=1" in result.stdout
    assert f"{first}:1:1" in result.stdout
    assert f"{second}:2:1" not in result.stdout.split("FALHA:")[1]


def test_30_other_repository_with_same_suffix_is_unmapped(tmp_path, capsys):
    outside = tmp_path / "other" / "pkg/mod.py"
    item = diagnostic(outside, row=2)
    result = invoke(tmp_path, capsys, ruff_result=completed(1, ruff_json([item])))
    assert_state(result, 2, "ERROR")
    assert "UNMAPPED=1" in result.stdout
    assert "LEGACY_VIOLATIONS=0" in result.stdout


def test_31_subdirectory_of_same_worktree_resolves_to_script_root(tmp_path):
    root = (tmp_path / "repo").resolve()
    caller = root / "scripts"
    script = root / "scripts" / "ci" / "check_diff_ruff.py"
    caller.mkdir(parents=True)

    def rev_parse(cmd, **kwargs):
        assert cmd[:3] == ["git", "rev-parse", "--show-toplevel"]
        return completed(0, f"{root}\n")

    with patch.object(gate.subprocess, "run", side_effect=rev_parse) as run:
        resolved = gate._resolve_repo_root(script, caller)
    assert resolved == root
    assert [call.kwargs["cwd"] for call in run.call_args_list] == [
        str(root),
        str(caller),
    ]


def test_32_different_worktree_is_error_and_is_not_audited(tmp_path, capsys):
    root = (tmp_path / "repo").resolve()
    other = (tmp_path / "other").resolve()
    script = root / "scripts" / "ci" / "check_diff_ruff.py"
    script.parent.mkdir(parents=True)
    other.mkdir()
    calls = []

    def rev_parse(cmd, **kwargs):
        calls.append((cmd, kwargs))
        top = root if Path(kwargs["cwd"]) == root else other
        return completed(0, f"{top}\n")

    with (
        patch.object(gate, "__file__", str(script)),
        patch.object(gate.Path, "cwd", return_value=other),
        patch.object(gate.subprocess, "run", side_effect=rev_parse),
    ):
        rc = gate.run_ruff_incremental(base="base-sha", ruff_bin="ruff-double")
    captured = capsys.readouterr()
    assert rc == 2
    assert "ESTADO=ERROR" in captured.err
    assert len(calls) == 2
    assert all("rev-parse" in cmd for cmd, _ in calls)
    assert not any("diff" in cmd or "check" in cmd for cmd, _ in calls)


def test_33_uncommitted_working_tree_diff_is_used(tmp_path, capsys):
    root = tmp_path / "repo"
    item = diagnostic(root / "pkg/mod.py", row=2)
    result = invoke(
        tmp_path,
        capsys,
        ruff_result=completed(1, ruff_json([item])),
    )
    assert_state(result, 1, "FAIL")
    diff_cmd = next(cmd for cmd, _ in result.calls if "diff" in cmd and "-U0" in cmd)
    assert diff_cmd[-2:] == ["-U0", "base-sha"]
    assert "HEAD" not in diff_cmd


def test_34_select_and_ignore_are_forwarded_to_both_ruff_calls(tmp_path, capsys):
    result = invoke(tmp_path, capsys, select="E,F", ignore="E501")
    assert_state(result, 0, "PASS")
    ruff_commands = [cmd for cmd, _ in result.calls if "check" in cmd]
    assert len(ruff_commands) == 2
    for cmd in ruff_commands:
        assert "--select=E,F" in cmd
        assert "--ignore=E501" in cmd


def test_35_pyproject_inheritance_has_no_rule_overrides(tmp_path, capsys):
    result = invoke(
        tmp_path,
        capsys,
        files={
            "pkg/mod.py": "linha 1\nlinha 2\n",
            "pyproject.toml": '[tool.ruff.lint]\nselect = ["F"]\n',
        },
    )
    assert_state(result, 0, "PASS")
    ruff_calls = [(cmd, kw) for cmd, kw in result.calls if "check" in cmd]
    assert len(ruff_calls) == 2
    for cmd, kwargs in ruff_calls:
        assert not any(arg.startswith("--select=") for arg in cmd)
        assert not any(arg.startswith("--ignore=") for arg in cmd)
        assert kwargs["cwd"] == str(result.root)
        assert kwargs["encoding"] == "utf-8"
        assert kwargs["errors"] == "strict"
        assert kwargs["timeout"] == gate.RUFF_TIMEOUT_S
        assert "shell" not in kwargs


def test_36_rc1_with_empty_json_is_inconsistent_error(tmp_path, capsys):
    result = invoke(tmp_path, capsys, ruff_result=completed(1, "[]"))
    assert_state(result, 2, "ERROR")


def test_37_insertion_and_deletion_hunks_preserve_new_side_lines():
    diff_text = (
        "+++ b/pkg/mod.py\n"
        "@@ -10,2 +10,1 @@\n"
        "@@ -20,0 +21,2 @@\n"
        "@@ -30,1 +29,0 @@\n"
    )
    assert gate._parse_diff(diff_text) == {"pkg/mod.py": {10, 21, 22}}


def test_38_mixed_legacy_and_new_violations_are_conserved(tmp_path, capsys):
    root = tmp_path / "repo"
    items = [
        diagnostic(root / "pkg/mod.py", row=1, code="F401"),
        diagnostic(root / "pkg/mod.py", row=2, code="F821"),
    ]
    result = invoke(tmp_path, capsys, ruff_result=completed(1, ruff_json(items)))
    assert_state(result, 1, "FAIL")
    assert (
        "TOTAL_RAW=2 NEW_VIOLATIONS=1 LEGACY_VIOLATIONS=1 "
        "UNMAPPED=0 INVALID=0 OTHER=0"
    ) in result.stdout


def test_rc0_with_diagnostics_is_an_explicit_inconsistency(tmp_path, capsys):
    root = tmp_path / "repo"
    item = diagnostic(root / "pkg/mod.py", row=2)
    result = invoke(tmp_path, capsys, ruff_result=completed(0, ruff_json([item])))
    assert_state(result, 2, "ERROR")


@pytest.mark.parametrize("scope", ["missing", "extra"], ids=["missing-file", "extra-file"])
def test_show_files_scope_mismatch_is_error(tmp_path, capsys, scope):
    root = tmp_path / "repo"
    expected = str(root / "pkg/mod.py")
    shown = [] if scope == "missing" else [expected, str(root / "extra.py")]
    result = invoke(tmp_path, capsys, show_files=shown)
    assert_state(result, 2, "ERROR")
    assert "Escopo Ruff divergente" in result.stderr


def test_unexpected_missing_modified_file_is_not_not_applicable(tmp_path, capsys):
    result = invoke(tmp_path, capsys, files={})
    assert_state(result, 2, "ERROR")
    assert "ausente e nao deletado" in result.stderr


def test_git_quoted_utf8_and_posix_backslash_are_lossless():
    quoted = '"diret\\303\\263rio/m\\303\\263dulo.py"'
    parsed = gate._parse_diff(f"+++ b/{quoted}\n@@ -0,0 +1 @@\n")
    assert parsed == {"diretório/módulo.py": {1}}
    posix_name = "pkg/literal\\name.py"
    parsed = gate._parse_diff(f"+++ b/{posix_name}\n@@ -0,0 +1 @@\n")
    assert parsed == {posix_name: {1}}


def test_whitespace_only_ruff_stdout_is_error(tmp_path, capsys):
    result = invoke(tmp_path, capsys, ruff_result=completed(0, " \n\t"))
    assert_state(result, 2, "ERROR")
