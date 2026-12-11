"""Shell ve Python araçlarının statik kontrolleri (Docker gerekmez): sözdizimi, shebang, çalıştırma biti,
shellcheck (hata düzeyi; kuruluysa), script'lerin başvurduğu dosyaların varlığı. Uçtan uca davranış:
scripts/smoke_test.sh (Docker kümesi gerekir)."""
import os
import py_compile
import re
import shutil
import subprocess

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
IS_GIT = os.path.isdir(os.path.join(ROOT, ".git"))


def shell_scripts():
    out = []
    for d in ("scripts", "infra"):
        for base, _, files in os.walk(os.path.join(ROOT, d)):
            out += [os.path.relpath(os.path.join(base, f), ROOT) for f in files if f.endswith(".sh")]
    return sorted(out)


SCRIPTS = shell_scripts()


def test_there_are_scripts():
    assert len(SCRIPTS) >= 20


@pytest.mark.parametrize("path", SCRIPTS)
def test_shell_script_parses_and_is_strict(path):
    text = open(os.path.join(ROOT, path), encoding="utf-8").read()
    assert text.startswith("#!/usr/bin/env bash\n"), "shebang"
    assert "set -e" in text, "hata olunca durmalı"
    r = subprocess.run(["bash", "-n", os.path.join(ROOT, path)], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


@pytest.mark.skipif(not IS_GIT, reason="git deposu yok (teslim zip'i zaten modları taşır)")
def test_shell_scripts_are_executable_in_git():
    """Script'ler birbirini doğrudan çağırıyor (ör. demo.sh → stop-live.sh): Linux'ta çalıştırma biti şart."""
    ls = subprocess.run(["git", "ls-files", "-s", "--", "*.sh"], cwd=ROOT, capture_output=True, text=True).stdout
    modes = {line.split("\t")[1]: line.split()[0] for line in ls.splitlines()}
    assert modes and all(m == "100755" for m in modes.values()), {p: m for p, m in modes.items() if m != "100755"}


def shellcheck():
    for c in (shutil.which("shellcheck"), os.path.join(ROOT, ".venv", "bin", "shellcheck")):
        if c and os.path.exists(c):
            return c
    return None


@pytest.mark.skipif(shellcheck() is None, reason="shellcheck kurulu değil (pip install shellcheck-py)")
def test_shellcheck_reports_no_errors():
    r = subprocess.run([shellcheck(), "-S", "error", "-f", "gcc", *SCRIPTS], cwd=ROOT, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr


REF = re.compile(r"""(?:\$ROOT/|\$\{ROOT\}/|\bbash |\$PY"? +"?\$ROOT/|[\s"'(])((?:scripts|infra|py)/[\w./-]+\.(?:sh|py|hql))""")


@pytest.mark.parametrize("path", SCRIPTS)
def test_files_referenced_by_scripts_exist(path):
    text = open(os.path.join(ROOT, path), encoding="utf-8").read()
    missing = sorted({m for m in REF.findall(text) if "*" not in m and "<" not in m
                      and not os.path.exists(os.path.join(ROOT, m))})
    assert missing == [], f"{path} şunlara başvuruyor ama yoklar: {missing}"


PY_TOOLS = sorted(os.path.relpath(os.path.join(b, f), ROOT) for d in ("py", "scripts")
                  for b, _, fs in os.walk(os.path.join(ROOT, d)) for f in fs if f.endswith(".py"))


@pytest.mark.parametrize("path", PY_TOOLS)
def test_python_tool_compiles(path, tmp_path):
    py_compile.compile(os.path.join(ROOT, path), cfile=str(tmp_path / "x.pyc"), doraise=True)
