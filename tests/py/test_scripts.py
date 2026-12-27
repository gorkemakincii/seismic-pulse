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


# ------------------------------------------------------------------ teslim zip'i: .git yok, kökte COMMIT dosyası var
def _tree_without_git(tmp_path, commit):
    """run-job.sh + flink-run.sh, git'siz bir klasörde; `docker` yerine argümanlarını yazdıran bir betik."""
    (tmp_path / "infra").mkdir()
    for f in ("run-job.sh", "flink-run.sh"):
        shutil.copy(os.path.join(ROOT, "infra", f), tmp_path / "infra" / f)
        os.chmod(tmp_path / "infra" / f, 0o755)
    if commit is not None:
        (tmp_path / "COMMIT").write_text(commit, encoding="utf-8")
    fake = tmp_path / "bin"
    fake.mkdir()
    (fake / "docker").write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n', encoding="utf-8")
    os.chmod(fake / "docker", 0o755)
    return dict(os.environ, PATH=f"{fake}{os.pathsep}{os.environ['PATH']}", GIT_CEILING_DIRECTORIES=str(tmp_path.parent))


@pytest.mark.parametrize("commit, expected", [("0123456789ab\n", "0123456789ab"), ("0123456789ab\r\n", "0123456789ab"),
                                              (None, "unknown")])
def test_run_job_works_without_a_git_repository(tmp_path, commit, expected):
    env = _tree_without_git(tmp_path, commit)
    r = subprocess.run(["bash", str(tmp_path / "infra" / "run-job.sh"), "bounded", "x1", "--uc", "1"],
                       capture_output=True, text=True, env=env, cwd=tmp_path)
    assert r.returncode == 0, r.stderr
    args = r.stdout.splitlines()
    assert args[args.index("--code-commit") + 1] == expected
    assert "fatal" not in r.stderr


@pytest.mark.parametrize("commit, expected", [("0123456789ab\n", "0123456789ab"), (None, "unknown")])
def test_code_commit_works_without_a_git_repository(tmp_path, monkeypatch, capfd, commit, expected):
    import ml_platform
    if commit is not None:
        (tmp_path / "COMMIT").write_text(commit, encoding="utf-8")
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path.parent))
    monkeypatch.setattr(ml_platform, "ROOT", str(tmp_path))
    assert ml_platform.code_commit() == expected
    assert "fatal" not in capfd.readouterr().err


@pytest.mark.parametrize("path", [p for p in SCRIPTS if "produce_to.py\" waveform"
                                  in open(os.path.join(ROOT, p), encoding="utf-8").read()])
def test_waveform_producer_uses_the_prefetched_cache(path):
    """scripts/prefetch_waveforms.py cache/waveforms'a indirir; --cache verilmezse producer 6,4 GB'ı yeniden indirir."""
    text = open(os.path.join(ROOT, path), encoding="utf-8").read().replace("\\\n", " ")
    calls = [ln for ln in text.splitlines() if 'produce_to.py" waveform' in ln]
    assert calls and all("--cache" in ln for ln in calls), calls


@pytest.mark.parametrize("ready", [True, False])
def test_wait_ready_fails_loudly_when_a_service_stays_down(tmp_path, ready):
    """Rapor §4: `compose up`tan sonra HDFS ve HiveServer2 beklenir; hazır olmazsa zincir durur (hata kodu, servis adı)."""
    fake = tmp_path / "bin" / "docker"
    fake.parent.mkdir()
    fake.write_text("#!/bin/sh\n" + ("echo 'Live datanodes (1)'\n" if ready else "case \"$*\" in *beeline*) exit 1;; esac\necho 'Live datanodes (1)'\n"))
    fake.chmod(0o755)
    env = dict(os.environ, PATH=str(fake.parent) + os.pathsep + os.environ["PATH"])
    r = subprocess.run(["bash", os.path.join(ROOT, "infra", "wait-ready.sh"), "1"], env=env, capture_output=True, text=True)
    assert (r.returncode == 0) is ready, r.stdout + r.stderr
    assert "HiveServer2" in (r.stdout if ready else r.stderr)
