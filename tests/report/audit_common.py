"""Ortak yardımcılar: rapor/kanıt okuma, sayı ayrıştırma, Hive metin tabloları, basit YAML, deney satırları.

Yalnız standart kütüphane (pyyaml varsa kurallar için o kullanılır, yoksa küçük bir ayrıştırıcı).
"""
import functools
import glob
import json
import os
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REPORT_PATH = ROOT / "docs" / "report" / "report.md"
RESULTS = ROOT / "results"
F6 = RESULTS / "faz6-full-2026-12-05"
FIX = RESULTS / "fixes-2026-12-05"
DEN4 = RESULTS / "denetim4-2026-12-06"


@functools.lru_cache(maxsize=None)
def report_text():
    return REPORT_PATH.read_text(encoding="utf-8")


def report_lines():
    return report_text().splitlines()


def line_of(offset):
    return report_text().count("\n", 0, offset) + 1


@functools.lru_cache(maxsize=None)
def read(rel):
    p = ROOT / rel
    return p.read_text(encoding="utf-8", errors="replace")


@functools.lru_cache(maxsize=None)
def J(rel):
    with open(ROOT / rel, encoding="utf-8") as f:
        return json.load(f)


def dig(obj, path):
    for k in path:
        obj = obj[k]
    return obj


def jv(rel, *path):
    """JSON dosyasından değer (yol: anahtarlar)."""
    return dig(J(rel), path)


# ----------------------------------------------------------------------------- sayılar
def num(s):
    """Rapordaki sayı belirteci -> float. '1 793' -> 1793, '−7.25' -> -7.25."""
    s = s.strip().replace("−", "-").replace(" ", "").replace(" ", "").replace(" ", "")
    s = s.replace("*", "")
    return float(s)


def decimals(s):
    s = s.strip().replace("*", "")
    return len(s.split(".")[1]) if "." in s else 0


def tol_for(raw, scale=1.0):
    """Raporda yazılan sayının yuvarlama toleransı (son hanenin yarısı) + sayısal epsilon."""
    return 0.5 * (10 ** -decimals(raw)) + 1e-9


NUM = r"(−?\d+(?: \d{3})*(?:\.\d+)?)"          # '1 793', '0.941', '−7.25'
NUMB = r"(?:\*\*)?" + NUM + r"(?:\*\*)?"      # kalın yazılmış olabilir


# ----------------------------------------------------------------------------- Hive metin tabloları
def _cells(line):
    return [c.strip() for c in line.strip().strip("|").split("|")]


@functools.lru_cache(maxsize=None)
def hive_tables(rel):
    """beeline ASCII tablolarını [[{kolon: hücre}, ...], ...] olarak döndürür."""
    lines = read(rel).splitlines()
    tables, i = [], 0
    while i < len(lines):
        if (lines[i].startswith("+") and i + 2 < len(lines)
                and lines[i + 1].startswith("|") and lines[i + 2].startswith("+")):
            hdr = _cells(lines[i + 1])
            rows, j = [], i + 3
            while j < len(lines) and lines[j].startswith("|"):
                rows.append(dict(zip(hdr, _cells(lines[j]))))
                j += 1
            tables.append(rows)
            i = j
            continue
        i += 1
    return tables


def hive_find(rel, **kv):
    """Koşula uyan ilk satır (tüm tablolarda)."""
    for t in hive_tables(rel):
        for r in t:
            if all(r.get(k) == v for k, v in kv.items()):
                return r
    raise KeyError("%s: no row with %r" % (rel, kv))


def hive_first_col(rel, name):
    """İlk hücresi `name` olan satırın sayısal hücreleri (ilk hücre hariç)."""
    for t in hive_tables(rel):
        for r in t:
            vals = list(r.values())
            if vals and vals[0] == name:
                out = []
                for v in vals[1:]:
                    try:
                        out.append(float(v))
                    except ValueError:
                        out.append(float("nan"))
                return out
    raise KeyError("%s: no row starting with %r" % (rel, name))


# ----------------------------------------------------------------------------- experiment_runs dökümü
@functools.lru_cache(maxsize=None)
def experiment_runs():
    rows, cur = [], None
    path = F6 / "experiment_runs_all.txt"
    for ln in path.read_text(encoding="utf-8").splitlines():
        m = re.match(r"^(\w+)\s{2,}(.*)$", ln) or re.match(r"^(\w+)\s*$", ln)
        if not m:
            continue
        k = m.group(1)
        v = m.group(2) if m.lastindex and m.lastindex > 1 else ""
        if k == "run_id":
            cur = {}
            rows.append(cur)
        if cur is not None:
            cur[k] = v.strip()
    return rows


def run_row(run_id):
    for r in experiment_runs():
        if r["run_id"] == run_id:
            return r
    raise KeyError(run_id)


def run_seconds(run_id):
    from datetime import datetime
    r = run_row(run_id)
    f = "%Y-%m-%d %H:%M:%S.%f"
    a = datetime.strptime(r["start_time"] if "." in r["start_time"] else r["start_time"] + ".0", f)
    b = datetime.strptime(r["end_time"] if "." in r["end_time"] else r["end_time"] + ".0", f)
    return (b - a).total_seconds()


# ----------------------------------------------------------------------------- kurallar (YAML)
@functools.lru_cache(maxsize=None)
def rules(version="v1"):
    path = ROOT / "rules" / (version + ".yaml")
    try:
        import yaml  # type: ignore
        with open(path, encoding="utf-8") as f:
            return _fix_bool_keys(yaml.safe_load(f))
    except ImportError:
        return _mini_yaml(path.read_text(encoding="utf-8"))


def _fix_bool_keys(d):
    """PyYAML (YAML 1.1) `on:` / `off:` anahtarlarını True/False yapar; kural dosyasındaki anlamlarına geri çevir."""
    if isinstance(d, dict):
        return {({True: "on", False: "off"}.get(k, k) if isinstance(k, bool) else k): _fix_bool_keys(v) for k, v in d.items()}
    return d


def _scalar(v):
    v = v.strip()
    if v.startswith('"'):
        return v[1: v.index('"', 1)]
    v = re.split(r"\s+#", v)[0].strip()
    if v.startswith("["):
        return [_scalar(x) for x in v.strip("[]").split(",") if x.strip()]
    if re.fullmatch(r"-?\d+", v):
        return int(v)
    if re.fullmatch(r"-?\d+\.\d*", v):
        return float(v)
    return v


def _mini_yaml(text):
    """İki düzeyli (bölüm: anahtar: değer) basit YAML; yorum ve devam satırları atlanır."""
    out, section = {}, None
    for ln in text.splitlines():
        if not ln.strip() or ln.lstrip().startswith("#"):
            continue
        m = re.match(r"^(\s*)([A-Za-z_][\w]*):\s*(.*)$", ln)
        if not m:
            continue  # yorum devam satırı
        indent, key, val = len(m.group(1)), m.group(2), m.group(3)
        if indent == 0:
            if val == "" or val.startswith("#"):
                section = key
                out[section] = {}
            else:
                out[key] = _scalar(val)
                section = None
        elif section is not None:
            out[section][key] = _scalar(val)
    return out


# ----------------------------------------------------------------------------- bölümler
def sections():
    """Başlık -> (başlangıç satırı, metin). Her '#'/'##'/'###' başlığı bir bölümdür."""
    text = report_text()
    heads = [(m.start(), m.group(1), m.group(2)) for m in re.finditer(r"^(#{1,4}) (.+)$", text, re.M)]
    out = {}
    for i, (pos, lvl, title) in enumerate(heads):
        end = len(text)
        for pos2, lvl2, _ in heads[i + 1:]:
            if len(lvl2) <= len(lvl):
                end = pos2
                break
        out[title] = text[pos:end]
    return out


def find_section(prefix):
    for title, body in sections().items():
        if title.startswith(prefix):
            return body
    return None


def repo_files():
    skip = (".git", ".venv", "node_modules", "cache", "export", "export_runs", "dist", "__pycache__")
    for dp, dn, fn in os.walk(ROOT):
        dn[:] = [d for d in dn if d not in skip]
        for f in fn:
            yield Path(dp) / f
