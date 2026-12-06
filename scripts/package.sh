#!/usr/bin/env bash
# Teslim paketi (spec §8.2): kod, yapılandırma, Hive DDL, Avro şemaları, kural ve model JSON'ları, rapor ve sonuçlar.
#   scripts/package.sh [OUT.zip]
# Git'te commit'lenmiş dosyalardan (HEAD) üretilir: çalışma ağacındaki commit'lenmemiş değişiklikler girmez.
# Dışarıda kalanlar: spec PDF'i (kursun), ham veri (Kafka/HDFS/miniSEED cache, export/), birkaç MB'lık Kafka dökümleri.
# Rapor PDF'i (docs/report/report.pdf) commit'lenmişse girer.
set -e -o pipefail
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
cd "$ROOT"
OUT=${1:-"$ROOT/dist/seismic-pulse-trackC.zip"}
mkdir -p "$(dirname "$OUT")"
PY="$ROOT/.venv/bin/python"; [[ -x "$PY" ]] || PY="$ROOT/.venv/Scripts/python.exe"; [[ -x "$PY" ]] || PY=python3
COMMIT=$(git rev-parse --short=12 HEAD)
git ls-files -z | "$PY" -c '
import sys, zipfile, subprocess, os
out, commit = sys.argv[1], sys.argv[2]
names = [n for n in sys.stdin.buffer.read().decode("utf-8").split("\0") if n]
skip_prefix = ("course-assets-v1/", "export/", "export_runs/", "cache/", "dist/")
skip_exact = {"Seismic_Pulse_Term_Project.pdf",
              "docs/ROADMAP.md", "docs/STATUS.md",
              "docs/audit/report_audit_requirements.md"}  # iç planlama ve iş takibi belgeleri, teslimin parçası değil
skip_suffix = ("triggers_kafka.txt",)
kept = 0; size = 0
with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
    for n in sorted(names):
        if n in skip_exact or n.startswith(skip_prefix) or n.endswith(skip_suffix):
            continue
        data = subprocess.run(["git", "show", "HEAD:" + n], capture_output=True, check=True).stdout
        z.writestr("seismic-pulse/" + n, data); kept += 1; size += len(data)
    z.writestr("seismic-pulse/COMMIT", commit + "\n")
print(f"{out}: {kept} dosya, {size/1e6:.1f} MB ham, {os.path.getsize(out)/1e6:.1f} MB zip, commit {commit}")
' "$OUT" "$COMMIT"
