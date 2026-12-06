"""experiment_runs satırlarını (indirilmiş export'tan) results/…/experiment_runs_all.txt ile aynı metin biçiminde döker:
her kolon bir satır ("ad  değer"), koşular art arda. Spec §5.6: raporda adı geçen her run_id'nin satırı arşivde olsun.

    python py/dump_experiment_runs.py EXPORT_DIR [RUN_ID ...] > results/<dizin>/experiment_runs.txt
    (RUN_ID verilmezse dizindeki bütün satırlar; EXPORT_DIR = export/seismic ya da başka bir export kopyası)
"""
import glob
import os
import sys

import pyarrow.parquet as pq

ORDER = ["run_id", "track", "run_kind", "assets_version", "code_commit", "rule_version", "feature_version",
         "model_versions", "ucs", "replay_speed", "replay_offset_ms", "reorder_lateness_ms", "start_time", "end_time",
         "rules_sha256", "models_sha256", "source_offsets", "args"]


def fmt(v):
    if v is None:
        return "NULL"
    if hasattr(v, "strftime"):
        return v.strftime("%Y-%m-%d %H:%M:%S.") + f"{v.microsecond // 1000:03d}"
    return str(v)


def main():
    export, runs = sys.argv[1], sys.argv[2:]
    files = sorted(glob.glob(os.path.join(export, "bounded", "experiment_runs", "*.parquet")))
    rows = {}
    for f in files:
        for r in pq.read_table(f).to_pylist():
            rows[r["run_id"]] = r
    for run in runs or sorted(rows):
        if run not in rows:
            sys.exit(f"satır yok: {run}")
        r = rows[run]
        for k in ORDER + [k for k in r if k not in ORDER]:
            if k in r:
                print(f"{k:<20} {fmt(r[k])}")


if __name__ == "__main__":
    main()
