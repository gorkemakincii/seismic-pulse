"""export/seismic'ten yalnız verilen run_id'lerin satırlarını aynı dizin düzeniyle ayrı bir köke kopyalar.

Kursun scorer'ı (ve py/reconcile.py) bir tablonun bütün dosyalarını belleğe okuyup sonra run_id'ye göre süzer; 14 günlük
tam tier koşuları birikince bu, makinenin belleğini aşıyor. Bu araç dosya dosya akış hâlinde okur (bellekte tek dosya),
satırları süzer ve aynı göreli yola yazar (partition dizinleri — rule_version=…, model_name=…, dt=… — korunur, çünkü
scorer partition değerlerini yoldan okur). Biçim aynı kalır: Avro → Avro (aynı yazar şeması), Parquet → Parquet.
    python py/export_subset.py export/seismic export_runs/f6-live14b-v1 f6-live14b-v1 [RUN...]
"""
import os
import sys

import fastavro
import pyarrow.compute as pc
import pyarrow.parquet as pq


def subset(src, dst, runs):
    runs = set(runs)
    n_files = n_rows = 0
    for d, _, files in os.walk(src):
        for name in files:
            f = os.path.join(d, name)
            out = os.path.join(dst, os.path.relpath(f, src))
            if name.endswith(".avro"):
                with open(f, "rb") as fh:
                    rd = fastavro.reader(fh)
                    rows = [r for r in rd if r.get("run_id") in runs]
                    schema = rd.writer_schema
                if rows:
                    os.makedirs(os.path.dirname(out), exist_ok=True)
                    with open(out, "wb") as fo:
                        fastavro.writer(fo, fastavro.parse_schema(schema), rows)
            elif name.endswith(".parquet"):
                t = pq.read_table(f)
                if "run_id" not in t.column_names:
                    continue
                t = t.filter(pc.is_in(t["run_id"], value_set=__import__("pyarrow").array(sorted(runs))))
                rows = t.num_rows
                if rows:
                    os.makedirs(os.path.dirname(out), exist_ok=True)
                    pq.write_table(t, out)
                rows = [None] * rows
            else:
                continue
            if rows:
                n_files += 1
                n_rows += len(rows)
    return n_files, n_rows


if __name__ == "__main__":
    if len(sys.argv) < 4:
        raise SystemExit(__doc__)
    nf, nr = subset(sys.argv[1], sys.argv[2], sys.argv[3:])
    print(f"{nf} dosya, {nr} satır → {sys.argv[2]}")
