"""İki koşunun aynı tablolarını wall-clock alanları hariç küme olarak karşılaştırır."""
import glob, json, os, sys
import pyarrow.parquet as pq
import pyarrow as pa
root, mode, a, b = sys.argv[1:5]
tables = sys.argv[5].split(",")
out = {}
for t in tables:
    files = [f for f in glob.glob(os.path.join(root, mode, t, "**", "*.parquet"), recursive=True) if not os.path.basename(f).startswith(".")]
    rows = {a: [], b: []}
    for f in files:
        tb = pq.read_table(f)
        cols = [c for c in tb.column_names if "wall" not in c and c != "mean_delay_ms" and c != "run_id"]
        for r, rid in zip(tb.select(cols).to_pylist(), tb.column("run_id").to_pylist()):
            if rid in rows:
                rows[rid].append(json.dumps(r, sort_keys=True, default=str))
    A, B = sorted(rows[a]), sorted(rows[b])
    out[t] = {"a": len(A), "b": len(B), "identical": A == B}
print(json.dumps(out, indent=1))
