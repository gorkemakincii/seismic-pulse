"""Final candidate states of a run (Hive's rule in infra/hive/exp3_v2.hql: latest state_event_ms, then state rank)
and its TRIGGER_ON count, from the exported rows.    python states.py EXPORT_DIR RUN_ID"""
import collections, glob, sys
import pyarrow.parquet as pq
RANK = {s: i for i, s in enumerate("PRELIMINARY CONFIRMED PENDING_VALIDATION DISCARDED UNMATCHED MATCHED REVISED".split())}
exp, run = sys.argv[1:3]
last = {}
for f in glob.glob(exp + "/bounded/candidates_avro/**/*.parquet", recursive=True):
    for r in pq.read_table(f, partitioning=None).to_pylist():
        if r["run_id"] == run:
            k = (r["state_event_ms"], RANK[r["state"]])
            if r["candidate_id"] not in last or k > last[r["candidate_id"]][0]:
                last[r["candidate_id"]] = (k, r["state"], r["catalog_event_id"])
on = sum(1 for f in glob.glob(exp + "/bounded/triggers_avro/**/*.parquet", recursive=True)
         for r, k in zip(*(pq.read_table(f, partitioning=None).to_pydict()[c] for c in ("run_id", "kind"))) if r == run and k == "TRIGGER_ON")
c = collections.Counter(s for _, s, _ in last.values())
print(f"{run}: TRIGGER_ON {on}, candidates {len(last)}, " + ", ".join(f"{s} {c[s]}" for s in sorted(c)))
print(f"{run}: REVISED without a catalog event {sum(s == 'REVISED' and not e for _, s, e in last.values())}")
