"""Java = Python ortak test vektörü (spec §4.5 "one scoring function ... every track scores identically"):
gerçek koşuların predictions_avro satırlarından (Flink'in Java Model'iyle skorladığı) özellik vektörü + tahmin seçer.
Java testi (ModelVectorsTest) bugünkü kodun aynı değeri verdiğini, Python testi (tests/py) py/ml_platform.score'un
aynı değeri verdiğini sınar.

    python py/model_vectors.py OUT.json EXPORT_DIR:RUN_ID:MODEL:VERSION [...]
"""
import json
import pathlib
import sys

import fastavro


def rows(export, run_id, model, version):
    d = pathlib.Path(export, "live", "predictions_avro", f"model_name={model}", f"model_version={version}")
    for f in sorted(d.rglob("*")):
        if not f.is_file() or f.name.startswith("."):
            continue
        with open(f, "rb") as fh:
            for r in fastavro.reader(fh):
                if r["run_id"] == run_id:
                    yield r


def pick(rs, n=12):
    """En yüksek tahminli n/2 satır + kalanlardan eşit aralıklı n/2 satır (deterministik)."""
    rs = sorted(rs, key=lambda r: (r["entity_id"], r["event_ms"]))
    top = sorted(rs, key=lambda r: (-r["prediction"], r["entity_id"], r["event_ms"]))[: n // 2]
    rest = [r for r in rs if r not in top]
    step = max(1, len(rest) // (n - len(top)))
    return sorted(top + rest[::step][: n - len(top)], key=lambda r: (r["entity_id"], r["event_ms"]))


def main(out, specs):
    vectors = []
    for spec in specs:
        export, run_id, model, version = spec.split(":")
        for r in pick(list(rows(export, run_id, model, version))):
            vectors.append({"model_name": model, "model_version": version, "run_id": run_id,
                            "entity_id": r["entity_id"], "event_ms": r["event_ms"],
                            "features": {k: float(v) for k, v in r["features"].items()},
                            "prediction": r["prediction"]})
    pathlib.Path(out).parent.mkdir(parents=True, exist_ok=True)
    pathlib.Path(out).write_text(json.dumps({"sources": specs, "vectors": vectors}, indent=1) + "\n", encoding="utf-8")
    print(f"{out}: {len(vectors)} vectors")


if __name__ == "__main__":
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2:])
