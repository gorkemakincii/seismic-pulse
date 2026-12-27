"""Ortak ML platformu, Python tarafı (spec §4.5): model JSON'u ve tek skorlama fonksiyonu.

Java'daki edu.hpdp.seismicpulse.ml.Model ile aynı biçim ve formül:
  {"model_name", "model_version", "type": "linear"|"logistic", "feature_version", "features": [...],
   "coefficients": {"intercept": b0, ad: b, ...}}
  linear → b0 + Σ b·x ; logistic → 1 / (1 + e^−(b0 + Σ b·x))
"""
import json
import math
import os

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")


def load(name, version):
    with open(os.path.join(ROOT, "models", name, f"{version}.json")) as f:
        return json.load(f)


def save(model, extra=None, force=False):
    """Var olan bir sürümün üzerine yazmaz (o sürümle yapılmış koşular yeniden üretilemez olurdu)."""
    path = os.path.join(ROOT, "models", model["model_name"], f"{model['model_version']}.json")
    if os.path.exists(path) and not force:
        raise SystemExit(f"{path} zaten var: yeni bir sürüm adı verin (ya da bilinçli olarak force)")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(model | (extra or {}), f, indent=1)
    return path


def sha256(path):
    import hashlib
    return hashlib.sha256(open(path, "rb").read()).hexdigest()


def write_training_set(model_name, version, rows, out_root, run_id):
    """training_sets (spec §4.5): model_name/model_version partition'lı Parquet; rows: entity_id, event_ms,
    features (dict), label, split, source_run_id. run_id = eğitim koşusu (spec §7: her satır run_id taşır).
    HDFS'e scripts/publish_ml.sh koyar."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    d = os.path.join(out_root, "training_sets", f"model_name={model_name}", f"model_version={version}")
    os.makedirs(d, exist_ok=True)
    t = pa.table({"run_id": [run_id] * len(rows), "entity_id": [r["entity_id"] for r in rows], "event_ms": [int(r["event_ms"]) for r in rows],
                  "features": pa.array([list(r["features"].items()) for r in rows], type=pa.map_(pa.string(), pa.float64())),
                  "label": [float(r["label"]) for r in rows], "split": [r["split"] for r in rows],
                  "source_run_id": [r["source_run_id"] for r in rows]})
    path = os.path.join(d, "part-0.parquet")
    pq.write_table(t, path)
    return path


def register(model_path, training_run_id, training_rows, metrics, out_root, run_id=None):
    """model_registry (spec §4.5): sürüm başına bir satır (katsayılar, sha256, eğitim koşusu, metrikler, commit).
    run_id = kaydı yazan eğitim koşusu (experiment_runs'taki satır); training_run_id = özelliklerin geldiği koşu."""
    import subprocess
    from datetime import datetime, timezone
    import pyarrow as pa
    import pyarrow.parquet as pq
    m = json.load(open(model_path))
    commit = code_commit()
    row = {"run_id": run_id or training_run_id, "model_name": m["model_name"], "model_version": m["model_version"], "type": m["type"],
           "feature_version": m["feature_version"], "features": json.dumps(m["features"]),
           "coefficients": json.dumps(m["coefficients"]), "model_sha256": sha256(model_path),
           "training_run_id": training_run_id, "training_rows": int(training_rows), "metrics": json.dumps(metrics),
           "code_commit": commit, "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    d = os.path.join(out_root, "model_registry")
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, f"{m['model_name']}__{m['model_version']}.parquet")
    pq.write_table(pa.table({k: [v] for k, v in row.items()}), path)
    return path


def code_commit():
    """git HEAD (12), eğitimi etkileyen dosyalarda değişiklik varsa -dirty; teslim zip'inde (.git yok) kökteki COMMIT
    dosyası (infra/run-job.sh ile aynı kural)."""
    import subprocess
    if not os.path.exists(os.path.join(ROOT, ".git")):
        try:
            with open(os.path.join(ROOT, "COMMIT"), encoding="utf-8") as f:
                return f.read().strip() or "unknown"
        except OSError:
            return "unknown"
    try:
        c = subprocess.check_output(["git", "-C", ROOT, "rev-parse", "--short=12", "HEAD"], text=True).strip()
        dirty = subprocess.check_output(["git", "-C", ROOT, "status", "--porcelain", "--", "py", "models", "features",
                                         "rules"], text=True).strip()
        return c + ("-dirty" if dirty else "")
    except Exception:
        return "unknown"


def write_experiment_run(out_root, run_id, model_name, model_version, feature_version, source, start_ms, end_ms, args,
                         ucs, model_path=None):
    """Eğitim koşusunun experiment_runs satırı (spec §5.6: her koşu bir satır; §4.5: eğitim bir bounded job).
    Şema Java'daki ExperimentRuns.SCHEMA ile aynı; run_kind = "train". HDFS'e scripts/publish_ml.sh koyar
    (/seismic/bounded/experiment_runs/<run_id>.parquet). Aynı run_id ikinci kez yazılmaz."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    d = os.path.join(out_root, "experiment_runs")
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, f"{run_id}.parquet")
    if os.path.exists(path):
        raise SystemExit(f"run_id zaten kullanılmış: {path}")
    ts = pa.timestamp("ms", tz="UTC")
    models_sha = f"{model_name}/{model_version}={sha256(model_path)}" if model_path else ""
    cols = {
        "run_id": (run_id, pa.string()), "track": ("C-flink", pa.string()), "run_kind": ("train", pa.string()),
        "assets_version": ("course-assets-v1", pa.string()), "code_commit": (code_commit(), pa.string()),
        "rule_version": ("", pa.string()), "feature_version": (feature_version, pa.string()),
        "model_versions": (f"{model_name}={model_version}", pa.string()),
        "source_offsets": (json.dumps(source, sort_keys=True), pa.string()),
        "replay_speed": (None, pa.string()), "replay_offset_ms": (None, pa.int64()),
        "reorder_lateness_ms": (0, pa.int64()), "start_time": (int(start_ms), ts), "end_time": (int(end_ms), ts),
        "ucs": (ucs, pa.string()), "rules_sha256": ("", pa.string()), "models_sha256": (models_sha, pa.string()),
        "args": (json.dumps(args), pa.string())}
    pq.write_table(pa.table({k: pa.array([v], type=t) for k, (v, t) in cols.items()}), path)
    return path


def transform(model, f, v):
    """İsteğe bağlı özellik dönüşümü (v2; Java Model ile aynı): yalnız log1p."""
    t = model.get("transforms", {}).get(f)
    if t is None:
        return float(v)
    if t == "log1p":
        return math.log1p(float(v))
    raise ValueError(t)


def score(model, x):
    z = model["coefficients"]["intercept"] + sum(model["coefficients"][f] * transform(model, f, x[f])
                                                 for f in model["features"])
    if model["type"] == "logistic":
        return 1.0 / (1.0 + math.exp(-z)) if z >= 0 else math.exp(z) / (1.0 + math.exp(z))
    if model["type"] == "linear":
        return z
    raise ValueError(model["type"])


def _self_test():
    m = {"model_name": "eew_magnitude", "model_version": "t", "type": "linear", "feature_version": "x",
         "features": ["a", "b"], "coefficients": {"intercept": 1.5, "a": 2.0, "b": -0.5}}
    assert abs(score(m, {"a": 3, "b": 4}) - 5.5) < 1e-12  # Java ModelTest ile aynı vektör
    assert abs(score(dict(m, type="logistic"), {"a": 3, "b": 4}) - 1 / (1 + math.exp(-5.5))) < 1e-12
    m2 = dict(m, transforms={"a": "log1p"}, output_fields=["lift"])  # Java ModelTest.transformsAndOutputFields
    assert abs(score(m2, {"a": 3, "b": 4}) - (1.5 + 2.0 * math.log1p(3) - 0.5 * 4)) < 1e-12
    print("ml_platform self-test OK")


if __name__ == "__main__":
    _self_test()
