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


def score(model, x):
    z = model["coefficients"]["intercept"] + sum(model["coefficients"][f] * float(x[f]) for f in model["features"])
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
    print("ml_platform self-test OK")


if __name__ == "__main__":
    _self_test()
