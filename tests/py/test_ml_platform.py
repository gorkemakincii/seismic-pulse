"""Ortak ML platformu (spec §4.5): tek JSON model biçimi ve tek skorlama fonksiyonu, Java ile aynı sonuç."""
import json
import math
import os

import pytest

import ml_platform as mp

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))

VECTORS = os.path.join(ROOT, "tests", "vectors", "model_scores.json")


def test_self_test_vector_shared_with_java_model_test():
    mp._self_test()   # flink-job/.../uc3/ModelTest ile aynı vektör


def test_stored_flink_predictions_are_reproduced_by_python():
    """tests/vectors/model_scores.json: gerçek koşularda Flink'in (Java Model) yazdığı tahminler;
    Java tarafı ModelVectorsTest'te aynı dosyayı sınar."""
    d = json.load(open(VECTORS, encoding="utf-8"))
    seen = set()
    for v in d["vectors"]:
        m = mp.load(v["model_name"], v["model_version"])
        assert mp.score(m, v["features"]) == pytest.approx(v["prediction"], abs=1e-12), (v["run_id"], v["entity_id"])
        seen.add((v["model_name"], v["model_version"]))
    assert seen == {("eew_magnitude", "v1"), ("forecast_m3_7d", "v1"), ("forecast_m3_7d", "v2")}


def test_repo_models_follow_the_format():
    for name in os.listdir(os.path.join(ROOT, "models")):
        for f in os.listdir(os.path.join(ROOT, "models", name)):
            m = mp.load(name, f[:-5])
            for k in ("model_name", "model_version", "type", "feature_version", "features", "coefficients"):
                assert k in m, (name, f, k)
            assert m["type"] in ("linear", "logistic")
            assert set(m["features"]) <= set(m["coefficients"])
            assert set(m.get("transforms", {}).values()) <= {"log1p"}


def test_logistic_is_stable_for_large_scores():
    m = {"type": "logistic", "features": ["a"], "coefficients": {"intercept": 0.0, "a": 1.0}}
    assert mp.score(m, {"a": 800}) == 1.0
    assert 0.0 <= mp.score(m, {"a": -800}) < 1e-300   # math.exp(800) taşmaz
    assert mp.score(m, {"a": 0}) == 0.5


def test_missing_feature_and_unknown_transform_fail():
    m = {"type": "linear", "features": ["a", "b"], "coefficients": {"intercept": 0.0, "a": 1.0, "b": 1.0}}
    with pytest.raises(KeyError):
        mp.score(m, {"a": 1})                       # Java: IllegalArgumentException
    with pytest.raises(ValueError):
        mp.score(dict(m, transforms={"a": "sqrt"}), {"a": 1, "b": 1})
    with pytest.raises(ValueError):
        mp.score(dict(m, type="poisson"), {"a": 1, "b": 1})
    assert mp.score(dict(m, transforms={"a": "log1p"}), {"a": math.e - 1, "b": 0}) == pytest.approx(1.0)
