package edu.hpdp.seismicpulse.ml;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Ortak model biçimi ve tek skorlama fonksiyonu (spec §4.5): models/&lt;name&gt;/&lt;version&gt;.json, jar'a gömülü.
 * <pre>{"model_name", "model_version", "type": "linear"|"logistic", "feature_version",
 *  "features": [ad, ...], "coefficients": {"intercept": b0, ad: b, ...},
 *  "transforms": {ad: "log1p", ...},        // isteğe bağlı (v2): özellik skorlamadan önce dönüştürülür
 *  "output_fields": ["lift", ...]}           // isteğe bağlı (v2): predictions_avro'ya eklenen varsayılanlı alanlar</pre>
 * linear → b0 + Σ b·t(x); logistic → 1 / (1 + e^−(b0 + Σ b·t(x))), t = dönüşüm (yoksa birim). Python tarafı aynı JSON'u
 * aynı formülle skorlar (py/ml_platform.py); test vektörü ModelTest'te.
 */
public final class Model implements Serializable {
    public final String name, version, type, featureVersion;
    public final List<String> features;
    public final double intercept;
    public final Map<String, Double> coefficients;
    public final Map<String, String> transforms = new LinkedHashMap<>();
    /** predictions_avro'ya eklenen alanlar (Contract.PREDICTION_OUTPUT_FIELDS içinden); v1'de boş. */
    public final List<String> outputFields = new ArrayList<>();

    private Model(JsonNode n) {
        name = n.get("model_name").asText();
        version = n.get("model_version").asText();
        type = n.get("type").asText();
        featureVersion = n.get("feature_version").asText();
        features = new ArrayList<>();
        n.get("features").forEach(f -> features.add(f.asText()));
        JsonNode c = n.get("coefficients");
        intercept = c.get("intercept").asDouble();
        coefficients = new LinkedHashMap<>();
        for (String f : features) {
            if (!c.has(f)) throw new IllegalArgumentException(name + "/" + version + ": katsayı yok: " + f);
            coefficients.put(f, c.get(f).asDouble());
        }
        if (!"linear".equals(type) && !"logistic".equals(type)) throw new IllegalArgumentException("type: " + type);
        JsonNode t = n.get("transforms");
        if (t != null) t.fields().forEachRemaining(e -> {
            if (!features.contains(e.getKey())) throw new IllegalArgumentException("dönüşüm, özellik değil: " + e.getKey());
            if (!"log1p".equals(e.getValue().asText())) throw new IllegalArgumentException("dönüşüm: " + e.getValue());
            transforms.put(e.getKey(), e.getValue().asText());
        });
        JsonNode o = n.get("output_fields");
        if (o != null) o.forEach(f -> outputFields.add(f.asText()));
    }

    public static Model parse(String json) {
        try {
            return new Model(new ObjectMapper().readTree(json));
        } catch (IOException e) {
            throw new IllegalArgumentException(e);
        }
    }

    public static Model load(String name, String version) {
        String res = "models/" + name + "/" + version + ".json";
        try (InputStream in = Model.class.getClassLoader().getResourceAsStream(res)) {
            if (in == null) throw new IllegalArgumentException("Model yok (jar): " + res);
            return new Model(new ObjectMapper().readTree(in));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    public double score(Map<String, Double> x) {
        double z = intercept;
        for (Map.Entry<String, Double> e : coefficients.entrySet()) {
            Double v = x.get(e.getKey());
            if (v == null) throw new IllegalArgumentException(name + ": özellik eksik: " + e.getKey());
            if (transforms.containsKey(e.getKey())) v = Math.log1p(v);  // tek dönüşüm: log1p
            z += e.getValue() * v;
        }
        return "logistic".equals(type) ? 1.0 / (1.0 + Math.exp(-z)) : z;
    }

    /** "forecast_m3_7d=v1,eew_magnitude=v2" → sürüm (yoksa null). */
    public static String versionFor(String modelVersions, String name) {
        if (modelVersions == null) return null;
        for (String part : modelVersions.split(",")) {
            String[] kv = part.trim().split("=");
            if (kv.length == 2 && kv[0].equals(name)) return kv[1];
        }
        return null;
    }
}
