package edu.hpdp.seismicpulse.ml;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Java = Python ortak test vektörü (spec §4.5): tests/vectors/model_scores.json, gerçek koşuların predictions_avro
 * satırları (özellikler + Flink'in yazdığı tahmin; py/model_vectors.py). Bugünkü Java Model'i aynı değeri vermeli;
 * tests/py/test_ml_platform.py aynı dosyayı py/ml_platform.score'la sınar.
 */
class ModelVectorsTest {
    static final Path VECTORS = Path.of(System.getProperty("vectors", "../tests/vectors/model_scores.json"));

    @Test
    void jarModelsReproduceTheStoredPredictions() throws Exception {
        JsonNode d = new ObjectMapper().readTree(VECTORS.toFile());
        Set<String> models = new TreeSet<>();
        int n = 0;
        for (JsonNode v : d.get("vectors")) {
            Model m = Model.load(v.get("model_name").asText(), v.get("model_version").asText());
            Map<String, Double> x = new LinkedHashMap<>();
            v.get("features").fields().forEachRemaining(e -> x.put(e.getKey(), e.getValue().asDouble()));
            assertEquals(v.get("prediction").asDouble(), m.score(x), 1e-12,
                    v.get("run_id").asText() + " " + v.get("entity_id").asText() + " " + v.get("event_ms").asLong());
            models.add(m.name + "/" + m.version);
            n++;
        }
        assertEquals(Set.of("eew_magnitude/v1", "forecast_m3_7d/v1", "forecast_m3_7d/v2"), models);
        assertTrue(n >= 30, "vektör sayısı " + n);
    }
}
