package edu.hpdp.seismicpulse.uc3;

import edu.hpdp.seismicpulse.ml.Model;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Ortak skorlama fonksiyonu; aynı vektör py/ml_platform.py'nin kendi testinde de kullanılır. */
class ModelTest {
    static final String LIN = "{\"model_name\":\"eew_magnitude\",\"model_version\":\"t\",\"type\":\"linear\",\"feature_version\":\"x\","
            + "\"features\":[\"a\",\"b\"],\"coefficients\":{\"intercept\":1.5,\"a\":2.0,\"b\":-0.5}}";

    @Test
    void linearAndLogistic() {
        Model m = Model.parse(LIN);
        assertEquals(1.5 + 2.0 * 3 - 0.5 * 4, m.score(Map.of("a", 3.0, "b", 4.0)), 1e-12);
        Model l = Model.parse(LIN.replace("linear", "logistic"));
        assertEquals(1 / (1 + Math.exp(-5.5)), l.score(Map.of("a", 3.0, "b", 4.0)), 1e-12);
        assertThrows(IllegalArgumentException.class, () -> m.score(Map.of("a", 1.0)));
        assertEquals("v2", Model.versionFor("forecast_m3_7d=v2, eew_magnitude=v1", "forecast_m3_7d"));
        assertEquals(null, Model.versionFor("", "forecast_m3_7d"));
    }

    /** v2: log1p dönüşümü ve çıktı alanı (aynı vektör py/ml_platform.py self-test'inde). */
    @Test
    void transformsAndOutputFields() {
        Model m = Model.parse(LIN.replace("}}", "},\"transforms\":{\"a\":\"log1p\"},\"output_fields\":[\"lift\"]}"));
        assertEquals(1.5 + 2.0 * Math.log1p(3) - 0.5 * 4, m.score(Map.of("a", 3.0, "b", 4.0)), 1e-12);
        assertEquals(java.util.List.of("lift"), m.outputFields);
        assertThrows(IllegalArgumentException.class,
                () -> Model.parse(LIN.replace("}}", "},\"transforms\":{\"a\":\"sqrt\"}}")));
        assertThrows(IllegalArgumentException.class,
                () -> Model.parse(LIN.replace("}}", "},\"transforms\":{\"c\":\"log1p\"}}")));
    }
}
