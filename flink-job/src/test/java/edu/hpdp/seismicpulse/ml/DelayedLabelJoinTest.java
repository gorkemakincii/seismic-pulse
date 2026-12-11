package edu.hpdp.seismicpulse.ml;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Ortak gecikmeli etiket join'i: her (tahmin sürümü, etiket sürümü) çifti bir kez, gelme sırasından bağımsız. */
class DelayedLabelJoinTest {
    static PredictionEvent pred(String version, double p) {
        PredictionEvent e = new PredictionEvent();
        e.modelName = "eew_magnitude";
        e.modelVersion = version;
        e.entityId = "c1";
        e.eventMs = 100;
        e.prediction = p;
        return e;
    }

    static LabelEvent label(int v, double y) {
        return new LabelEvent("eew_magnitude", "c1", 100, y, v, 200 + v, "ev/" + v);
    }

    static List<String> run(List<Object> inputs) {
        DelayedLabelJoin.JoinState s = new DelayedLabelJoin.JoinState();
        List<String> out = new ArrayList<>();
        for (Object o : inputs) {
            List<DelayedLabelJoin.Evaluation> ev = o instanceof PredictionEvent p ? s.onPrediction(p) : s.onLabel((LabelEvent) o);
            ev.forEach(e -> out.add(e.prediction.modelVersion + "×L" + e.label.labelVersion));
        }
        out.sort(null);
        return out;
    }

    @Test
    void everyPairOnceWhateverTheOrder() {
        List<Object> a = List.of(pred("v1", 4.2), label(1, 4.4), label(2, 4.5), pred("v2", 4.3), pred("v1", 9.9), label(2, 4.5));
        List<Object> b = List.of(label(2, 4.5), label(1, 4.4), pred("v2", 4.3), pred("v1", 4.2));
        assertEquals(List.of("v1×L1", "v1×L2", "v2×L1", "v2×L2"), run(a));
        assertEquals(run(a), run(b));
    }

    @Test
    void reEvaluatedWhenTheLabelChanges() {
        DelayedLabelJoin.JoinState s = new DelayedLabelJoin.JoinState();
        assertEquals(0, s.onPrediction(pred("v1", 4.2)).size()); // PENDING: etiket yok
        assertEquals(4.4, s.onLabel(label(1, 4.4)).get(0).label.label);
        assertEquals(4.6, s.onLabel(label(2, 4.6)).get(0).label.label); // revizyon → yeniden değerlendirme
    }

    @Test
    void retractedLabelGivesARetractedEvaluationRow() {
        DelayedLabelJoin.JoinState s = new DelayedLabelJoin.JoinState();
        s.onPrediction(pred("v1", 4.2));
        var decided = MlRecords.evaluation("r", s.onLabel(label(1, 4.4)).get(0));
        assertEquals("DECIDED", decided.get("label_status"));
        assertEquals(0.2, (Double) decided.get("abs_err"), 1e-12);
        // aday eşini kaybetti (UC2 REVISED, eş yok): sürüm 2 etiketi geri çeker
        LabelEvent r = LabelEvent.retraction("eew_magnitude", "c1", 100, 2, 900);
        var lab = MlRecords.label("r", r);
        assertEquals("RETRACTED", lab.get("label_status"));
        assertTrue(Double.isNaN((Double) lab.get("label")));
        var ev = s.onLabel(r);
        assertEquals(1, ev.size(), "geri çekme de etiket değişikliğidir: yeni değerlendirme satırı");
        var row = MlRecords.evaluation("r", ev.get(0));
        assertEquals("RETRACTED", row.get("label_status"));
        assertEquals(2, row.get("label_version"));
        assertTrue(Double.isNaN((Double) row.get("abs_err")));
        assertNull(row.get("sq_err_baseline"));
        // sonradan yeni eş gelirse sürüm 3 yine değerlendirilir
        assertEquals("DECIDED", MlRecords.evaluation("r", s.onLabel(label(3, 4.1)).get(0)).get("label_status"));
        assertEquals(0, s.onLabel(r).size(), "aynı sürüm ikinci kez gelmez");
    }
}
