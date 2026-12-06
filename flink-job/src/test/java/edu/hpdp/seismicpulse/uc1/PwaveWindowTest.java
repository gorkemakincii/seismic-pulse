package edu.hpdp.seismicpulse.uc1;

import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismo.Dsp;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** UC4 girdisi: kursun in_order fixture'ında TRIGGER_ON'dan sonraki 3 s'lik P penceresi = doğrudan Dsp.pdTauc. */
class PwaveWindowTest {
    @Test
    void pdTaucOfTheThreeSecondsAfterTheTrigger() throws Exception {
        List<Msg> msgs = OrderingFixturesTest.load("in_order");
        double sens = OrderingFixturesTest.STATIONS.get("CI.CLC..HHZ").sensitivity();
        List<double[]> got = new ArrayList<>();
        List<Long> on = new ArrayList<>();
        Uc1.Out out = new Uc1.Out() {
            public void trigger(String s, String k, long t, double r) { if (k.equals("TRIGGER_ON")) on.add(t); }
            public void health(String s, long m, long c, long d, long l, double g, long md) {}
            public void pwave(String s, long t, double pd, double tauc, long a) { got.add(new double[]{t, pd, tauc}); }
        };
        Map<String, StationState> st = new HashMap<>();
        long wm = -1;
        Uc1Params p = Uc1Params.of(Rules.load("v1"), 1000);
        for (Msg m : msgs) wm = Uc1.onMessage(m, wm, st, s -> sens, p, out);
        Uc1.flush(st, s -> sens, p, out);

        TreeMap<Long, Double> v = new TreeMap<>(); // örnek zamanı → hız
        for (Msg m : msgs) {
            if (!m.isChunk()) continue;
            for (int i = 0; i < m.samples.length; i++) v.put(m.eventMs + Math.round(i * 10.0), m.samples[i] / sens);
        }
        assertEquals(on.size(), got.size());
        double[] w = v.tailMap(on.get(0), true).values().stream().limit(300).mapToDouble(Double::doubleValue).toArray();
        double[] want = Dsp.pdTauc(w, 100.0);
        assertEquals(on.get(0), (long) got.get(0)[0]);
        assertEquals(want[0], got.get(0)[1], 0.0);
        assertEquals(want[1], got.get(0)[2], 0.0);
    }
}
