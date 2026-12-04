package edu.hpdp.seismicpulse.uc1;

import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.Rules;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** station_health: boşluk kapsadığı dakikalara bölünür, kesinti süren dakikalar da satır alır. */
class HealthGapTest {
    static final long T = 1_562_382_000_000L; // dakika başı

    @Test
    void gapIsSplitAcrossMinutesAndEmptyMinutesGetRows() {
        Uc1Params p = Uc1Params.of(Rules.load("v1"), 1000);
        List<String> rows = new ArrayList<>();
        Uc1.Out out = new Uc1.Out() {
            public void trigger(String s, String k, long t, double r) {}
            public void health(String s, long m, long c, long d, long l, double g, long md) {
                rows.add((m - T) / 60_000 + ":" + c + "/" + g);
            }
        };
        Map<String, StationState> st = new HashMap<>();
        long wm = -1;
        List<Msg> msgs = new ArrayList<>();
        for (long t = 0; t < 10_000; t += 2000) msgs.add(Msg.chunk("CI.CLC..HHZ", T + t, 100.0, new int[200]));
        for (long t = 130_000; t < 140_000; t += 2000) msgs.add(Msg.chunk("CI.CLC..HHZ", T + t, 100.0, new int[200]));
        for (Msg m : msgs) wm = Uc1.onMessage(m, wm, st, s -> 6.27e8, p, out);
        Uc1.flush(st, s -> 6.27e8, p, out);
        // dakika 0: 5 chunk; satırı yazıldığında kesinti henüz bilinmiyor (geç gelen chunk hâlâ kabul edilebilir),
        // boşluğun 10–60 s'lik kısmı sonradan aynı dakikaya ek satır olarak yazılır (scorer toplar).
        // dakika 1: chunk yok, 60 s; dakika 2: 120–130 s = 10 s, 5 chunk
        assertEquals(List.of("0:5/0.0", "0:0/50.0", "1:0/60.0", "2:5/10.0"), rows);
    }
}
