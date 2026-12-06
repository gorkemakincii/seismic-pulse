package edu.hpdp.seismicpulse.uc4;

import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.common.Stations;
import edu.hpdp.seismicpulse.uc1.PwaveFeature;
import edu.hpdp.seismicpulse.uc2.PreliminaryEvent;
import edu.hpdp.seismo.Dsp;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class Uc4EngineTest {
    static final Stations ST = Stations.load();
    static final Uc4Params P = Uc4Params.of(Rules.load("v1"));
    static final long T = 1_562_383_193_000L;
    static final String[] S = {"CI.CLC..HHZ", "CI.SRT..HHZ", "CI.TOW2..HHZ"};

    static PreliminaryEvent prelim() {
        PreliminaryEvent p = new PreliminaryEvent();
        p.candidateId = "c1";
        p.firstTriggerMs = T;
        for (int i = 0; i < 3; i++) {
            p.seeds.add(S[i]);
            p.triggerMs.add(T + i * 800L);
        }
        return p;
    }

    static PwaveFeature f(int i, double pd, double tauc) {
        return new PwaveFeature(S[i], T + i * 800L, pd, tauc, 0, 0);
    }

    @Test
    void featuresFromTheFirstThreeStationsWhateverTheOrder() {
        List<String> a = new ArrayList<>(), b = new ArrayList<>();
        Uc4Engine e1 = new Uc4Engine(), e2 = new Uc4Engine();
        e1.onPreliminary(prelim(), ST, P, (p, st, f, x) -> a.add(st + " " + x));
        for (int i = 0; i < 3; i++) e1.onFeature(f(i, 1e-5 * (i + 1), 0.5 + i * 0.1), ST, P, (p, st, f, x) -> a.add(st + " " + x));
        for (int i = 2; i >= 0; i--) e2.onFeature(f(i, 1e-5 * (i + 1), 0.5 + i * 0.1), ST, P, (p, st, f, x) -> b.add(st + " " + x));
        e2.onPreliminary(prelim(), ST, P, (p, st, f, x) -> b.add(st + " " + x));
        assertEquals(1, a.size());
        assertEquals(a, b);
        double d2 = Dsp.distanceKm(ST.get(S[0]).lat(), ST.get(S[0]).lon(), ST.get(S[1]).lat(), ST.get(S[1]).lon());
        double d3 = Dsp.distanceKm(ST.get(S[0]).lat(), ST.get(S[0]).lon(), ST.get(S[2]).lat(), ST.get(S[2]).lon());
        double logPd = (Math.log10(1e-5) + Math.log10(2e-5) + Math.log10(3e-5)) / 3;
        double logDist = (Math.log10(1 + d2) + Math.log10(1 + d3)) / 2;
        assertEquals("COMPLETE {mean_log_pd=" + logPd + ", mean_tauc=" + (0.5 + 0.6 + 0.7) / 3 + ", mean_log_dist=" + logDist + "}",
                a.get(0));
    }

    @Test
    void incompleteAfterTimeoutAndInvalidFeatures() {
        List<String> out = new ArrayList<>();
        Uc4Engine e = new Uc4Engine();
        e.onPreliminary(prelim(), ST, P, (p, st, f, x) -> out.add(st));
        e.onFeature(f(0, 1e-5, 0.5), ST, P, (p, st, f, x) -> out.add(st));
        e.expire(T + P.incompleteTimeoutMs() - 1, P, (p, st, f, x) -> out.add(st));
        assertEquals(List.of(), out);
        e.expire(T + P.incompleteTimeoutMs(), P, (p, st, f, x) -> out.add(st));
        assertEquals(List.of("INCOMPLETE"), out);
        Uc4Engine g = new Uc4Engine();
        g.onPreliminary(prelim(), ST, P, (p, st, f, x) -> out.add(st));
        for (int i = 0; i < 3; i++) g.onFeature(f(i, i == 1 ? 0.0 : 1e-5, 0.5), ST, P, (p, st, f, x) -> out.add(st));
        assertEquals(List.of("INCOMPLETE", "INVALID"), out);
    }

    @Test
    void nextDeadlineWithNothingPending() {
        Uc4Engine e = new Uc4Engine();
        assertEquals(null, e.nextDeadline(P));
        e.onFeature(f(0, 1e-5, 0.5), ST, P, (p, st, f, x) -> {});
        assertEquals(T + P.featureRetentionMs(), e.nextDeadline(P));
        e.expire(Long.MAX_VALUE, P, (p, st, f, x) -> {});
        assertEquals(null, e.nextDeadline(P));
    }
}
