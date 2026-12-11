package edu.hpdp.seismicpulse.uc2;

import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.common.Stations;
import edu.hpdp.seismicpulse.uc1.TriggerEvent;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class Uc2EngineTest {
    static final Stations ST = Stations.load();
    static final Uc2Params P = Uc2Params.of(Rules.load("v1"));
    static final long T = 1_562_382_000_000L; // 2019-07-06T03:00:00Z
    static final String CLC = "CI.CLC..HHZ", TOW2 = "CI.TOW2..HHZ", SRT = "CI.SRT..HHZ", JRC2 = "CI.JRC2..HHZ", SLA = "CI.SLA..HHZ";
    static final double LAT = 35.77, LON = -117.60; // CLC yakını

    static TriggerEvent on(String seed, long t) {
        return new TriggerEvent(seed, "TRIGGER_ON", t, 5.0, 0);
    }

    static CatalogMsg pub(String id, int v, long avail, long origin, double lat, double lon) {
        return CatalogMsg.publication(id, v, avail, origin, lat, lon, 3.0);
    }

    /** Satırları "state@zaman:event/v" olarak toplar. */
    static List<String> run(Uc2Engine e, long wm) {
        return run(e, wm, P);
    }

    static List<String> run(Uc2Engine e, long wm, Uc2Params p) {
        List<String> rows = new ArrayList<>();
        e.advance(wm, ST, p, (c, s, t, m) -> rows.add(c.id + " " + s + "@" + (t - T) + (m == null ? "" : ":" + m.id + "/" + m.version)));
        return rows;
    }

    static String cid(long first, String seed) {
        return Uc2Engine.candidateId(first, seed);
    }

    @Test
    void associationLifecycle() {
        Uc2Engine e = new Uc2Engine();
        // A: 4 istasyon → PRELIMINARY, CONFIRMED, (15 s) PENDING_VALIDATION
        e.addTrigger(on(CLC, T));
        e.addTrigger(on(TOW2, T + 1000));
        e.addTrigger(on(SRT, T + 2000));
        e.addTrigger(on(JRC2, T + 15_000)); // tam pencere sınırında: dahil
        e.addTrigger(new TriggerEvent(SLA, "TRIGGER_OFF", T + 3000, 1.0, 0)); // OFF'lar yok sayılır
        // B: 3 istasyon → PRELIMINARY, DISCARDED; C: 2 istasyon → hiç satır yok
        long b = T + 100_000, c = T + 200_000;
        e.addTrigger(on(CLC, b));
        e.addTrigger(on(TOW2, b + 3000));
        e.addTrigger(on(SRT, b + 16_000)); // pencere dışı → yeni aday
        e.addTrigger(on(JRC2, b + 17_000));
        e.addTrigger(on(SLA, b + 18_000));
        e.addTrigger(on(CLC, c));
        e.addTrigger(on(TOW2, c + 1000));
        List<String> rows = run(e, T + 300_000);
        String a = cid(T, CLC), b2 = cid(b + 16_000, SRT);
        assertEquals(List.of(
                a + " PRELIMINARY@2000",
                a + " CONFIRMED@15000",
                a + " PENDING_VALIDATION@15000",
                b2 + " PRELIMINARY@118000",
                b2 + " DISCARDED@131000"), rows);
        assertEquals(0, e.lateItems);
    }

    Uc2Engine confirmed(long f) {
        Uc2Engine e = new Uc2Engine();
        e.addTrigger(on(CLC, f));
        e.addTrigger(on(TOW2, f + 1000));
        e.addTrigger(on(SRT, f + 2000));
        e.addTrigger(on(JRC2, f + 3000));
        return e;
    }

    @Test
    void matchThenRevisionRetractsIt() {
        Uc2Engine e = confirmed(T);
        e.addPublication(pub("ev1", 1, T + 60_000, T - 5000, LAT, LON));
        e.addPublication(pub("ev1", 1, T + 60_000, T - 5000, LAT, LON)); // tekrar yayın: yok sayılır
        e.addPublication(pub("ev1", 2, T + 3_600_000, T + 40_000, LAT, LON)); // origin aday sonrasına kaydı
        String a = cid(T, CLC);
        assertEquals(List.of(a + " PRELIMINARY@2000", a + " CONFIRMED@3000", a + " PENDING_VALIDATION@15000",
                a + " MATCHED@60000:ev1/1", a + " REVISED@4200000"), run(e, T + 5_000_000)); // + 600 s toplama
        assertEquals(1, e.ignoredOldVersions);
    }

    @Test
    void unmatchedAfter24hThenLateCatalogMatches() {
        Uc2Engine e = confirmed(T);
        e.addPublication(pub("late", 1, T + 30 * 3_600_000L, T - 4000, LAT, LON));
        e.addPublication(pub("far", 1, T + 1000, T - 4000, 40.0, -110.0)); // istasyonlara çok uzak
        String a = cid(T, CLC);
        List<String> rows = run(e, T + 31 * 3_600_000L);
        assertEquals(List.of(a + " PRELIMINARY@2000", a + " CONFIRMED@3000", a + " PENDING_VALIDATION@15000",
                a + " UNMATCHED@86400000", a + " MATCHED@108000000:late/1"), rows);
        assertEquals(1, e.ignoredFarEvents);
    }

    @Test
    void greedyLowestScoreWinsAndRevisionCanMoveTheMatch() {
        Uc2Engine e = confirmed(T);
        String a = cid(T, CLC);
        e.addPublication(pub("e1", 1, T + 60_000, T - 20_000, LAT, LON)); // skor ≈ 0,67
        e.addPublication(pub("e2", 1, T + 120_000, T - 2_000, LAT, LON)); // skor ≈ 0,07: e2 alır
        List<String> rows = run(e, T + 800_000);
        assertEquals(List.of(a + " PRELIMINARY@2000", a + " CONFIRMED@3000", a + " PENDING_VALIDATION@15000",
                a + " MATCHED@60000:e1/1", a + " REVISED@720000:e2/1"), rows);
    }

    @Test
    void changesWithinTheDebounceWindowGiveOneRevisedRowOrNone() {
        String a = cid(T, CLC);
        // e1 eşleşir; e2 (daha iyi) gelir; e3 (en iyi) gelir: 600 s içinde iki değişiklik → tek REVISED (e3)
        Uc2Engine e = confirmed(T);
        e.addPublication(pub("e1", 1, T + 60_000, T - 20_000, LAT, LON));
        e.addPublication(pub("e2", 1, T + 120_000, T - 10_000, LAT, LON));
        e.addPublication(pub("e3", 1, T + 300_000, T - 1_000, LAT, LON));
        assertEquals(List.of(a + " PRELIMINARY@2000", a + " CONFIRMED@3000", a + " PENDING_VALIDATION@15000",
                a + " MATCHED@60000:e1/1", a + " REVISED@720000:e3/1"), run(e, T + 2_000_000));
        // e1 eşleşir; e2 alır; e2'nin revizyonu onu uzaklaştırır → eş tekrar e1: REVISED satırı yok
        Uc2Engine f = confirmed(T);
        f.addPublication(pub("e1", 1, T + 60_000, T - 20_000, LAT, LON));
        f.addPublication(pub("e2", 1, T + 120_000, T - 2_000, LAT, LON));
        f.addPublication(pub("e2", 2, T + 200_000, T + 30_000, LAT, LON));
        assertEquals(List.of(a + " PRELIMINARY@2000", a + " CONFIRMED@3000", a + " PENDING_VALIDATION@15000",
                a + " MATCHED@60000:e1/1"), run(f, T + 2_000_000));
    }

    @Test
    void canonicalRulesHaveNoAgendaSlack() {
        // kanonik girdide (jitter 0) pay yok: PRELIMINARY, 3. trigger'ın zamanını watermark geçer geçmez yazılır (UC4 gecikmesi)
        assertEquals(0, P.agendaSlackMs());
        Uc2Engine e = new Uc2Engine();
        e.addTrigger(on(CLC, T));
        e.addTrigger(on(TOW2, T + 1000));
        e.addTrigger(on(SRT, T + 2000));
        assertEquals(List.of(), run(e, T + 1999));
        assertEquals(1, run(e, T + 2000).size());
        assertEquals(P, P.withAgendaSlackMs(null));
    }

    @Test
    void agendaWaitsForTheSlackBehindTheWatermark() {
        Uc2Params q = P.withAgendaSlackMs(10_000L); // jitter'li koşular: --agenda-slack-ms 10000
        Uc2Engine e = new Uc2Engine();
        e.addTrigger(on(CLC, T));
        e.addTrigger(on(TOW2, T + 1000));
        e.addTrigger(on(SRT, T + 2000));
        assertEquals(List.of(), run(e, T + 2000 + q.agendaSlackMs() - 1, q));
        // jitter > L: istasyon kendi saatine göre zamanında, ama watermark trigger'ı geçmiş; pay sayesinde sırasına girer
        e.addTrigger(on(JRC2, T + 2500));
        assertEquals(2, run(e, T + 2500 + q.agendaSlackMs(), q).size()); // PRELIMINARY + CONFIRMED
        assertEquals(0, e.lateItems);
        e.addTrigger(on(SLA, T + 1500)); // payı da aşan gerçekten geç trigger: sayılır
        assertEquals(1, e.lateItems);
    }

    @Test
    void sameResultWhateverTheArrivalOrderAndAdvanceSteps() {
        List<List<String>> results = new ArrayList<>();
        for (int order = 0; order < 2; order++) {
            Uc2Engine e = new Uc2Engine();
            List<Runnable> inputs = new ArrayList<>(List.of(
                    () -> e.addPublication(pub("e1", 1, T + 60_000, T - 3000, LAT, LON)),
                    () -> e.addPublication(pub("e1", 2, T + 7_200_000, T - 2500, LAT, LON)),
                    () -> e.addPublication(pub("e3", 1, T + 40_000, T + 49_000, LAT, LON))));
            for (String s : List.of(CLC, TOW2, SRT, JRC2)) {
                long k = inputs.size();
                inputs.add(() -> e.addTrigger(on(s, T + k * 700)));
                inputs.add(() -> e.addTrigger(on(s, T + 50_000 + k * 500)));
            }
            if (order == 1) java.util.Collections.reverse(inputs);
            inputs.forEach(Runnable::run);
            List<String> rows = new ArrayList<>();
            if (order == 0) {
                rows.addAll(run(e, Long.MAX_VALUE));
            } else {
                for (long wm = T; wm < T + 9_000_000; wm += 7_777) rows.addAll(run(e, wm)); // küçük adımlarla
                rows.addAll(run(e, Long.MAX_VALUE));
            }
            results.add(rows);
        }
        assertEquals(results.get(0), results.get(1));
        assertEquals(true, results.get(0).stream().anyMatch(r -> r.contains("MATCHED")));
    }

    @Test
    void uc4LabelsAreTheVisibleMatchMagnitudeWithVersions() {
        Uc2Engine e = confirmed(T);
        List<String> labels = new ArrayList<>();
        Uc2Engine.Out o = new Uc2Engine.Out() {
            public void candidate(Uc2Engine.Candidate c, String st, long t, Uc2Engine.Event m) {}
            public void label(Uc2Engine.Candidate c, Uc2Engine.Event ev, int v, long t) {
                labels.add("v" + v + ":" + ev.id + "/" + ev.magnitude + "@" + (t - T));
            }
        };
        e.addPublication(CatalogMsg.publication("e1", 1, T + 60_000, T - 5000, LAT, LON, 3.9));
        e.addPublication(CatalogMsg.publication("e1", 2, T + 3_600_000, T - 5000, LAT, LON, 4.2)); // büyüklük revizyonu
        e.addPublication(CatalogMsg.publication("e1", 3, T + 3_700_000, T - 5000, LAT, LON, 4.2)); // değişmeyen: yeni etiket yok
        e.advance(T + 4_000_000, ST, P, o);
        assertEquals(List.of("v1:e1/3.9@60000", "v2:e1/4.2@3600000"), labels);
    }

    @Test
    void labelIsRetractedWhenTheCandidateLosesItsPartnerAndRestoredWhenItComesBack() {
        Uc2Engine e = confirmed(T);
        List<String> rows = new ArrayList<>(), labels = new ArrayList<>();
        Uc2Engine.Out o = new Uc2Engine.Out() {
            public void candidate(Uc2Engine.Candidate c, String st, long t, Uc2Engine.Event m) {
                rows.add(st + "@" + (t - T) + (m == null ? "" : ":" + m.id + "/" + m.version));
            }
            public void label(Uc2Engine.Candidate c, Uc2Engine.Event ev, int v, long t) {
                labels.add("v" + v + ":" + ev.id + "/" + ev.magnitude + "@" + (t - T));
            }
            public void labelRetracted(Uc2Engine.Candidate c, int v, long t) {
                labels.add("v" + v + ":RETRACTED@" + (t - T));
            }
        };
        long debounce = P.revisionDebounceMs();
        e.addPublication(CatalogMsg.publication("e1", 1, T + 60_000, T - 5000, LAT, LON, 3.9));
        // revizyon: origin 40 s önceye → ilk trigger origin'den 30 s'den fazla sonra, eşleşme düşer
        e.addPublication(CatalogMsg.publication("e1", 2, T + 3_600_000, T - 40_000, LAT, LON, 3.9));
        // ikinci revizyon: origin geri gelir → eş yeniden bulunur
        e.addPublication(CatalogMsg.publication("e1", 3, T + 7_200_000, T - 5000, LAT, LON, 4.1));
        e.advance(Long.MAX_VALUE, ST, P, o);
        assertEquals(List.of("PRELIMINARY@2000", "CONFIRMED@3000", "PENDING_VALIDATION@15000", "MATCHED@60000:e1/1",
                "REVISED@" + (3_600_000 + debounce), "REVISED@" + (7_200_000 + debounce) + ":e1/3"), rows);
        assertEquals(List.of("v1:e1/3.9@60000", "v2:RETRACTED@" + (3_600_000 + debounce),
                "v3:e1/4.1@" + (7_200_000 + debounce)), labels);
    }
}
