package edu.hpdp.seismicpulse.uc3;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.ml.Model;
import edu.hpdp.seismicpulse.uc2.CatalogMsg;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Uc3EngineTest {
    static final Path FIX = Path.of(System.getProperty("assets.dir", "../course-assets-v1/course-assets-v1"), "fixtures");
    static final Cells CELLS = Cells.load("f1");
    static final Uc3Params P = Uc3Params.of(Rules.load("v1"), null);
    static final long DAY = Uc3Params.DAY;

    /** slot → hücre → özellikler (yalnız profil satırları). */
    static Map<Long, Map<String, Map<String, Double>>> run(List<CatalogMsg> msgs) {
        Map<Long, Map<String, Map<String, Double>>> out = new HashMap<>();
        Uc3Engine e = new Uc3Engine();
        Uc3Engine.Out o = new Uc3Engine.Out() {
            public void profile(String c, long t, Map<String, Double> f, boolean w) {
                out.computeIfAbsent(t, k -> new HashMap<>()).put(c, f);
            }
            public void prediction(String c, long t, Map<String, Double> f, double p, double b, boolean w) {}
            public void label(String c, long t, int y, long cut, long at) {}
            public void evaluation(String c, long t, double p, double b, int y, boolean w) {}
        };
        for (CatalogMsg m : msgs) e.onMessage(m, CELLS, P, null, o);
        return out;
    }

    static List<CatalogMsg> csv(String name) throws Exception {
        List<CatalogMsg> out = new ArrayList<>();
        List<String> lines = Files.readAllLines(FIX.resolve(name));
        for (String line : lines.subList(1, lines.size())) {
            String[] c = line.split(",", -1);
            long avail = Instant.parse(c[0]).toEpochMilli();
            if ("true".equals(c[9])) {
                CatalogMsg m = new CatalogMsg();
                m.type = CatalogMsg.SLOT_TICK;
                m.timeMs = avail;
                out.add(m);
            } else {
                out.add(CatalogMsg.publication(c[1], Integer.parseInt(c[2]), avail, Instant.parse(c[3]).toEpochMilli(),
                        Double.parseDouble(c[4]), Double.parseDouble(c[5]), Double.parseDouble(c[7])));
            }
        }
        return out;
    }

    static long slot(String key) {
        return Instant.parse(key.substring("slot ".length()).replace("Z", ":00Z")).toEpochMilli();
    }

    /** Kursun üç revizyon fixture'ı: farklar, fixture olayları olmadan aynı hücreye göre (boş katalog → 0). */
    @Test
    void courseRevisionFixtures() throws Exception {
        JsonNode exp = new ObjectMapper().readTree(FIX.resolve("catalog_fixtures_expected.json").toFile());
        int checked = 0;
        for (String file : List.of("revision_m29_to_m31.csv", "revision_moves_cell.csv", "duplicate_publication.csv")) {
            var got = run(csv(file));
            var slots = exp.get(file).fields();
            while (slots.hasNext()) {
                var s = slots.next();
                long t = slot(s.getKey());
                var cells = s.getValue().fields();
                while (cells.hasNext()) {
                    var c = cells.next();
                    String cell = c.getKey().replace("cell ", "");
                    Map<String, Double> f = got.get(t).get(cell);
                    if (c.getValue().isObject()) {
                        var d = c.getValue().fields();
                        while (d.hasNext()) {
                            var kv = d.next();
                            String feat = kv.getKey().replace("_delta", "");
                            assertEquals(kv.getValue().asDouble(), f.get(feat), file + " " + s.getKey() + " " + cell + " " + feat);
                            checked++;
                        }
                    } else { // revision_moves_cell: hücredeki olay sayısı (n_1d)
                        assertEquals(c.getValue().asDouble(), f.get("n_1d"), file + " " + s.getKey() + " " + cell);
                        checked++;
                    }
                }
            }
        }
        assertEquals(9, checked);
    }

    static CatalogMsg tick(long t) {
        CatalogMsg m = new CatalogMsg();
        m.type = CatalogMsg.SLOT_TICK;
        m.timeMs = t;
        return m;
    }

    @Test
    void windowsHoursSinceAndPointInTime() {
        long t0 = Instant.parse("2019-07-08T12:00:00Z").toEpochMilli();
        List<CatalogMsg> msgs = new ArrayList<>(List.of(
                CatalogMsg.publication("a", 1, t0 - 40 * DAY, t0 - 40 * DAY, 35.7, -117.6, 3.5), // 30 g dışı, M3
                CatalogMsg.publication("b", 1, t0 - 10 * DAY, t0 - 10 * DAY, 35.7, -117.6, 2.0),
                CatalogMsg.publication("c", 1, t0 - 3 * DAY, t0 - 3 * DAY, 35.7, -117.6, 1.2),  // < 1,5: sayılmaz
                CatalogMsg.publication("d", 1, t0 - 2 * 3_600_000, t0 - 5 * 3_600_000, 35.7, -117.6, 3.0),
                tick(t0),
                // t0'dan sonra yayınlanan (origin t0'dan önce) olay: topic available_at sırasıyla geldiği için tick'ten
                // sonra işlenir, t0 slotunda sayılmaz (point-in-time)
                CatalogMsg.publication("late", 1, t0 + 60_000, t0 - 3_600_000, 35.7, -117.6, 4.0)));
        Map<String, Double> f = run(msgs).get(t0).get("35.5_-118.0");
        assertEquals(2.0, f.get("n_30d"));   // b, d
        assertEquals(1.0, f.get("n_7d"));    // d
        assertEquals(1.0, f.get("n_1d"));
        assertEquals(1.0, f.get("n_m3_30d"));
        assertEquals(3.0, f.get("max_mag_7d"));
        assertEquals(5.0, f.get("hours_since_m3"), 1e-9);
        assertEquals(416.36, f.get("fault_km"), 1e-9);
        assertEquals(1.0 / CELLS.get("35.5_-118.0").weeklyAvgM15(), f.get("rate_ratio_7d"), 1e-12);
        // M3 hiç yoksa üst sınır
        assertEquals(8760.0, run(List.of(tick(t0))).get(t0).get("35.5_-118.0").get("hours_since_m3"));
        assertEquals(140, run(List.of(tick(t0))).get(t0).size());
    }

    @Test
    void labelsAreDecidedAt14DaysAndJoinedWithPredictions() {
        Model model = Model.parse("{\"model_name\":\"forecast_m3_7d\",\"model_version\":\"t\",\"type\":\"logistic\","
                + "\"feature_version\":\"f1\",\"features\":[\"n_7d\"],\"coefficients\":{\"intercept\":-2.0,\"n_7d\":1.0}}");
        long t0 = Instant.parse("2019-07-08T00:00:00Z").toEpochMilli();
        List<String> labels = new ArrayList<>(), evals = new ArrayList<>();
        Uc3Engine e = new Uc3Engine();
        Uc3Engine.Out o = new Uc3Engine.Out() {
            public void profile(String c, long t, Map<String, Double> f, boolean w) {}
            public void prediction(String c, long t, Map<String, Double> f, double p, double b, boolean w) {
                assertTrue(w); // live_from (07-04) sonrası değil mi? 07-08 > 07-04 → false olmalı
            }
            public void label(String c, long t, int y, long cut, long at) {
                if (c.equals("35.5_-118.0")) labels.add((t - t0) / DAY + ":" + y + "@" + (at - t0) / DAY);
            }
            public void evaluation(String c, long t, double p, double b, int y, boolean w) {
                if (c.equals("35.5_-118.0")) evals.add(y + "/" + Math.round(p * 1000));
            }
        };
        Uc3Params p = new Uc3Params(1.5, 3.0, 8760, 7 * DAY, 14 * DAY, 0.01, 400 * DAY, t0 + DAY, "f1"); // live_from t0+1g
        Uc3Engine.Out o2 = new Uc3Engine.Out() {
            public void profile(String c, long t, Map<String, Double> f, boolean w) {}
            public void prediction(String c, long t, Map<String, Double> f, double pr, double b, boolean w) {
                assertEquals(t < t0 + DAY, w);
            }
            public void label(String c, long t, int y, long cut, long at) { o.label(c, t, y, cut, at); }
            public void evaluation(String c, long t, double pr, double b, int y, boolean w) { o.evaluation(c, t, pr, b, y, w); }
        };
        e.onMessage(tick(t0), CELLS, p, model, o2);
        // (t0, t0+7g] içinde M3 → slot t0'ın etiketi 1; yayın 10. günde (cutoff'tan önce)
        e.onMessage(CatalogMsg.publication("x", 1, t0 + 10 * DAY, t0 + 6 * DAY, 35.7, -117.6, 3.2), CELLS, p, model, o2);
        e.onMessage(tick(t0 + DAY), CELLS, p, model, o2);
        e.onMessage(tick(t0 + 13 * DAY), CELLS, p, model, o2);
        assertEquals(List.of(), labels); // henüz PENDING_LABEL
        e.onMessage(tick(t0 + 14 * DAY), CELLS, p, model, o2);
        e.onMessage(tick(t0 + 15 * DAY), CELLS, p, model, o2);
        assertEquals(List.of("0:1@14", "1:1@15"), labels); // slot 1: (1, 8] gün de 6. günü içerir
        assertEquals(List.of("1/119", "1/119"), evals);     // n_7d = 0 → sigmoid(−2) = 0,119
    }

    @Test
    void scorerCellIdGrid() {
        assertEquals("35.5_-118.0", Cells.cellId(35.77, -117.6));
        assertEquals("32.0_-121.0", Cells.cellId(32.0, -121.0));
        assertEquals(null, Cells.cellId(37.0, -117.0));
        assertEquals(null, Cells.cellId(35.0, -114.0));
    }
}
