package edu.hpdp.seismicpulse.uc3;

import edu.hpdp.seismicpulse.ml.Model;
import edu.hpdp.seismicpulse.uc2.CatalogMsg;

import java.io.Serializable;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * UC3 (spec §4 UC3): katalog yayınlarını ve slot tick'lerini topic sırasıyla işler (tek partition, available_at sırası:
 * karar yalnız mesaj sırasına bağlı → live = bounded).
 *
 * <ol>
 *   <li>Son sürüm haritası: event_id → son sürüm (daha eski/aynı sürüm yok sayılır). Revizyon olayı başka hücreye
 *       taşıyabilir; her deprem bir kez sayılır. Izgara dışı olaylar hücresizdir.</li>
 *   <li>Her slot tick'te (00/06/12/18 UTC) 140 hücrenin hepsi için, yalnız o ana kadar yayınlanmış sürümlerle,
 *       origin_time ile sayılan özellikler: n_1d, n_7d, n_30d (M ≥ 1,5), n_m3_30d, max_mag_7d, hours_since_m3
 *       (≤ 8760), rate_ratio_7d (n_7d / uzun vadeli haftalık ortalama), fault_km. Pencereler (t − d, t].</li>
 *   <li>Model verilmişse tahmin (forecast_m3_7d) + base-rate 1 − exp(−7λ); tahminler yeniden yazılmaz.</li>
 *   <li>Etiket: (t, t + 7 g]'de origin'li M ≥ 3 olay varsa 1; t + 14 g'deki ilk slot tick'te o anki sürümlerle karar
 *       verilir (öncesinde PENDING_LABEL, hiç satır yazılmaz) ve tahminle birleştirilip değerlendirme satırı yazılır.</li>
 *   <li>live_from'dan önceki slotlar is_warmup.</li>
 * </ol>
 */
public class Uc3Engine implements Serializable {
    public static class Ev implements Serializable {
        public int version;
        public String cell;
        public long originMs;
        public double magnitude;
    }

    public interface Out {
        void profile(String cell, long slotMs, Map<String, Double> features, boolean warmup);

        void prediction(String cell, long slotMs, Map<String, Double> features, double prediction, double baseline,
                        boolean warmup);

        void label(String cell, long slotMs, int label, long cutoffMs, long decidedAtMs);

        void evaluation(String cell, long slotMs, double prediction, double baseline, int label, boolean warmup);
    }

    public static final String[] FEATURES = {"n_1d", "n_7d", "n_30d", "n_m3_30d", "max_mag_7d", "hours_since_m3",
            "rate_ratio_7d", "fault_km"};

    public HashMap<String, Ev> events = new HashMap<>();
    /** hücre → origin → (event_id → büyüklük): son 30+ gün */
    public HashMap<String, TreeMap<Long, TreeMap<String, Double>>> window = new HashMap<>();
    /** hücre → M ≥ 3 origin'leri (event_id kümesi): hours_since_m3 ve etiketler */
    public HashMap<String, TreeMap<Long, TreeSet<String>>> m3 = new HashMap<>();
    /** etiketi bekleyen slotlar → hücre → [tahmin, base-rate, is_warmup] (model yoksa yalnız slot) */
    public TreeMap<Long, HashMap<String, double[]>> pending = new TreeMap<>();
    public long lastSlotMs = Long.MIN_VALUE;
    public long ignoredOldVersions, slots;

    public void onMessage(CatalogMsg m, Cells cells, Uc3Params p, Model model, Out out) {
        if (m.isPublication()) publication(m, p);
        else if (CatalogMsg.SLOT_TICK.equals(m.type)) slot(m.timeMs, cells, p, model, out);
    }

    void publication(CatalogMsg m, Uc3Params p) {
        Ev old = events.get(m.eventId);
        if (old != null && m.version <= old.version) {
            ignoredOldVersions++;
            return;
        }
        if (old != null) unindex(m.eventId, old, p);
        Ev e = new Ev();
        e.version = m.version;
        e.cell = Cells.cellId(m.lat, m.lon);
        e.originMs = m.originMs;
        e.magnitude = m.magnitude;
        events.put(m.eventId, e);
        if (e.cell != null) {
            window.computeIfAbsent(e.cell, k -> new TreeMap<>()).computeIfAbsent(e.originMs, k -> new TreeMap<>())
                    .put(m.eventId, e.magnitude);
            if (e.magnitude >= p.targetMinMag()) {
                m3.computeIfAbsent(e.cell, k -> new TreeMap<>()).computeIfAbsent(e.originMs, k -> new TreeSet<>()).add(m.eventId);
            }
        }
    }

    void unindex(String id, Ev e, Uc3Params p) {
        if (e.cell == null) return;
        TreeMap<Long, TreeMap<String, Double>> w = window.get(e.cell);
        if (w != null && w.containsKey(e.originMs)) {
            w.get(e.originMs).remove(id);
            if (w.get(e.originMs).isEmpty()) w.remove(e.originMs);
        }
        TreeMap<Long, TreeSet<String>> s = m3.get(e.cell);
        if (s != null && s.containsKey(e.originMs)) {
            s.get(e.originMs).remove(id);
            if (s.get(e.originMs).isEmpty()) s.remove(e.originMs);
        }
    }

    /** Bir hücrenin t anındaki özellikleri (sözleşme sırasıyla). */
    public Map<String, Double> features(Cells.Cell c, long t, Uc3Params p) {
        int n1 = 0, n7 = 0, n30 = 0, n30m3 = 0;
        double max7 = 0.0;
        TreeMap<Long, TreeMap<String, Double>> w = window.get(c.id());
        if (w != null) {
            for (Map.Entry<Long, TreeMap<String, Double>> e : w.subMap(t - 30 * Uc3Params.DAY, false, t, true).entrySet()) {
                long age = t - e.getKey();
                for (double mag : e.getValue().values()) {
                    if (mag >= p.countMinMag()) {
                        n30++;
                        if (age < 7 * Uc3Params.DAY) n7++;
                        if (age < Uc3Params.DAY) n1++;
                    }
                    if (mag >= p.targetMinMag()) n30m3++;
                    if (age < 7 * Uc3Params.DAY) max7 = Math.max(max7, mag);
                }
            }
        }
        double hours = p.hoursCap();
        TreeMap<Long, TreeSet<String>> s = m3.get(c.id());
        if (s != null) {
            Long last = s.floorKey(t);
            if (last != null) hours = Math.min(p.hoursCap(), (t - last) / (double) Uc3Params.HOUR);
        }
        Map<String, Double> f = new LinkedHashMap<>();
        f.put("n_1d", (double) n1);
        f.put("n_7d", (double) n7);
        f.put("n_30d", (double) n30);
        f.put("n_m3_30d", (double) n30m3);
        f.put("max_mag_7d", max7);
        f.put("hours_since_m3", hours);
        f.put("rate_ratio_7d", n7 / Math.max(c.weeklyAvgM15(), p.rateRatioFloor()));
        f.put("fault_km", c.faultKm());
        return f;
    }

    void slot(long t, Cells cells, Uc3Params p, Model model, Out out) {
        if (t <= lastSlotMs) return; // tekrar tick
        lastSlotMs = t;
        slots++;
        boolean warmup = t < p.liveFromMs();
        HashMap<String, double[]> preds = new HashMap<>();
        for (Cells.Cell c : cells.all) {
            Map<String, Double> f = features(c, t, p);
            out.profile(c.id(), t, f, warmup);
            if (model != null) {
                double pr = model.score(f);
                double base = 1.0 - Math.exp(-(p.horizonMs() / (double) Uc3Params.DAY) * c.lambdaM3PerDay());
                out.prediction(c.id(), t, f, pr, base, warmup);
                preds.put(c.id(), new double[]{pr, base, warmup ? 1 : 0});
            }
        }
        if (model != null) pending.put(t, preds);
        // t + 14 g'si geçmiş slotların etiketleri: şu ana kadar yayınlanmış sürümlerle
        while (!pending.isEmpty() && pending.firstKey() + p.labelCutoffMs() <= t) {
            Map.Entry<Long, HashMap<String, double[]>> e = pending.pollFirstEntry();
            long s0 = e.getKey();
            for (Cells.Cell c : cells.all) {
                int y = hasTarget(c.id(), s0, s0 + p.horizonMs()) ? 1 : 0;
                out.label(c.id(), s0, y, s0 + p.labelCutoffMs(), t);
                double[] pr = e.getValue().get(c.id());
                if (pr != null) out.evaluation(c.id(), s0, pr[0], pr[1], y, pr[2] > 0);
            }
        }
        prune(t, p);
    }

    boolean hasTarget(String cell, long fromExclusive, long toInclusive) {
        TreeMap<Long, TreeSet<String>> s = m3.get(cell);
        return s != null && !s.subMap(fromExclusive, false, toInclusive, true).isEmpty();
    }

    void prune(long t, Uc3Params p) {
        long w = t - 31 * Uc3Params.DAY;
        for (TreeMap<Long, TreeMap<String, Double>> m : window.values()) m.headMap(w, false).clear();
        long m3Limit = Math.min(t - (long) (p.hoursCap() * Uc3Params.HOUR) - Uc3Params.DAY,
                pending.isEmpty() ? t : pending.firstKey());
        for (TreeMap<Long, TreeSet<String>> m : m3.values()) m.headMap(m3Limit, false).clear();
        if (Math.floorMod(t, Uc3Params.DAY) == 0) { // günde bir kez yeter
            long e = t - p.eventRetentionMs();
            events.values().removeIf(ev -> ev.originMs < e);
        }
    }
}
