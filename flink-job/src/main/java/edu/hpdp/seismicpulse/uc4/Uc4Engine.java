package edu.hpdp.seismicpulse.uc4;

import edu.hpdp.seismicpulse.common.Stations;
import edu.hpdp.seismicpulse.uc1.PwaveFeature;
import edu.hpdp.seismicpulse.uc2.PreliminaryEvent;
import edu.hpdp.seismo.Dsp;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * UC4 (spec §4 UC4): her PRELIMINARY aday için, ilk 3 istasyonun (trigger sırasıyla) her birinin kendi trigger'ından
 * sonraki 3 s'lik P penceresi tamamlanınca özellikler: mean(log10 Pd), mean(τc), mean_log_dist = ilk istasyondan 2. ve
 * 3. istasyona uzaklıkların log10(1 + d) ortalaması. Katalogdan hiçbir şey kullanılmaz.
 *
 * Girdilerin geliş sırası sonucu değiştirmez (özellik değerleri yalnız P pencerelerine bağlı). Pencere
 * {@code incomplete_timeout_s} içinde tamamlanmazsa (ör. boşluk pencereyi kesti) aday INCOMPLETE yazılır, tahmin yok;
 * Pd ≤ 0 ya da τc tanımsızsa INVALID.
 */
public class Uc4Engine implements Serializable {
    public static final String[] FEATURES = {"mean_log_pd", "mean_tauc", "mean_log_dist"};

    public interface Out {
        /** status: COMPLETE (features dolu) | INCOMPLETE | INVALID. */
        void result(PreliminaryEvent p, String status, PwaveFeature[] f, Map<String, Double> features);
    }

    public HashMap<String, PwaveFeature> features = new HashMap<>();
    public TreeMap<Long, TreeSet<String>> featuresByTime = new TreeMap<>();
    public TreeMap<String, PreliminaryEvent> pending = new TreeMap<>();
    public long complete, incomplete, invalid;

    public void onFeature(PwaveFeature f, Stations st, Uc4Params p, Out out) {
        features.put(f.key(), f);
        featuresByTime.computeIfAbsent(f.triggerMs, k -> new TreeSet<>()).add(f.key());
        for (Iterator<PreliminaryEvent> it = pending.values().iterator(); it.hasNext(); ) {
            if (tryComplete(it.next(), st, p, out)) it.remove();
        }
    }

    public void onPreliminary(PreliminaryEvent e, Stations st, Uc4Params p, Out out) {
        if (!tryComplete(e, st, p, out)) pending.put(e.candidateId, e);
    }

    boolean tryComplete(PreliminaryEvent e, Stations st, Uc4Params p, Out out) {
        PwaveFeature[] f = new PwaveFeature[p.stations()];
        for (int i = 0; i < f.length; i++) {
            f[i] = features.get(e.seeds.get(i) + "|" + e.triggerMs.get(i));
            if (f[i] == null) return false;
        }
        double logPd = 0, tauc = 0, logDist = 0;
        for (PwaveFeature x : f) {
            if (!(x.pd > 0) || !Double.isFinite(x.tauc)) {
                invalid++;
                out.result(e, "INVALID", f, null);
                return true;
            }
            logPd += Math.log10(x.pd);
            tauc += x.tauc;
        }
        Stations.Station first = st.get(e.seeds.get(0));
        for (int i = 1; i < f.length; i++) {
            Stations.Station s = st.get(e.seeds.get(i));
            logDist += Math.log10(1 + Dsp.distanceKm(first.lat(), first.lon(), s.lat(), s.lon()));
        }
        Map<String, Double> x = new LinkedHashMap<>();
        x.put("mean_log_pd", logPd / f.length);
        x.put("mean_tauc", tauc / f.length);
        x.put("mean_log_dist", logDist / (f.length - 1));
        complete++;
        out.result(e, "COMPLETE", f, x);
        return true;
    }

    /** Süresi dolan adaylar INCOMPLETE; eski P özellikleri silinir. */
    public void expire(long wm, Uc4Params p, Out out) {
        for (Iterator<PreliminaryEvent> it = pending.values().iterator(); it.hasNext(); ) {
            PreliminaryEvent e = it.next();
            if (e.firstTriggerMs + p.incompleteTimeoutMs() <= wm) {
                PwaveFeature[] f = new PwaveFeature[p.stations()];
                for (int i = 0; i < f.length; i++) f[i] = features.get(e.seeds.get(i) + "|" + e.triggerMs.get(i));
                incomplete++;
                out.result(e, "INCOMPLETE", f, null);
                it.remove();
            }
        }
        while (!featuresByTime.isEmpty() && featuresByTime.firstKey() + p.featureRetentionMs() <= wm) {
            for (String k : featuresByTime.pollFirstEntry().getValue()) features.remove(k);
        }
    }

    /** Bir sonraki süre dolumu (timer için). */
    public Long nextDeadline(Uc4Params p) {
        Long a = pending.values().stream().map(e -> e.firstTriggerMs + p.incompleteTimeoutMs()).min(Long::compare).orElse(null);
        Long b = featuresByTime.isEmpty() ? null : featuresByTime.firstKey() + p.featureRetentionMs();
        if (a == null) return b; // dikkat: iç içe ?: Long/long karışınca null'ı kutudan çıkarıp NPE verir
        if (b == null) return a;
        return Math.min(a, b);
    }
}
