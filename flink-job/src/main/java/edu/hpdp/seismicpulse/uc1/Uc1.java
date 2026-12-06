package edu.hpdp.seismicpulse.uc1;

import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismo.Dsp;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * UC1 referans kuralı (spec §4 UC1; kursun build/build_fixtures.py::reference_uc1'iyle birebir).
 *
 * Bir Kafka partition'ının mesajları, geldikleri sırayla işlenir. Partition saati wm = görülen heartbeat'lerin ve
 * zamanında gelen chunk bitişlerinin en büyüğü. Her chunk için sırayla:
 * <ol>
 *   <li>aynı başlangıç daha önce görüldüyse: tekrar (sayılır, atılır);</li>
 *   <li>başlangıcı, o kanalda son bırakılan chunk'ın bitişinden önceyse: too late (sayılır, atılır; boşluk olur);</li>
 *   <li>yoksa reorder buffer'a girer ve wm ilerler.</li>
 * </ol>
 * Ardından (tekrar/geç chunk'ta değil) bitiş + L ≤ wm olan chunk'lar başlangıç sırasıyla bırakılır: 1 s'den uzun
 * boşlukta filtre ve STA/LTA sıfırlanır (30 s warm-up STA/LTA'nın içinde), counts → m/s, band-pass, recursive
 * STA/LTA, ON &gt; on / OFF &lt; off.
 *
 * Bütün kararlar yalnızca partition'ın mesaj sırasına bağlıdır: live ve bounded koşu aynı sonucu verir.
 * Girdi bitince (bounded) {@link #flush} her şeyi bırakır (referanstaki release(inf)).
 */
public final class Uc1 {
    private Uc1() {}

    /** Çıktılar. */
    public interface Out {
        void trigger(String seedId, String kind, long timeMs, double ratio);

        void health(String seedId, long minuteMs, long chunks, long duplicates, long tooLate, double gapSeconds,
                    long meanDelayMs);

        default void tooLate(Msg chunk) {}

        /** UC4: TRIGGER_ON'dan sonraki pencere tamamlandı (Pd m, τc s); arrivalWallMs: pencereyi tamamlayan chunk'ın gelişi. */
        default void pwave(String seedId, long triggerMs, double pd, double tauc, long arrivalWallMs) {}

        default void duplicate(Msg chunk) {}
    }

    /**
     * Partition'a gelen bir mesajı işler.
     *
     * @param wm       partition saati (mesajdan önce)
     * @param stations bu partition'daki kanalların durumu (gerekirse eklenir)
     * @return yeni partition saati
     */
    public static long onMessage(Msg m, long wm, Map<String, StationState> stations,
                                 Function<String, Double> sensitivity, Uc1Params p, Out out) {
        if (m.isChunk()) {
            StationState st = stations.computeIfAbsent(m.seedId, k -> new StationState());
            long s = m.eventMs;
            if (!st.seen.add(s)) {
                st.minute(s)[1]++;
                out.duplicate(m);
                return wm;
            }
            if (st.lastEnd != null && s < st.lastEnd) {
                st.minute(s)[2]++;
                out.tooLate(m);
                return wm;
            }
            long end = m.endMs();
            st.buffer.put(s, new StationState.Pending(m, Math.max(0, wm - end)));
            wm = Math.max(wm, end);
        } else {
            wm = Math.max(wm, m.eventMs);
        }
        for (Map.Entry<String, StationState> e : stations.entrySet()) {
            release(e.getKey(), e.getValue(), wm, sensitivity, p, out);
            emitHealth(e.getKey(), e.getValue(), wm, false, p, out);
        }
        return wm;
    }

    /** Girdi bitti: bekleyen her şeyi bırak ve bütün health satırlarını yaz. */
    public static void flush(Map<String, StationState> stations, Function<String, Double> sensitivity, Uc1Params p,
                             Out out) {
        for (Map.Entry<String, StationState> e : stations.entrySet()) {
            release(e.getKey(), e.getValue(), Long.MAX_VALUE - p.latenessMs() - p.maxChunkMs(), sensitivity, p, out);
            emitHealth(e.getKey(), e.getValue(), Long.MAX_VALUE, true, p, out);
        }
    }

    static void release(String seedId, StationState st, long wm, Function<String, Double> sensitivity, Uc1Params p,
                        Out out) {
        if (st.buffer.isEmpty()) return;
        List<Long> ready = new ArrayList<>();
        for (Map.Entry<Long, StationState.Pending> e : st.buffer.entrySet()) {
            if (e.getValue().chunk.endMs() + p.latenessMs() <= wm) ready.add(e.getKey());
        }
        for (long s : ready) {
            StationState.Pending pend = st.buffer.remove(s);
            Msg c = pend.chunk;
            long[] h = st.minute(s);
            if (st.lastEnd != null) {
                if (s - st.lastEnd > p.gapResetMs()) st.reset();
                if (s > st.lastEnd) addGap(st, st.lastEnd, s, p.maxGapSplitMs());
            }
            double[] counts = new double[c.samples.length];
            for (int i = 0; i < counts.length; i++) counts[i] = c.samples[i];
            double[] v = Dsp.countsToVelocity(counts, sensitivity.apply(seedId));
            double[] r = Dsp.recursiveStaLta(Dsp.bandpass(v, st.bandpass), st.staLta, c.samplingRate);
            // açık P pencereleri bu chunk'ın tamamını alır; bu chunk'ta açılan pencere kendi trigger örneğinden başlar
            for (StationState.PwaveWindow w : st.pwave) w.append(v, 0, pend.arrivalWallMs);
            int[] onIdx = triggers(seedId, r, st, s, c.samplingRate, p, out);
            for (int i : onIdx) {
                StationState.PwaveWindow w = new StationState.PwaveWindow(s + Math.round(i * 1000.0 / c.samplingRate),
                        (int) Math.round(p.pwaveWindowS() * c.samplingRate));
                w.append(v, i, pend.arrivalWallMs);
                st.pwave.add(w);
            }
            for (java.util.Iterator<StationState.PwaveWindow> it = st.pwave.iterator(); it.hasNext(); ) {
                StationState.PwaveWindow w = it.next();
                if (w.filled == w.v.length) {
                    double[] pt = Dsp.pdTauc(w.v, c.samplingRate);
                    out.pwave(seedId, w.triggerMs, pt[0], pt[1], w.lastArrivalWallMs);
                    it.remove();
                }
            }
            st.lastEnd = c.endMs();
            h[0]++;
            h[4] += pend.delayMs;
            h[5]++;
        }
        if (st.lastEnd != null) st.seen.headSet(st.lastEnd - p.dedupHorizonMs()).clear();
    }

    /**
     * Boşluğu [from, to) kapsadığı dakikalara böler: kesinti boyunca chunk'sız dakikalar da satır alır
     * (chunks = 0, gap_seconds = 60). Kanalın ilk chunk'ından önceki ve son chunk'ından sonraki boşluk görülemez.
     */
    static void addGap(StationState st, long from, long to, long maxSplitMs) {
        if (to - from > maxSplitMs) { // çok uzun kesinti (ör. eğitim penceresi arası aylar): tamamı devam dakikasına
            st.minute(to)[3] += to - from;
            return;
        }
        for (long m = Math.floorDiv(from, Uc1Params.MINUTE) * Uc1Params.MINUTE; m < to; m += Uc1Params.MINUTE) {
            long overlap = Math.min(to, m + Uc1Params.MINUTE) - Math.max(from, m);
            if (overlap > 0) st.minute(m)[3] += overlap;
        }
    }

    /**
     * Dsp.triggers ile aynı geçişler; eşikler kural dosyasından (v2 deneyi için). peak_ratio: ON satırında eşiği
     * aştığı andaki oran, OFF satırında trigger boyunca görülen en yüksek oran.
     */
    static int[] triggers(String seedId, double[] ratios, StationState st, long firstSampleMs, double fs, Uc1Params p,
                          Out out) {
        int[] on = new int[0];
        Dsp.StaLtaState s = st.staLta;
        double dt = 1000.0 / fs;
        for (int i = 0; i < ratios.length; i++) {
            long t = firstSampleMs + Math.round(i * dt);
            double r = ratios[i];
            if (!s.on && r > p.on()) {
                s.on = true;
                st.peak = r;
                out.trigger(seedId, "TRIGGER_ON", t, r);
                on = java.util.Arrays.copyOf(on, on.length + 1);
                on[on.length - 1] = i;
            } else if (s.on && r < p.off()) {
                s.on = false;
                out.trigger(seedId, "TRIGGER_OFF", t, st.peak);
            } else if (s.on) {
                st.peak = Math.max(st.peak, r);
            }
        }
        return on;
    }

    static void emitHealth(String seedId, StationState st, long wm, boolean all, Uc1Params p, Out out) {
        while (!st.health.isEmpty()) {
            long minute = st.health.firstKey();
            if (!all && p.healthDueAt(minute) > wm) return;
            long[] h = st.health.pollFirstEntry().getValue();
            out.health(seedId, minute, h[0], h[1], h[2], h[3] / 1000.0, h[5] == 0 ? 0 : Math.round((double) h[4] / h[5]));
        }
    }
}
