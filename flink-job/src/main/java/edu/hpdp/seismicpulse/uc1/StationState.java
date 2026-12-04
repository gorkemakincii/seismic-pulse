package edu.hpdp.seismicpulse.uc1;

import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismo.Dsp;

import java.io.Serializable;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Bir kanalın UC1 durumu. Küçük tutulur: filtre + STA/LTA birkaç sayı; reorder buffer yalnız henüz bırakılmamış
 * chunk'ları (≈ L + gecikme kadar) tutar; tekrar kontrolü için başlangıç zamanları (dedup ufku kadar).
 */
public class StationState implements Serializable {
    /** Bekleyen chunk ve geldiği andaki gecikmesi (partition saati − chunk bitişi, ≥ 0). */
    public static class Pending implements Serializable {
        public Msg chunk;
        public long delayMs;
        public long arrivalWallMs;

        public Pending() {}

        Pending(Msg chunk, long delayMs) {
            this.chunk = chunk;
            this.delayMs = delayMs;
            this.arrivalWallMs = chunk.arrivalWallMs;
        }
    }

    /** UC4: TRIGGER_ON'dan sonraki P penceresi (ham hız, m/s); dolunca Pd/τc hesaplanır. */
    public static class PwaveWindow implements Serializable {
        public long triggerMs;
        public double[] v;
        public int filled;
        public long lastArrivalWallMs;

        public PwaveWindow() {}

        PwaveWindow(long triggerMs, int n) {
            this.triggerMs = triggerMs;
            this.v = new double[n];
        }

        /** v[from..]'i ekler; dolduysa true. */
        boolean append(double[] x, int from, long arrivalWallMs) {
            int k = Math.min(x.length - from, v.length - filled);
            if (k > 0) {
                System.arraycopy(x, from, v, filled, k);
                filled += k;
                lastArrivalWallMs = Math.max(lastArrivalWallMs, arrivalWallMs);
            }
            return filled == v.length;
        }
    }

    public java.util.ArrayList<PwaveWindow> pwave = new java.util.ArrayList<>();

    public TreeMap<Long, Pending> buffer = new TreeMap<>();
    public TreeSet<Long> seen = new TreeSet<>();
    /** Son bırakılan chunk'ın bitişi; null = henüz yok. */
    public Long lastEnd;
    public Dsp.SosState bandpass = Dsp.bandpassInit();
    public Dsp.StaLtaState staLta = new Dsp.StaLtaState();
    public long resets;
    /** Açık trigger boyunca görülen en yüksek STA/LTA (TRIGGER_OFF satırının peak_ratio'su). */
    public double peak;
    /** dakika → [chunks, duplicates, too_late, gap_ms, delay_sum_ms, delay_n] */
    public TreeMap<Long, long[]> health = new TreeMap<>();

    long[] minute(long eventMs) {
        return health.computeIfAbsent(Math.floorDiv(eventMs, Uc1Params.MINUTE) * Uc1Params.MINUTE, k -> new long[6]);
    }

    void reset() {
        bandpass = Dsp.bandpassInit();
        staLta = new Dsp.StaLtaState();
        pwave.clear(); // boşluğu aşan bir P penceresi eksik olurdu
        resets++;
    }
}
