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

        public Pending() {}

        Pending(Msg chunk, long delayMs) {
            this.chunk = chunk;
            this.delayMs = delayMs;
        }
    }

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
        resets++;
    }
}
