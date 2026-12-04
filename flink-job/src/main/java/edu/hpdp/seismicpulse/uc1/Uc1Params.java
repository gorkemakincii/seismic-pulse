package edu.hpdp.seismicpulse.uc1;

import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismo.Dsp;

import java.io.Serializable;

/** UC1 eşikleri (rules/&lt;v&gt;.yaml) + koşunun L değeri. */
public record Uc1Params(long latenessMs, double on, double off, long gapResetMs, long maxChunkMs, long dedupHorizonMs,
                        long healthGraceMs, String ruleVersion, double pwaveWindowS, long maxGapSplitMs) implements Serializable {
    public static final long MINUTE = 60_000L;

    public static Uc1Params of(Rules r, long latenessMs) {
        // Kursun recursiveStaLta'sı pencereleri sabit kullanır; kural dosyası farklı bir şey iddia etmesin.
        if (r.d("uc1.sta_s") != Dsp.STA_SECONDS || r.d("uc1.lta_s") != Dsp.LTA_SECONDS) {
            throw new IllegalStateException("uc1.sta_s/lta_s kursun helper'ındaki sabitlerle aynı olmalı");
        }
        if (r.l("uc1.health_minute_s") != 60) throw new IllegalStateException("health dakikası 60 s");
        return new Uc1Params(latenessMs, r.d("uc1.on"), r.d("uc1.off"), Math.round(r.d("uc1.gap_reset_s") * 1000),
                r.l("uc1.max_chunk_ms"), r.l("uc1.dedup_horizon_s") * 1000, r.l("uc1.health_grace_s") * 1000, r.version,
                r.d("uc4.window_s"), r.l("uc1.max_gap_split_h") * 3_600_000L);
    }

    /** Dakika m'nin health satırı, partition saati bu değere ulaşınca yazılır. */
    long healthDueAt(long minute) {
        return minute + MINUTE + latenessMs + maxChunkMs + healthGraceMs;
    }
}
