package edu.hpdp.seismicpulse.uc3;

import edu.hpdp.seismicpulse.common.Rules;

import java.io.Serializable;
import java.time.Instant;

/** UC3 eşikleri (rules uc3.*) + koşunun live_from'u (öncesi is_warmup). */
public record Uc3Params(double countMinMag, double targetMinMag, double hoursCap, long horizonMs, long labelCutoffMs,
                        double rateRatioFloor, long eventRetentionMs, long liveFromMs, String featureVersion)
        implements Serializable {
    public static final long HOUR = 3_600_000L, DAY = 24 * HOUR;

    public static Uc3Params of(Rules r, Long liveFromOverride) {
        long liveFrom = liveFromOverride != null ? liveFromOverride : Instant.parse(r.s("uc3.live_from")).toEpochMilli();
        return new Uc3Params(r.d("uc3.count_min_mag"), r.d("uc3.target_min_mag"), r.d("uc3.hours_since_cap"),
                r.l("uc3.horizon_days") * DAY, r.l("uc3.label_cutoff_days") * DAY, r.d("uc3.rate_ratio_floor"),
                r.l("uc3.event_retention_days") * DAY, liveFrom, r.s("uc3.feature_version"));
    }
}
