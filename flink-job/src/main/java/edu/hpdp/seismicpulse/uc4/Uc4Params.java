package edu.hpdp.seismicpulse.uc4;

import edu.hpdp.seismicpulse.common.Rules;

import java.io.Serializable;

/** UC4 eşikleri (rules uc4.*). */
public record Uc4Params(int stations, double alertMinMag, long incompleteTimeoutMs, long featureRetentionMs)
        implements Serializable {
    public static Uc4Params of(Rules r) {
        return new Uc4Params((int) r.l("uc4.stations"), r.d("uc4.alert_min_mag"),
                Math.round(r.d("uc4.incomplete_timeout_s") * 1000), Math.round(r.d("uc4.feature_retention_s") * 1000));
    }
}
