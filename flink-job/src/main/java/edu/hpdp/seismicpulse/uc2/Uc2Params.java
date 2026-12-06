package edu.hpdp.seismicpulse.uc2;

import edu.hpdp.seismicpulse.common.Rules;

import java.io.Serializable;

/** UC2 eşikleri (rules/&lt;v&gt;.yaml uc2.*). */
public record Uc2Params(long assocWindowMs, double assocRadiusKm, int preliminaryAt, int confirmedAt, long matchMinMs,
                        long matchMaxMs, double matchRadiusKm, long revisionWindowMs, long unmatchedAfterMs,
                        long retentionMs, long agendaSlackMs, long revisionDebounceMs) implements Serializable {
    public static Uc2Params of(Rules r) {
        return new Uc2Params(ms(r.d("uc2.assoc_window_s")), r.d("uc2.assoc_radius_km"), (int) r.l("uc2.preliminary_at"),
                (int) r.l("uc2.confirmed_at"), ms(r.d("uc2.match_min_s")), ms(r.d("uc2.match_max_s")),
                r.d("uc2.match_radius_km"), ms(r.d("uc2.revision_window_s")), r.l("uc2.unmatched_after_h") * 3_600_000L,
                r.l("uc2.retention_days") * 86_400_000L, ms(r.d("uc2.agenda_slack_s")), ms(r.d("uc2.revision_debounce_s")));
    }

    /** Koşu başına ajanda payı (--agenda-slack-ms); null → kuraldaki değer. */
    public Uc2Params withAgendaSlackMs(Long slackMs) {
        if (slackMs == null) return this;
        if (slackMs < 0) throw new IllegalArgumentException("--agenda-slack-ms >= 0");
        return new Uc2Params(assocWindowMs, assocRadiusKm, preliminaryAt, confirmedAt, matchMinMs, matchMaxMs, matchRadiusKm,
                revisionWindowMs, unmatchedAfterMs, retentionMs, slackMs, revisionDebounceMs);
    }

    private static long ms(double s) {
        return Math.round(s * 1000);
    }
}
