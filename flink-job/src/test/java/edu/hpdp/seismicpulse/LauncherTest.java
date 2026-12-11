package edu.hpdp.seismicpulse;

import edu.hpdp.seismicpulse.common.RunConfig;
import edu.hpdp.seismicpulse.common.Rules;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Launcher'ın Kafka'sız kısmı: katalog başlangıcı (spec §3.2: UC3 warm-up 2019-06-04). */
class LauncherTest {
    @Test
    void catalogStartsAtTheWarmupUnlessOverridden() {
        Rules v1 = Rules.load("v1");
        assertEquals(Instant.parse("2019-06-04T00:00:00Z").toEpochMilli(),
                Launcher.catalogStart(RunConfig.parse(new String[]{"--run-id", "a"}), v1));
        assertEquals(Instant.parse("2000-01-01T00:00:00Z").toEpochMilli(),
                Launcher.catalogStart(RunConfig.parse(new String[]{"--run-id", "a", "--catalog-start", "2000-01-01T00:00:00Z"}), v1));
    }
}
