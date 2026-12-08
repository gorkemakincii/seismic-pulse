package edu.hpdp.seismicpulse.common;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Başlatıcı parametreleri (provenance'ın temeli; {@link RulesAndContractTest#runConfigValidates} temel kuralları sınar):
 * varsayılanlar, --feature-version reddi, --resume, konumsal / değersiz argümanlar, --uc kümesi, zaman alanları.
 */
class RunConfigTest {

    static RunConfig parse(String... a) {
        return RunConfig.parse(a);
    }

    @Test
    void defaultsAreTheCanonicalSetup() {
        RunConfig c = parse("--run-id", "r1");
        assertEquals(RunConfig.LIVE, c.mode);
        assertTrue(c.live());
        assertFalse(c.bounded());
        assertEquals("v1", c.ruleVersion);
        assertEquals(1000L, c.latenessMs);
        assertEquals(60_000L, c.checkpointMs);
        assertEquals(0L, c.idleMs);
        assertEquals("kafka:19092", c.bootstrap);
        assertEquals("seis.waveform.chunks", c.chunksTopic);
        assertEquals("seis.catalog.feed", c.catalogTopic);
        assertEquals("seismic-r1", c.group, "her run_id kendi consumer group'u (deney 3: v2 yeni group'la en eskiden)");
        assertEquals("course-assets-v1", c.assetsVersion);
        assertTrue(c.kafkaOut);
        assertNull(c.agendaSlackMs, "pay verilmezse kural dosyasındaki");
        assertFalse(c.resume);
        assertNull(c.startMs);
        assertNull(c.endMs);
        assertNull(c.featureVersion);
        assertEquals("hdfs://namenode:8020/seismic/live/triggers_avro", c.tableDir(Contract.TRIGGERS));
    }

    @Test
    void featureVersionComesOnlyFromTheRuleFile() {
        var e = assertThrows(IllegalArgumentException.class, () -> parse("--run-id", "r1", "--feature-version", "f2"));
        assertTrue(e.getMessage().contains("uc3.feature_version"), e.getMessage());
    }

    @Test
    void resumeAndBooleanFlags() {
        assertTrue(parse("--run-id", "r1", "--resume").resume, "değersiz bayrak = true");
        assertTrue(parse("--resume", "--run-id", "r1").resume);
        assertFalse(parse("--run-id", "r1", "--resume", "false").resume);
        assertFalse(parse("--run-id", "r1", "--kafka-out", "false").kafkaOut);
        assertEquals(0L, parse("--run-id", "r1", "--agenda-slack-ms", "0").agendaSlackMs);
    }

    @Test
    void malformedArgumentsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> parse("--run-id", "r1", "fazla"), "konumsal argüman");
        assertThrows(IllegalArgumentException.class, () -> parse("--run-id"), "değersiz zorunlu alan");
        assertThrows(IllegalArgumentException.class, () -> parse("--run-id", "--mode", "live"), "run_id değeri yok");
        assertThrows(IllegalArgumentException.class, () -> parse("--run-id", "  "), "boş run_id");
        assertThrows(IllegalArgumentException.class, () -> parse("--run-id", "r/1"), "run_id yol karakteri");
        assertThrows(IllegalArgumentException.class, () -> parse("--run-id", "r1", "--mode", "batch"));
        assertThrows(IllegalArgumentException.class, () -> parse("--run-id", "r1", "--uc", "0"));
        assertThrows(NumberFormatException.class, () -> parse("--run-id", "r1", "--uc", "x"));
        assertThrows(java.time.format.DateTimeParseException.class, () -> parse("--run-id", "r1", "--start", "2019-07-06"));
    }

    @Test
    void ucSetIsSortedAndDeduplicated() {
        assertEquals("1,2,4", parse("--run-id", "r1", "--uc", "4, 2,1,4").ucsString());
        assertEquals("", parse("--run-id", "r1").ucsString(), "boş küme = bütün UC'ler (Launcher)");
    }

    @Test
    void timesAndProvenanceFields() {
        RunConfig c = parse("--mode", "bounded", "--run-id", "b.1_x-2", "--start", "2019-07-04T00:00:00Z",
                "--end", "2019-07-18T00:00:00Z", "--catalog-start", "2000-01-01T00:00:00Z",
                "--uc3-live-from", "2019-07-04T00:00:00Z", "--replay-speed", "max", "--replay-offset-ms", "-5",
                "--code-commit", "abc123", "--lateness-ms", "5000", "--out", "file:///tmp/o");
        assertTrue(c.bounded());
        assertEquals(1_562_198_400_000L, c.startMs);
        assertEquals(1_563_408_000_000L, c.endMs);
        assertEquals(14 * 86_400_000L, c.endMs - c.startMs);
        assertEquals(946_684_800_000L, c.catalogStartMs);
        assertEquals(c.startMs, c.uc3LiveFromMs);
        assertEquals("max", c.replaySpeed);
        assertEquals(-5L, c.replayOffsetMs);
        assertEquals("abc123", c.codeCommit);
        assertEquals(5000L, c.latenessMs);
        assertEquals("file:///tmp/o/bounded/candidates_avro", c.tableDir(Contract.CANDIDATES));
        assertEquals("max", c.raw.get("replay-speed"), "experiment_runs.args ham parametreleri tutar");
    }
}
