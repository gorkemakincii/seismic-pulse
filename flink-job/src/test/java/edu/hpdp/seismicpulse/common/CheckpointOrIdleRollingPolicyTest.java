package edu.hpdp.seismicpulse.common;

import org.apache.flink.streaming.api.functions.sink.filesystem.PartFileInfo;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bulk dosyalar her checkpoint'te ve {@code idleMs} boyunca kayıt almayınca kapanır; kayıt geldikçe kapanmaz
 * (Faz 4: günler boyunca açık kalan yazıcılar TaskManager'ı OOM'a, datanode'u doluluğa düşürmüştü).
 */
class CheckpointOrIdleRollingPolicyTest {

    static PartFileInfo<String> part(long created, long lastUpdate) {
        return new PartFileInfo<>() {
            public String getBucketId() { return "dt=2019-07-06"; }
            public long getCreationTime() { return created; }
            public long getSize() { return 1L << 30; }
            public long getLastUpdateTime() { return lastUpdate; }
        };
    }

    @Test
    void rollsOnEveryCheckpointNeverOnEventsAndAfterIdle() throws Exception {
        var p = new CheckpointOrIdleRollingPolicy<String, String>(ContractSink.IDLE_ROLL_MS);
        var f = part(1_000, 2_000);
        assertTrue(p.shouldRollOnCheckpoint(f), "bulk format: her checkpoint'te kapanır (exactly-once commit)");
        assertFalse(p.shouldRollOnEvent(f, "x"), "boyut ne olursa olsun kayıtla kapanmaz");
        assertFalse(p.shouldRollOnProcessingTime(f, 2_000 + ContractSink.IDLE_ROLL_MS - 1));
        assertTrue(p.shouldRollOnProcessingTime(f, 2_000 + ContractSink.IDLE_ROLL_MS), "boşta kalan gün dosyası kapanır");
        assertFalse(p.shouldRollOnProcessingTime(part(1_000, 50_000), 50_000 + ContractSink.IDLE_ROLL_MS - 1),
                "son kayıttan sayılır, açılıştan değil");
    }
}
