package edu.hpdp.seismicpulse.spike;

import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.PartitionClock;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Kafka'sız: aynı build() fonksiyonu, yerel MiniCluster, sentetik chunk + heartbeat akışı. */
class SpikePipelineTest {
    private static final long T0 = 1_562_382_000_000L; // 2019-07-06T03:00:00Z
    private static final long L = 1000;

    private static Msg chunk(String seed, long start, int partition) {
        Msg m = Msg.chunk(seed, start, 100.0, new int[200]);
        m.partition = partition;
        return m;
    }

    private static Msg hb(long t, int partition) {
        Msg m = Msg.heartbeat(t);
        m.partition = partition;
        return m;
    }

    private static DataStream<Msg> source(StreamExecutionEnvironment env, List<Msg> msgs) {
        return env.fromData(msgs).assignTimestampsAndWatermarks(SpikeJob.watermarks(L, 0));
    }

    @Test
    void timerFiresFromHeartbeatsAloneAndLateChunkGoesToSideOutput() throws Exception {
        List<Msg> msgs = new ArrayList<>();
        // İstasyon A: ilk dakikada 30 chunk (2 s), sonra sessiz.
        for (int i = 0; i < 30; i++) {
            msgs.add(chunk("CI.A..HHZ", T0 + i * 2000L, 0));
            msgs.add(hb(T0 + i * 2000L + 2000, 0));
        }
        // Yalnızca heartbeat'lerle 2 dakika daha: A'nın timer'ı bunlarla ateşlenmeli.
        for (long t = T0 + 61_000; t <= T0 + 180_000; t += 1000) msgs.add(hb(t, 0));
        // Partition saati çoktan geçmiş chunk → too late.
        msgs.add(chunk("CI.A..HHZ", T0 + 10_000, 0));
        msgs.add(hb(T0 + 181_000, 0));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var onTime = SpikeJob.partitionClock(source(env, msgs), L);
        List<String> lateRows = new ArrayList<>();
        onTime.getSideOutput(PartitionClock.TOO_LATE).map(SpikeJob::chunkKey)
                .executeAndCollect("late").forEachRemaining(lateRows::add);
        assertEquals(List.of("CI.A..HHZ," + (T0 + 10_000)), lateRows);

        // Ayrı bir koşuda ana çıktı (executeAndCollect her seferinde job'ı yeniden kurar).
        StreamExecutionEnvironment env2 = StreamExecutionEnvironment.getExecutionEnvironment();
        env2.setParallelism(1);
        List<String> rows = new ArrayList<>();
        SpikeJob.build(source(env2, msgs), "test", L).executeAndCollect("minutes")
                .forEachRemaining(r -> rows.add(r.logicalKey()));
        assertEquals(List.of("CI.A..HHZ," + T0 + ",30,6000"), rows);
    }

    /**
     * İki partition, iki ayrı kaynak (her biri kendi watermark üreteciyle, Kafka split'leri gibi).
     * B'nin bir chunk'ı kendi partition'ında heartbeat'lerden sonra gelir; geç kalıp kalmadığına yalnızca
     * B'nin saati karar verir. Partition 0 ne kadar ileri giderse gitsin sonuç aynı olmalı.
     */
    @Test
    void lateDecisionUsesOwnPartitionClockAndEveryOnTimeChunkIsCounted() throws Exception {
        List<Msg> p0 = new ArrayList<>();
        List<Msg> p1 = new ArrayList<>();
        for (int s = 0; s < 120; s++) {
            if (s % 2 == 0) p0.add(chunk("CI.A..HHZ", T0 + s * 1000L, 0));
            p0.add(hb(T0 + s * 1000L + 1000, 0));
        }
        for (int s = 0; s < 120; s++) {
            long start = T0 + s * 1000L;
            if (s % 2 == 0 && s != 20 && s != 40) p1.add(chunk("CI.B..HHZ", start, 1));
            p1.add(hb(start + 1000, 1));
            // Partition saati = (görülen en büyük chunk bitişi / heartbeat) − L − 1.
            // s=20 chunk'ı (bitiş T0+22 s) heartbeat T0+22 s'den sonra gelir: saat 20999 < 22000 → zamanında.
            if (s == 21) p1.add(chunk("CI.B..HHZ", T0 + 20_000, 1));
            // s=40 chunk'ı (bitiş T0+42 s) heartbeat T0+44 s'den sonra gelir: saat 42999 ≥ 42000 → geç.
            if (s == 43) p1.add(chunk("CI.B..HHZ", T0 + 40_000, 1));
        }
        for (int run = 0; run < 2; run++) {
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(1);
            // run 0: p0 önce birleşir; run 1: p1 önce. Birleşik watermark iki kaynağın minimumudur.
            DataStream<Msg> a = source(env, run == 0 ? p0 : p1), b = source(env, run == 0 ? p1 : p0);
            var onTime = SpikeJob.partitionClock(a.union(b), L);
            var minutes = SpikeJob.count(onTime, "t");
            DataStream<String> all = minutes.map(StationMinute::logicalKey)
                    .union(onTime.getSideOutput(PartitionClock.TOO_LATE).map(m -> "late," + SpikeJob.chunkKey(m)))
                    .union(minutes.getSideOutput(StationMinuteCounter.CLOSED_MINUTE).map(m -> "closed," + SpikeJob.chunkKey(m)));
            List<String> rows = new ArrayList<>();
            all.executeAndCollect("run" + run).forEachRemaining(rows::add);
            rows.sort(null);
            assertEquals(List.of(
                    "CI.A..HHZ," + T0 + ",30,6000",
                    "CI.A..HHZ," + (T0 + 60_000) + ",30,6000",
                    "CI.B..HHZ," + T0 + ",29,5800",
                    "CI.B..HHZ," + (T0 + 60_000) + ",30,6000",
                    "late,CI.B..HHZ," + (T0 + 40_000)), rows, "run " + run);
        }
    }
}
