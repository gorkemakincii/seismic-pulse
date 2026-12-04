package edu.hpdp.seismicpulse.spike;

import edu.hpdp.seismicpulse.common.Msg;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Kafka'sız: aynı build() fonksiyonu, yerel MiniCluster, sentetik chunk + heartbeat akışı. */
class SpikePipelineTest {
    private static final long T0 = 1_562_382_000_000L; // 2019-07-06T03:00:00Z

    @Test
    void timerFiresFromHeartbeatsAloneAndLateChunkGoesToSideOutput() throws Exception {
        List<Msg> msgs = new ArrayList<>();
        // İstasyon A: ilk dakikada 30 chunk (2 s), sonra sessiz.
        for (int i = 0; i < 30; i++) {
            msgs.add(Msg.chunk("CI.A..HHZ", T0 + i * 2000L, 100.0, new int[200]));
            msgs.add(Msg.heartbeat(T0 + i * 2000L + 2000));
        }
        // Yalnızca heartbeat'lerle 2 dakika daha: A'nın timer'ı bunlarla ateşlenmeli.
        for (long t = T0 + 61_000; t <= T0 + 180_000; t += 1000) msgs.add(Msg.heartbeat(t));
        // Dakikası çoktan yayımlanmış chunk → too late.
        msgs.add(Msg.chunk("CI.A..HHZ", T0 + 10_000, 100.0, new int[200]));
        msgs.add(Msg.heartbeat(T0 + 181_000));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<Msg> in = env.fromData(msgs).assignTimestampsAndWatermarks(SpikeJob.watermarks(1000, 30_000));
        var out = SpikeJob.build(in, "test");
        var late = out.getSideOutput(StationMinuteCounter.LATE);

        List<String> lateRows = new ArrayList<>();
        late.executeAndCollect("late").forEachRemaining(lateRows::add);
        assertEquals(List.of("CI.A..HHZ," + (T0 + 10_000)), lateRows);

        // Ayrı bir koşuda ana çıktı (executeAndCollect her seferinde job'ı yeniden kurar).
        StreamExecutionEnvironment env2 = StreamExecutionEnvironment.getExecutionEnvironment();
        env2.setParallelism(1);
        var out2 = SpikeJob.build(env2.fromData(msgs).assignTimestampsAndWatermarks(SpikeJob.watermarks(1000, 30_000)), "test");
        List<String> rows = new ArrayList<>();
        out2.executeAndCollect("minutes").forEachRemaining(r -> rows.add(r.logicalKey()));
        assertEquals(List.of("CI.A..HHZ," + T0 + ",30,6000"), rows);
    }
}
