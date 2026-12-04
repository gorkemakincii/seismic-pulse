package edu.hpdp.seismicpulse.spike;

import edu.hpdp.seismicpulse.common.Msg;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Spike 1+2: seed_id başına keyed state (dakika → [chunk, örnek]) ve dakika sonunda ateşlenen
 * event-time timer. Timer'ı yalnızca watermark ilerletir; istasyonun kendi chunk'ı gelmese de
 * diğer partition'lardaki heartbeat'ler watermark'ı taşır.
 *
 * Girdi yalnızca {@link edu.hpdp.seismicpulse.common.PartitionClock}'un zamanında saydığı chunk'lardır.
 * Dakika m, watermark m_sonu + MAX_CHUNK_MS − 1'e ulaşınca kapanır: zamanında bir chunk'ın bitişi
 * partition saatinden (dolayısıyla buradaki watermark'tan) büyüktür ve başlangıcından en fazla
 * MAX_CHUNK_MS sonradır, bu yüzden dakikası henüz kapanmamış olmalıdır. Yine de kapanmışsa
 * (yalnızca withIdleness açıkken olabilir) chunk CLOSED_MINUTE yan çıkışına gider ve sayılır.
 */
public class StationMinuteCounter extends KeyedProcessFunction<String, Msg, StationMinute> {
    public static final OutputTag<Msg> CLOSED_MINUTE = new OutputTag<>("closed-minute-chunks") {};
    static final long MINUTE = 60_000L;
    /** Kaynak topic'te chunk'lar en fazla 2 s (spec §3.1). */
    static final long MAX_CHUNK_MS = 2_000L;

    private final String runId;
    private transient MapState<Long, long[]> perMinute;

    public StationMinuteCounter(String runId) {
        this.runId = runId;
    }

    static long closeAt(long minute) {
        return minute + MINUTE + MAX_CHUNK_MS - 1;
    }

    @Override
    public void open(OpenContext ctx) {
        perMinute = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("per-minute", Long.class, long[].class));
    }

    @Override
    public void processElement(Msg m, Context ctx, Collector<StationMinute> out) throws Exception {
        long minute = Math.floorDiv(m.eventMs, MINUTE) * MINUTE;
        long fireAt = closeAt(minute);
        if (fireAt <= ctx.timerService().currentWatermark()) {
            ctx.output(CLOSED_MINUTE, m);
            return;
        }
        long[] acc = perMinute.get(minute);
        if (acc == null) {
            acc = new long[2];
            ctx.timerService().registerEventTimeTimer(fireAt);
        }
        acc[0]++;
        acc[1] += m.samples.length;
        perMinute.put(minute, acc);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<StationMinute> out) throws Exception {
        long minute = ts + 1 - MAX_CHUNK_MS - MINUTE;
        long[] acc = perMinute.get(minute);
        if (acc == null) return;
        perMinute.remove(minute);
        out.collect(new StationMinute(runId, ctx.getCurrentKey(), minute, (int) acc[0], acc[1]));
    }
}
