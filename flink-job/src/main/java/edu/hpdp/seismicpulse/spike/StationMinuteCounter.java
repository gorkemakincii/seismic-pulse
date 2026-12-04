package edu.hpdp.seismicpulse.spike;

import edu.hpdp.seismicpulse.common.Msg;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Spike 1+2: seed_id başına keyed state (dakika → [chunk, örnek]) ve dakika sonunda
 * ateşlenen event-time timer. Timer'ı yalnızca watermark ilerletir; istasyonun kendi
 * chunk'ı gelmese de heartbeat'ler (ve withIdleness) watermark'ı taşır.
 *
 * Dakikası zaten yayımlanmış bir chunk "too late" sayılır ve side output'a gider.
 */
public class StationMinuteCounter extends KeyedProcessFunction<String, Msg, StationMinute> {
    public static final OutputTag<String> LATE = new OutputTag<>("late-chunks") {};
    private static final long MINUTE = 60_000L;

    private final String runId;
    private transient MapState<Long, long[]> perMinute;

    public StationMinuteCounter(String runId) {
        this.runId = runId;
    }

    @Override
    public void open(OpenContext ctx) {
        perMinute = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("per-minute", Long.class, long[].class));
    }

    @Override
    public void processElement(Msg m, Context ctx, Collector<StationMinute> out) throws Exception {
        long minute = Math.floorDiv(m.eventMs, MINUTE) * MINUTE;
        long fireAt = minute + MINUTE - 1;
        if (fireAt <= ctx.timerService().currentWatermark()) {
            ctx.output(LATE, m.seedId + "," + m.eventMs);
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
        long minute = ts + 1 - MINUTE;
        long[] acc = perMinute.get(minute);
        if (acc == null) return;
        perMinute.remove(minute);
        out.collect(new StationMinute(runId, ctx.getCurrentKey(), minute, (int) acc[0], acc[1]));
    }
}
