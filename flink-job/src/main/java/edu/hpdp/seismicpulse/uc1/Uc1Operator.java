package edu.hpdp.seismicpulse.uc1;

import edu.hpdp.seismicpulse.common.Contract;
import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.Stations;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.HashMap;

/**
 * UC1, keyBy(Kafka partition): partition'ın mesajlarını geldikleri sırayla {@link Uc1}'e verir. Bütün kararlar
 * partition'ın kendi saatine bağlıdır, Flink watermark'ı yalnızca bounded girdinin sonunu (MAX watermark) bildirir.
 * Ana çıktı trigger'lar; yan çıktılar station_health satırları ve geç chunk'lar.
 */
public class Uc1Operator extends KeyedProcessFunction<Integer, Msg, TriggerEvent> {
    public static final OutputTag<GenericRecord> HEALTH =
            new OutputTag<>("station-health", Contract.typeInfo(Contract.STATION_HEALTH)) {};
    public static final OutputTag<Msg> TOO_LATE = new OutputTag<>("uc1-too-late", TypeInformation.of(Msg.class)) {};
    public static final OutputTag<PwaveFeature> PWAVE =
            new OutputTag<>("uc1-pwave", TypeInformation.of(PwaveFeature.class)) {};

    private final Uc1Params params;
    private final String runId;
    private transient Stations stations;
    private transient ValueState<Long> wm;
    private transient ValueState<HashMap<String, StationState>> state;

    public Uc1Operator(Uc1Params params, String runId) {
        this.params = params;
        this.runId = runId;
    }

    @Override
    public void open(OpenContext ctx) {
        stations = Stations.load();
        wm = getRuntimeContext().getState(new ValueStateDescriptor<>("uc1-partition-clock", Long.class));
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("uc1-stations",
                TypeInformation.of(new TypeHint<HashMap<String, StationState>>() {})));
    }

    @Override
    public void processElement(Msg m, Context ctx, Collector<TriggerEvent> out) throws Exception {
        Long clock = wm.value();
        HashMap<String, StationState> st = state.value();
        if (clock == null) {
            clock = -1L;
            st = new HashMap<>();
            // Bounded girdinin sonunda MAX watermark gelir: referanstaki release(inf).
            ctx.timerService().registerEventTimeTimer(Long.MAX_VALUE);
        }
        m.arrivalWallMs = System.currentTimeMillis();
        wm.update(Uc1.onMessage(m, clock, st, seed -> stations.get(seed).sensitivity(), params, outputs(ctx, out)));
        state.update(st);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<TriggerEvent> out) throws Exception {
        HashMap<String, StationState> st = state.value();
        if (st == null) return;
        Uc1.flush(st, seed -> stations.get(seed).sensitivity(), params, outputs(ctx, out));
        state.update(st);
    }

    private Uc1.Out outputs(Context ctx, Collector<TriggerEvent> out) {
        return new Uc1.Out() {
            @Override
            public void trigger(String seedId, String kind, long timeMs, double ratio) {
                out.collect(new TriggerEvent(seedId, kind, timeMs, ratio, System.currentTimeMillis()));
            }

            @Override
            public void health(String seedId, long minuteMs, long chunks, long duplicates, long tooLate,
                               double gapSeconds, long meanDelayMs) {
                GenericData.Record r = Contract.record(Contract.STATION_HEALTH);
                r.put("run_id", runId);
                r.put("seed_id", seedId);
                r.put("minute_event_ms", minuteMs);
                r.put("chunks", (int) chunks);
                r.put("duplicates", (int) duplicates);
                r.put("chunks_too_late", (int) tooLate);
                r.put("gap_seconds", gapSeconds);
                r.put("mean_delay_ms", meanDelayMs);
                ctx.output(HEALTH, r);
            }

            @Override
            public void tooLate(Msg chunk) {
                ctx.output(TOO_LATE, chunk);
            }

            @Override
            public void pwave(String seedId, long triggerMs, double pd, double tauc, long arrivalWallMs) {
                ctx.output(PWAVE, new PwaveFeature(seedId, triggerMs, pd, tauc, arrivalWallMs, System.currentTimeMillis()));
            }
        };
    }
}
