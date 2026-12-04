package edu.hpdp.seismicpulse.uc4;

import edu.hpdp.seismicpulse.common.Contract;
import edu.hpdp.seismicpulse.common.Stations;
import edu.hpdp.seismicpulse.ml.Model;
import edu.hpdp.seismicpulse.ml.PredictionEvent;
import edu.hpdp.seismicpulse.uc1.PwaveFeature;
import edu.hpdp.seismicpulse.uc2.PreliminaryEvent;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * UC4 operatörü (tek anahtar, paralellik 1): girdi 1 UC1'in P özellikleri, girdi 2 UC2'nin PRELIMINARY'leri.
 * Ana çıktı uc4_features_avro; model verildiyse yan çıktı eew_magnitude tahmini (M̂, alerted = M̂ ≥ 4,0, üç duvar saati).
 * Girdiler beklemeden işlenir (gecikme); sonuç değerleri geliş sırasından bağımsızdır.
 */
public class Uc4Operator extends KeyedCoProcessFunction<Integer, PwaveFeature, PreliminaryEvent, GenericRecord> {
    public static final String MODEL_NAME = "eew_magnitude";
    public static final OutputTag<PredictionEvent> PREDICTIONS =
            new OutputTag<>("uc4-predictions", TypeInformation.of(PredictionEvent.class)) {};

    private final Uc4Params params;
    private final String runId, modelVersion;
    private transient Stations stations;
    private transient Model model;
    private transient ValueState<Uc4Engine> engine;

    public Uc4Operator(Uc4Params params, String runId, String modelVersion) {
        this.params = params;
        this.runId = runId;
        this.modelVersion = modelVersion;
    }

    @Override
    public void open(OpenContext ctx) {
        stations = Stations.load();
        model = modelVersion == null ? null : Model.load(MODEL_NAME, modelVersion);
        engine = getRuntimeContext().getState(new ValueStateDescriptor<>("uc4-engine", Uc4Engine.class));
    }

    private Uc4Engine.Out out(Context ctx, Collector<GenericRecord> out) {
        return (p, status, f, x) -> {
            GenericData.Record r = Contract.record(Contract.UC4_FEATURES);
            r.put("run_id", runId);
            r.put("candidate_id", p.candidateId);
            r.put("event_ms", p.firstTriggerMs);
            r.put("status", status);
            r.put("seeds", new ArrayList<>(p.seeds));
            r.put("trigger_ms", new ArrayList<>(p.triggerMs));
            List<Double> pd = new ArrayList<>(), tauc = new ArrayList<>();
            for (PwaveFeature v : f) {
                pd.add(v == null ? Double.NaN : v.pd);
                tauc.add(v == null ? Double.NaN : v.tauc);
            }
            r.put("pd", pd);
            r.put("tauc", tauc);
            r.put("mean_log_pd", x == null ? null : x.get("mean_log_pd"));
            r.put("mean_tauc", x == null ? null : x.get("mean_tauc"));
            r.put("mean_log_dist", x == null ? null : x.get("mean_log_dist"));
            out.collect(r);
            if (model != null && x != null) ctx.output(PREDICTIONS, prediction(p, f, x));
        };
    }

    PredictionEvent prediction(PreliminaryEvent p, PwaveFeature[] f, Map<String, Double> x) {
        PredictionEvent e = new PredictionEvent();
        e.modelName = MODEL_NAME;
        e.modelVersion = modelVersion;
        e.entityId = p.candidateId;
        e.eventMs = p.firstTriggerMs;
        e.features = new java.util.LinkedHashMap<>(x);
        e.prediction = model.score(x);
        e.baseline = null;
        e.alerted = e.prediction >= params.alertMinMag();
        e.warmup = false;
        long arrival = 0, ready = 0;
        for (PwaveFeature v : f) {
            arrival = Math.max(arrival, v.arrivalWallMs);
            ready = Math.max(ready, v.readyWallMs);
        }
        // spec §4 UC4: scoring latency = emitted − ready; end-to-end = emitted − third chunk arrival
        e.thirdChunkArrivalWallMs = arrival;
        e.readyWallMs = ready;
        e.emittedWallMs = System.currentTimeMillis();
        return e;
    }

    private void after(Uc4Engine e, Context ctx) throws Exception {
        Long d = e.nextDeadline(params);
        if (d != null) ctx.timerService().registerEventTimeTimer(d);
        engine.update(e);
    }

    private Uc4Engine engine() throws Exception {
        Uc4Engine e = engine.value();
        return e == null ? new Uc4Engine() : e;
    }

    @Override
    public void processElement1(PwaveFeature f, Context ctx, Collector<GenericRecord> out) throws Exception {
        Uc4Engine e = engine();
        e.onFeature(f, stations, params, out(ctx, out));
        after(e, ctx);
    }

    @Override
    public void processElement2(PreliminaryEvent p, Context ctx, Collector<GenericRecord> out) throws Exception {
        Uc4Engine e = engine();
        e.onPreliminary(p, stations, params, out(ctx, out));
        after(e, ctx);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<GenericRecord> out) throws Exception {
        Uc4Engine e = engine();
        e.expire(Math.max(ts, ctx.timerService().currentWatermark()), params, out(ctx, out));
        after(e, ctx);
    }
}
