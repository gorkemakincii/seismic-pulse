package edu.hpdp.seismicpulse.uc3;

import edu.hpdp.seismicpulse.common.Contract;
import edu.hpdp.seismicpulse.ml.Model;
import edu.hpdp.seismicpulse.uc2.CatalogMsg;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * UC3 operatörü (tek anahtar, paralellik 1): katalog mesajlarını topic sırasıyla {@link Uc3Engine}'e verir.
 * Ana çıktı region_profiles satırları; yan çıktılar predictions_avro (model verildiyse), labels_avro, evaluation_avro.
 */
public class Uc3Operator extends KeyedProcessFunction<Integer, CatalogMsg, GenericRecord> {
    public static final OutputTag<GenericRecord> PREDICTIONS =
            new OutputTag<>("uc3-predictions", Contract.typeInfo(Contract.PREDICTIONS)) {};
    public static final OutputTag<GenericRecord> LABELS = new OutputTag<>("uc3-labels", Contract.typeInfo(Contract.LABELS)) {};
    public static final OutputTag<GenericRecord> EVALUATION =
            new OutputTag<>("uc3-evaluation", Contract.typeInfo(Contract.EVALUATION)) {};
    public static final String MODEL_NAME = "forecast_m3_7d";

    private final Uc3Params params;
    private final String runId, modelVersion;
    private transient Cells cells;
    private transient Model model;
    private transient ValueState<Uc3Engine> engine;

    public Uc3Operator(Uc3Params params, String runId, String modelVersion) {
        this.params = params;
        this.runId = runId;
        this.modelVersion = modelVersion;
    }

    @Override
    public void open(OpenContext ctx) {
        cells = Cells.load(params.featureVersion());
        model = modelVersion == null ? null : Model.load(MODEL_NAME, modelVersion);
        if (model != null && !model.featureVersion.equals(params.featureVersion())) {
            throw new IllegalStateException("model feature_version " + model.featureVersion + " ≠ " + params.featureVersion());
        }
        engine = getRuntimeContext().getState(new ValueStateDescriptor<>("uc3-engine", Uc3Engine.class));
    }

    @Override
    public void processElement(CatalogMsg m, Context ctx, Collector<GenericRecord> out) throws Exception {
        Uc3Engine e = engine.value();
        if (e == null) e = new Uc3Engine();
        e.onMessage(m, cells, params, model, new Uc3Engine.Out() {
            @Override
            public void profile(String cell, long slotMs, Map<String, Double> f, boolean warmup) {
                GenericData.Record r = Contract.record(Contract.REGION_PROFILES);
                r.put("run_id", runId);
                r.put("region_cell", cell);
                r.put("slot_start", slotMs);
                for (String k : new String[]{"n_1d", "n_7d", "n_30d", "n_m3_30d"}) r.put(k, f.get(k).intValue());
                for (String k : new String[]{"max_mag_7d", "hours_since_m3", "rate_ratio_7d", "fault_km"}) r.put(k, f.get(k));
                r.put("is_warmup", warmup);
                r.put("feature_version", params.featureVersion());
                out.collect(r);
            }

            @Override
            public void prediction(String cell, long slotMs, Map<String, Double> f, double p, double base, boolean warmup) {
                GenericData.Record r = Contract.record(Contract.PREDICTIONS);
                r.put("run_id", runId);
                r.put("entity_id", cell);
                r.put("features", new LinkedHashMap<>(f));
                r.put("prediction", p);
                r.put("baseline", base);
                r.put("alerted", null);
                r.put("is_warmup", warmup);
                r.put("event_ms", slotMs);
                r.put("emitted_wall_ms", System.currentTimeMillis());
                ctx.output(PREDICTIONS, r);
            }

            @Override
            public void label(String cell, long slotMs, int label, long cutoffMs, long decidedAtMs) {
                GenericData.Record r = Contract.record(Contract.LABELS);
                r.put("run_id", runId);
                r.put("model_name", MODEL_NAME);
                r.put("entity_id", cell);
                r.put("event_ms", slotMs);
                r.put("label", label);
                r.put("label_status", "DECIDED");
                r.put("label_cutoff_ms", cutoffMs);
                r.put("decided_event_ms", decidedAtMs);
                ctx.output(LABELS, r);
            }

            @Override
            public void evaluation(String cell, long slotMs, double p, double base, int label, boolean warmup) {
                GenericData.Record r = Contract.record(Contract.EVALUATION);
                r.put("run_id", runId);
                r.put("model_name", MODEL_NAME);
                r.put("model_version", modelVersion);
                r.put("entity_id", cell);
                r.put("event_ms", slotMs);
                r.put("prediction", p);
                r.put("baseline", base);
                r.put("label", label);
                r.put("sq_err", (p - label) * (p - label));
                r.put("sq_err_baseline", (base - label) * (base - label));
                r.put("is_warmup", warmup);
                ctx.output(EVALUATION, r);
            }
        });
        engine.update(e);
    }
}
