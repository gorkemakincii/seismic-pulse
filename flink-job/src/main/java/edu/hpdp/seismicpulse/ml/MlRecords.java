package edu.hpdp.seismicpulse.ml;

import edu.hpdp.seismicpulse.common.Contract;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import org.apache.flink.api.common.functions.RichMapFunction;

import java.util.LinkedHashMap;

/** Ortak ML olaylarını sözleşme/platform tablolarının Avro kayıtlarına çevirir. */
public final class MlRecords {
    private MlRecords() {}

    public static GenericRecord prediction(String runId, PredictionEvent p) {
        return prediction(runId, p, Contract.avro(Contract.PREDICTIONS));
    }

    /** Şema modelin çıktı alanlarını içerebilir (v2, {@link Contract#predictions}); her biri burada hesaplanır. */
    public static GenericRecord prediction(String runId, PredictionEvent p, Schema schema) {
        GenericData.Record r = new GenericData.Record(schema);
        r.put("run_id", runId);
        r.put("entity_id", p.entityId);
        r.put("features", new LinkedHashMap<>(p.features));
        r.put("prediction", p.prediction);
        r.put("baseline", p.baseline);
        r.put("alerted", p.alerted);
        r.put("is_warmup", p.warmup);
        r.put("event_ms", p.eventMs);
        r.put("third_chunk_arrival_wall_ms", p.thirdChunkArrivalWallMs);
        r.put("ready_wall_ms", p.readyWallMs);
        r.put("emitted_wall_ms", p.emittedWallMs);
        if (schema.getField("lift") != null) {
            r.put("lift", p.baseline != null && p.baseline > 0 ? p.prediction / p.baseline : null);
        }
        return r;
    }

    /** PredictionEvent → predictions_avro satırı; şema JSON olarak taşınır (Schema operatörle serileştirilmez). */
    public static final class PredictionRows extends RichMapFunction<PredictionEvent, GenericRecord> {
        private final String runId, schemaJson;
        private transient Schema schema;

        public PredictionRows(String runId, Schema schema) {
            this.runId = runId;
            this.schemaJson = schema.toString();
        }

        @Override
        public GenericRecord map(PredictionEvent p) {
            if (schema == null) schema = new Schema.Parser().parse(schemaJson);
            return prediction(runId, p, schema);
        }
    }

    public static GenericRecord label(String runId, LabelEvent l) {
        GenericData.Record r = Contract.record(Contract.LABELS);
        r.put("run_id", runId);
        r.put("model_name", l.modelName);
        r.put("entity_id", l.entityId);
        r.put("event_ms", l.eventMs);
        r.put("label", l.label);
        r.put("label_version", l.labelVersion);
        r.put("label_status", l.status());
        r.put("decided_event_ms", l.decidedEventMs);
        r.put("source", l.source);
        return r;
    }

    public static GenericRecord evaluation(String runId, DelayedLabelJoin.Evaluation e) {
        PredictionEvent p = e.prediction;
        LabelEvent l = e.label;
        GenericData.Record r = Contract.record(Contract.EVALUATION);
        r.put("run_id", runId);
        r.put("model_name", p.modelName);
        r.put("model_version", p.modelVersion);
        r.put("entity_id", p.entityId);
        r.put("event_ms", p.eventMs);
        r.put("prediction", p.prediction);
        r.put("baseline", p.baseline);
        r.put("label", l.label);
        r.put("label_version", l.labelVersion);
        double err = p.prediction - l.label;                      // geri çekilmiş etikette NaN
        r.put("error", err);
        r.put("abs_err", Math.abs(err));
        r.put("sq_err", err * err);
        r.put("sq_err_baseline", p.baseline == null || l.retracted ? null : (p.baseline - l.label) * (p.baseline - l.label));
        r.put("is_warmup", p.warmup);
        r.put("label_status", l.status());
        return r;
    }
}
