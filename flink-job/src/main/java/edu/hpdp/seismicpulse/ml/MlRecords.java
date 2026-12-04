package edu.hpdp.seismicpulse.ml;

import edu.hpdp.seismicpulse.common.Contract;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import java.util.LinkedHashMap;

/** Ortak ML olaylarını sözleşme/platform tablolarının Avro kayıtlarına çevirir. */
public final class MlRecords {
    private MlRecords() {}

    public static GenericRecord prediction(String runId, PredictionEvent p) {
        GenericData.Record r = Contract.record(Contract.PREDICTIONS);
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
        return r;
    }

    public static GenericRecord label(String runId, LabelEvent l) {
        GenericData.Record r = Contract.record(Contract.LABELS);
        r.put("run_id", runId);
        r.put("model_name", l.modelName);
        r.put("entity_id", l.entityId);
        r.put("event_ms", l.eventMs);
        r.put("label", l.label);
        r.put("label_version", l.labelVersion);
        r.put("label_status", "DECIDED");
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
        double err = p.prediction - l.label;
        r.put("error", err);
        r.put("abs_err", Math.abs(err));
        r.put("sq_err", err * err);
        r.put("sq_err_baseline", p.baseline == null ? null : (p.baseline - l.label) * (p.baseline - l.label));
        r.put("is_warmup", p.warmup);
        return r;
    }
}
