package edu.hpdp.seismicpulse.ml;

import java.util.LinkedHashMap;
import java.util.Map;

/** Ortak tahmin olayı (UC3 forecast_m3_7d, UC4 eew_magnitude) → predictions_avro ve gecikmeli etiket join'i. */
public class PredictionEvent {
    public String modelName;
    public String modelVersion;
    public String entityId;
    public long eventMs;
    public Map<String, Double> features = new LinkedHashMap<>();
    public double prediction;
    public Double baseline;
    public Boolean alerted;
    public boolean warmup;
    public Long thirdChunkArrivalWallMs;
    public Long readyWallMs;
    public long emittedWallMs;

    public PredictionEvent() {}

    public String joinKey() {
        return modelName + "|" + entityId + "|" + eventMs;
    }
}
