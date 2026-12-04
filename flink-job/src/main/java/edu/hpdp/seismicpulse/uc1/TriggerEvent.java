package edu.hpdp.seismicpulse.uc1;

import edu.hpdp.seismicpulse.common.Contract;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** Bir istasyon trigger'ı (UC1 çıktısı, UC2 girdisi). trigger_id deterministik: hash(seed_id, kind, zaman). */
public class TriggerEvent {
    public String triggerId;
    public String seedId;
    public String kind;
    public long timeMs;
    public double peakRatio;
    public long emittedWallMs;

    public TriggerEvent() {}

    public TriggerEvent(String seedId, String kind, long timeMs, double peakRatio, long emittedWallMs) {
        this.triggerId = id(seedId, kind, timeMs);
        this.seedId = seedId;
        this.kind = kind;
        this.timeMs = timeMs;
        this.peakRatio = peakRatio;
        this.emittedWallMs = emittedWallMs;
    }

    public static String id(String seedId, String kind, long timeMs) {
        try {
            byte[] h = MessageDigest.getInstance("SHA-1")
                    .digest((seedId + "|" + kind + "|" + timeMs).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(h, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public boolean isOn() {
        return "TRIGGER_ON".equals(kind);
    }

    public GenericRecord toAvro(String runId) {
        GenericData.Record r = Contract.record(Contract.TRIGGERS);
        r.put("run_id", runId);
        r.put("trigger_id", triggerId);
        r.put("seed_id", seedId);
        r.put("kind", kind);
        r.put("trigger_event_ms", timeMs);
        r.put("peak_ratio", peakRatio);
        r.put("emitted_wall_ms", emittedWallMs);
        return r;
    }

    @Override
    public String toString() {
        return seedId + "," + kind + "," + timeMs;
    }
}
