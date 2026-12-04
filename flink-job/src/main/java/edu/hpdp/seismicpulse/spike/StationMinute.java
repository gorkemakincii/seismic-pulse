package edu.hpdp.seismicpulse.spike;

import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/** Spike çıktısı: istasyon × dakika chunk sayımı. Deterministik anahtar: (seed_id, minute_ms). */
public class StationMinute {
    public static final Schema SCHEMA = SchemaBuilder.record("spike_station_minute")
            .namespace("edu.hpdp.seismicpulse").fields()
            .requiredString("run_id")
            .requiredString("seed_id")
            .requiredLong("minute_event_ms")
            .requiredInt("chunks")
            .requiredLong("samples")
            .endRecord();

    /** Bounded koşunun Parquet şeması: zaman TIMESTAMP (Avro timestamp-millis → Parquet INT64 TIMESTAMP(MILLIS, UTC)). */
    public static final Schema PQ_SCHEMA = SchemaBuilder.record("spike_station_minute_pq")
            .namespace("edu.hpdp.seismicpulse").fields()
            .requiredString("run_id")
            .requiredString("seed_id")
            .name("minute_ts").type(LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG))).noDefault()
            .requiredInt("chunks")
            .requiredLong("samples")
            .endRecord();

    public String runId;
    public String seedId;
    public long minuteMs;
    public int chunks;
    public long samples;

    public StationMinute() {}

    public StationMinute(String runId, String seedId, long minuteMs, int chunks, long samples) {
        this.runId = runId;
        this.seedId = seedId;
        this.minuteMs = minuteMs;
        this.chunks = chunks;
        this.samples = samples;
    }

    public GenericRecord toAvro() {
        GenericRecord r = new GenericData.Record(SCHEMA);
        r.put("run_id", runId);
        r.put("seed_id", seedId);
        r.put("minute_event_ms", minuteMs);
        r.put("chunks", chunks);
        r.put("samples", samples);
        return r;
    }

    public GenericRecord toParquet() {
        GenericRecord r = new GenericData.Record(PQ_SCHEMA);
        r.put("run_id", runId);
        r.put("seed_id", seedId);
        r.put("minute_ts", minuteMs);
        r.put("chunks", chunks);
        r.put("samples", samples);
        return r;
    }

    /** run_id hariç mantıksal satır: live/bounded karşılaştırması için. */
    public String logicalKey() {
        return seedId + "," + minuteMs + "," + chunks + "," + samples;
    }

    @Override
    public String toString() {
        return runId + "," + logicalKey();
    }
}
