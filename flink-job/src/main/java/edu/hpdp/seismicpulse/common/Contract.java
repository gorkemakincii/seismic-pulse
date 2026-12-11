package edu.hpdp.seismicpulse.common;

import org.apache.avro.JsonProperties;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Kursun çıktı sözleşmesi (course-assets-v1/contract/avro/*.avsc, jar'a gömülü).
 *
 * Live → Avro, şema birebir kursunki (zamanlar epoch ms, BIGINT).
 * Bounded → Parquet: aynı kolonlar (scorer zamanları ms olarak okur ve tabloyu dizin adıyla bulur) +
 * spec §7 için her zaman alanının TIMESTAMP ikizi: {@code trigger_event_ms → trigger_event_ts},
 * {@code emitted_wall_ms → emitted_wall_ts}, {@code event_ms → event_ts}. Sözleşme ek kolona izin verir.
 */
public final class Contract {
    public static final String TRIGGERS = "triggers_avro";
    public static final String CANDIDATES = "candidates_avro";
    public static final String STATION_HEALTH = "station_health_avro";
    public static final String PREDICTIONS = "predictions_avro";
    public static final List<String> AVRO_TABLES = List.of(TRIGGERS, CANDIDATES, STATION_HEALTH, PREDICTIONS);
    /** Kendi tablomuz (sözleşme dışı): UC1'in too-late yan çıkışı (spec §4 UC1, deney 2). */
    public static final String LATE_CHUNKS = "late_chunks_avro";
    /** Sözleşme tablosu (Parquet + TIMESTAMP slot_start; kursta Avro şeması yok): live'da Avro, bounded'da Parquet. */
    public static final String REGION_PROFILES = "region_profiles_pq";
    /** Ortak ML platformu (spec §4.5): model_name kolonlu etiket ve değerlendirme tabloları. */
    public static final String LABELS = "labels_avro", EVALUATION = "evaluation_avro";
    /** UC4: PRELIMINARY başına ilk 3 istasyonun P özellikleri (eğitim seti kaynağı ve dışlanma raporu). */
    public static final String UC4_FEATURES = "uc4_features_avro";
    static final Schema TS_MILLIS = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
    static final Map<String, Schema> OWN = Map.of(
            LATE_CHUNKS, org.apache.avro.SchemaBuilder.record(LATE_CHUNKS).namespace("edu.hpdp.seismicpulse").fields()
                    .requiredString("run_id")
                    .requiredString("seed_id")
                    .requiredLong("start_event_ms")
                    .requiredLong("end_event_ms")
                    .requiredInt("partition")
                    .endRecord(),
            REGION_PROFILES, org.apache.avro.SchemaBuilder.record(REGION_PROFILES).namespace("edu.hpdp.seismic").fields()
                    .requiredString("run_id")
                    .requiredString("region_cell")
                    .requiredLong("slot_start")           // Avro: epoch ms; Parquet ikizinde TIMESTAMP (spec §7)
                    .requiredInt("n_1d").requiredInt("n_7d").requiredInt("n_30d").requiredInt("n_m3_30d")
                    .requiredDouble("max_mag_7d").requiredDouble("hours_since_m3").requiredDouble("rate_ratio_7d")
                    .requiredDouble("fault_km")
                    .requiredBoolean("is_warmup")          // ek kolon
                    .requiredString("feature_version")     // ek kolon
                    .endRecord(),
            LABELS, org.apache.avro.SchemaBuilder.record(LABELS).namespace("edu.hpdp.seismicpulse").fields()
                    .requiredString("run_id")
                    .requiredString("model_name")
                    .requiredString("entity_id")
                    .requiredLong("event_ms")
                    .requiredDouble("label")               // UC3: 0/1; UC4: katalog büyüklüğü
                    .requiredInt("label_version")          // etiket değişince artar (UC4 revizyonları)
                    .requiredString("label_status")        // DECIDED | RETRACTED (öncesi PENDING_LABEL: satır yok)
                    .requiredLong("decided_event_ms")
                    .optionalString("source")              // UC4: "event_id/sürüm"
                    .endRecord(),
            EVALUATION, org.apache.avro.SchemaBuilder.record(EVALUATION).namespace("edu.hpdp.seismicpulse").fields()
                    .requiredString("run_id")
                    .requiredString("model_name")
                    .requiredString("model_version")
                    .requiredString("entity_id")
                    .requiredLong("event_ms")
                    .requiredDouble("prediction")
                    .optionalDouble("baseline")
                    .requiredDouble("label")
                    .requiredInt("label_version")
                    .requiredDouble("error")
                    .requiredDouble("abs_err")
                    .requiredDouble("sq_err")
                    .optionalDouble("sq_err_baseline")
                    .requiredBoolean("is_warmup")
                    // DECIDED | RETRACTED (UC4: aday eşini kaybetti; label ve hatalar NaN). Sonradan eklendi:
                    // varsayılanı null, eski dosyalar aynı tablodan okunur (Avro şema çözümlemesi).
                    .optionalString("label_status")
                    .endRecord(),
            UC4_FEATURES, org.apache.avro.SchemaBuilder.record(UC4_FEATURES).namespace("edu.hpdp.seismicpulse").fields()
                    .requiredString("run_id")
                    .requiredString("candidate_id")
                    .requiredLong("event_ms")              // ilk trigger
                    .requiredString("status")              // COMPLETE | INCOMPLETE (bir istasyonun P penceresi gelmedi)
                    .name("seeds").type().array().items().stringType().noDefault()
                    .name("trigger_ms").type().array().items().longType().noDefault()
                    .name("pd").type().array().items().doubleType().noDefault()
                    .name("tauc").type().array().items().doubleType().noDefault()
                    .optionalDouble("mean_log_pd")
                    .optionalDouble("mean_tauc")
                    .optionalDouble("mean_log_dist")
                    .endRecord());

    /**
     * Deney 3 (v2, Avro şema evrimi): modelin {@code output_fields}'ı predictions_avro'ya varsayılanı null olan alanlar
     * olarak eklenir. Eski (v1) dosyalar alanı içermez; yeni şemayla okuyan (Hive tablosu) varsayılanı görür.
     */
    public static final Map<String, String> PREDICTION_OUTPUT_FIELDS = Map.of(
            "lift", "prediction / baseline (baseline > 0; yoksa null): tahminin taban orana göre kaç kat olduğu");
    private static final Map<String, Schema> PRED = new ConcurrentHashMap<>();

    /** predictions_avro şeması: çıktı alanı yoksa kursunki, varsa sonuna varsayılanı null olan alanlar. */
    public static Schema predictions(List<String> outputFields) {
        if (outputFields == null || outputFields.isEmpty()) return avro(PREDICTIONS);
        return PRED.computeIfAbsent(String.join(",", outputFields), k -> {
            Schema base = avro(PREDICTIONS);
            List<Schema.Field> fields = new ArrayList<>();
            for (Schema.Field f : base.getFields()) fields.add(new Schema.Field(f.name(), f.schema(), f.doc(), f.defaultVal()));
            for (String x : outputFields) {
                String doc = PREDICTION_OUTPUT_FIELDS.get(x);
                if (doc == null) throw new IllegalArgumentException("Bilinmeyen tahmin alanı: " + x);
                fields.add(new Schema.Field(x, Schema.createUnion(Schema.create(Schema.Type.NULL),
                        Schema.create(Schema.Type.DOUBLE)), doc, JsonProperties.NULL_VALUE));
            }
            return Schema.createRecord(base.getName(), base.getDoc(), base.getNamespace(), false, fields);
        });
    }

    public static Schema predictionsParquet(List<String> outputFields) {
        return withTimestamps(predictions(outputFields));
    }

    private static final Map<String, Schema> AVRO = new ConcurrentHashMap<>();
    private static final Map<String, Schema> PARQUET = new ConcurrentHashMap<>();

    private Contract() {}

    /**
     * Kursun şemasına eklediğimiz kolonlar (sözleşme ek kolona izin verir; sözleşme kolonları değişmez).
     * candidates_avro.state_event_ms: durum değişikliğinin olay zamanı (reconciliation'da kesinleşmemiş kuyruğu ayırır).
     */
    static final Map<String, List<String>> EXTRA_LONGS = Map.of(CANDIDATES, List.of("state_event_ms"));

    public static Schema avro(String table) {
        if (OWN.containsKey(table)) return OWN.get(table);
        return AVRO.computeIfAbsent(table, t -> {
            Schema course;
            try (InputStream in = Contract.class.getClassLoader().getResourceAsStream("contract/" + t + ".avsc")) {
                if (in == null) throw new IllegalArgumentException("Sözleşme şeması yok: " + t);
                course = new Schema.Parser().parse(in);
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
            List<String> extra = EXTRA_LONGS.getOrDefault(t, List.of());
            if (extra.isEmpty()) return course;
            List<Schema.Field> fields = new ArrayList<>();
            for (Schema.Field f : course.getFields()) fields.add(new Schema.Field(f.name(), f.schema(), f.doc(), f.defaultVal()));
            for (String x : extra) fields.add(new Schema.Field(x, Schema.create(Schema.Type.LONG), "ek kolon", (Object) null));
            return Schema.createRecord(course.getName(), course.getDoc(), course.getNamespace(), false, fields);
        });
    }

    /** Avro şeması + her zaman alanı için timestamp-millis ikizi. */
    public static Schema parquet(String table) {
        return PARQUET.computeIfAbsent(table, t -> withTimestamps(avro(t)));
    }

    public static GenericRecordAvroTypeInfo typeInfo(String table) {
        return new GenericRecordAvroTypeInfo(avro(table));
    }

    public static GenericData.Record record(String table) {
        return new GenericData.Record(avro(table));
    }

    static boolean isTime(String field) {
        return field.equals("event_ms") || field.endsWith("_event_ms") || field.endsWith("_wall_ms");
    }

    static String tsName(String field) {
        return field.substring(0, field.length() - "_ms".length()) + "_ts";
    }

    /** Sözleşmede Parquet'te doğrudan TIMESTAMP olan kolonlar (ikiz değil, aynı ad): region_profiles_pq.slot_start. */
    static final java.util.Set<String> TIMESTAMP_IN_PARQUET = java.util.Set.of("slot_start");

    static Schema withTimestamps(Schema avro) {
        List<Schema.Field> fields = new ArrayList<>();
        List<Schema.Field> extra = new ArrayList<>();
        for (Schema.Field f : avro.getFields()) {
            if (TIMESTAMP_IN_PARQUET.contains(f.name())) {
                fields.add(new Schema.Field(f.name(), LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG)),
                        f.doc(), (Object) null));
                continue;
            }
            fields.add(new Schema.Field(f.name(), f.schema(), f.doc(), f.defaultVal()));
            if (isTime(f.name())) {
                Schema ts = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
                boolean nullable = f.schema().getType() == Schema.Type.UNION;
                extra.add(nullable
                        ? new Schema.Field(tsName(f.name()), Schema.createUnion(Schema.create(Schema.Type.NULL), ts), null,
                        JsonProperties.NULL_VALUE)
                        : new Schema.Field(tsName(f.name()), ts, null, (Object) null));
            }
        }
        fields.addAll(extra);
        return Schema.createRecord(avro.getName() + "_parquet", "Bounded Parquet ikizi", avro.getNamespace(), false, fields);
    }

    /** Avro sözleşme kaydını Parquet ikizine çevirir (ms değerleri TIMESTAMP kolonlarına da kopyalanır). */
    public static GenericRecord toParquet(GenericRecord r, Schema pq) {
        GenericData.Record out = new GenericData.Record(pq);
        for (Schema.Field f : r.getSchema().getFields()) {
            Object v = r.get(f.name());
            out.put(f.name(), v);
            if (isTime(f.name())) out.put(tsName(f.name()), v);
        }
        return out;
    }
}
