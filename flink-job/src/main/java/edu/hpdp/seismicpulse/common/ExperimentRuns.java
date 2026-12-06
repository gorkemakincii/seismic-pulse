package edu.hpdp.seismicpulse.common;

import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.util.HadoopOutputFile;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.TreeMap;

/**
 * experiment_runs (Parquet, spec §5 deney 6 ve §7): her koşu tek satır, tek dosya:
 * {@code OUT/bounded/experiment_runs/<run_id>.parquet}. Dosya zaten varsa koşu başlamaz (run_id benzersiz).
 *
 * Satır job gönderilmeden yazılır (end_time boş); bounded job bitince aynı dosya end_time ile yeniden yazılır.
 * Yarıda kalan bir koşunun run_id'si böylece bir daha kullanılamaz. --resume (checkpoint'ten devam) ilk satırı korur.
 * Launcher (flink run istemcisi) yazar; HDFS erişimi istemcideki HADOOP_CLASSPATH ile (infra/flink-run.sh).
 */
public final class ExperimentRuns {
    public static final String TABLE = "experiment_runs";
    public static final String TRACK = "C-flink";

    static final Schema TS = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
    public static final Schema SCHEMA = SchemaBuilder.record(TABLE).namespace("edu.hpdp.seismicpulse").fields()
            // sözleşme kolonları
            .requiredString("run_id")
            .requiredString("track")
            .requiredString("run_kind")
            .requiredString("assets_version")
            .requiredString("code_commit")
            .requiredString("rule_version")
            .requiredString("feature_version")
            .requiredString("model_versions")
            .requiredString("source_offsets")
            .optionalString("replay_speed")
            .optionalLong("replay_offset_ms")
            .requiredLong("reorder_lateness_ms")
            .name("start_time").type(TS).noDefault()
            .name("end_time").type(Schema.createUnion(Schema.create(Schema.Type.NULL), TS)).withDefault(null)
            // ek kolonlar
            .requiredString("ucs")
            .requiredString("rules_sha256")
            .requiredString("models_sha256")       // "ad/sürüm=sha256,..." (jar'daki model JSON'ları)
            .requiredString("args")
            .endRecord();

    private ExperimentRuns() {}

    public static String path(RunConfig cfg) {
        return cfg.out + "/" + RunConfig.BOUNDED + "/" + TABLE + "/" + cfg.runId + ".parquet";
    }

    /** run_id daha önce kullanıldıysa hata: aynı run_id altında iki koşunun satırları karışmasın. */
    public static void ensureNew(RunConfig cfg) throws IOException {
        org.apache.hadoop.fs.Path p = new org.apache.hadoop.fs.Path(path(cfg));
        try (FileSystem fs = FileSystem.newInstance(URI.create(path(cfg)), new Configuration())) {
            if (fs.exists(p)) throw new IllegalStateException("run_id zaten kullanılmış: " + p);
        }
    }

    public static GenericRecord row(RunConfig cfg, Rules rules, String sourceOffsets, long startMs, Long endMs) {
        return row(cfg, rules, sourceOffsets, startMs, endMs, Map.of());
    }

    /** args = komut satırı + ek anahtarlar (Launcher: etkin paralellik; bounded bitişte sonuç sayaçları "result.*"). */
    public static String args(RunConfig cfg, Map<String, String> extra) {
        TreeMap<String, String> m = new TreeMap<>(cfg.raw);
        m.putAll(extra);
        return m.toString();
    }

    /** UC3: kuralların feature_version'ı; UC4 (model verildiyse): modelin feature_version'ı (ör. uc4-f1). */
    static String featureVersion(RunConfig cfg, Rules rules) {
        java.util.List<String> v = new java.util.ArrayList<>();
        if (cfg.ucs.contains(3)) v.add(rules.s("uc3.feature_version"));
        String eew = edu.hpdp.seismicpulse.ml.Model.versionFor(cfg.modelVersions, "eew_magnitude");
        if (cfg.ucs.contains(4) && eew != null) v.add(edu.hpdp.seismicpulse.ml.Model.load("eew_magnitude", eew).featureVersion);
        return String.join(",", v);
    }

    public static GenericRecord row(RunConfig cfg, Rules rules, String sourceOffsets, long startMs, Long endMs,
                                    Map<String, String> extraArgs) {
        GenericData.Record r = new GenericData.Record(SCHEMA);
        r.put("run_id", cfg.runId);
        r.put("track", TRACK);
        r.put("run_kind", cfg.mode);
        r.put("assets_version", cfg.assetsVersion);
        r.put("code_commit", cfg.codeCommit);
        r.put("rule_version", rules.version);
        r.put("feature_version", featureVersion(cfg, rules));
        r.put("model_versions", cfg.modelVersions);
        r.put("source_offsets", sourceOffsets);
        r.put("replay_speed", cfg.replaySpeed);
        r.put("replay_offset_ms", cfg.replayOffsetMs);
        r.put("reorder_lateness_ms", cfg.latenessMs);
        r.put("start_time", startMs);
        r.put("end_time", endMs);
        r.put("ucs", cfg.ucsString());
        r.put("rules_sha256", rules.sha256);
        r.put("models_sha256", modelHashes(cfg.modelVersions));
        r.put("args", args(cfg, extraArgs));
        return r;
    }

    /** @param overwrite bounded bitişte başlangıç satırını end_time ile günceller. */
    /** "forecast_m3_7d=v1" → "forecast_m3_7d/v1=<sha256 of models/forecast_m3_7d/v1.json in the jar>" */
    static String modelHashes(String modelVersions) {
        if (modelVersions == null || modelVersions.isBlank()) return "";
        StringBuilder sb = new StringBuilder();
        for (String part : modelVersions.split(",")) {
            String[] kv = part.trim().split("=");
            String res = "models/" + kv[0] + "/" + kv[1] + ".json";
            try (java.io.InputStream in = ExperimentRuns.class.getClassLoader().getResourceAsStream(res)) {
                if (in == null) throw new IllegalArgumentException("Model jar'da yok: " + res);
                byte[] h = java.security.MessageDigest.getInstance("SHA-256").digest(in.readAllBytes());
                if (sb.length() > 0) sb.append(',');
                sb.append(kv[0]).append('/').append(kv[1]).append('=').append(java.util.HexFormat.of().formatHex(h));
            } catch (IOException | java.security.NoSuchAlgorithmException e) {
                throw new IllegalStateException(e);
            }
        }
        return sb.toString();
    }

    /** Bounded bitişi: job'dan önce yazılan satır korunur (offset'ler, start_time), yalnız end_time güncellenir. */
    public static void finish(RunConfig cfg, long endMs) throws IOException {
        finish(cfg, endMs, null);
    }

    /** @param args null değilse args kolonu bununla değiştirilir (sonuç sayaçlarıyla). */
    public static void finish(RunConfig cfg, long endMs, String args) throws IOException {
        Configuration conf = new Configuration();
        org.apache.hadoop.fs.Path p = new org.apache.hadoop.fs.Path(path(cfg));
        GenericRecord row;
        try (org.apache.parquet.hadoop.ParquetReader<GenericRecord> rd = org.apache.parquet.avro.AvroParquetReader
                .<GenericRecord>builder(org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(p, conf)).withConf(conf).build()) {
            row = rd.read();
        }
        if (row == null) throw new IllegalStateException("experiment_runs satırı yok: " + p);
        GenericData.Record copy = new GenericData.Record(SCHEMA);
        for (org.apache.avro.Schema.Field f : SCHEMA.getFields()) {
            Object v = row.get(f.name());
            copy.put(f.name(), v instanceof org.apache.avro.util.Utf8 ? v.toString() : v);
        }
        copy.put("end_time", endMs);
        if (args != null) copy.put("args", args);
        write(cfg, copy, true);
    }

    public static void write(RunConfig cfg, GenericRecord row, boolean overwrite) throws IOException {
        Configuration conf = new Configuration();
        org.apache.hadoop.fs.Path p = new org.apache.hadoop.fs.Path(path(cfg));
        try (ParquetWriter<GenericRecord> w = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(p, conf))
                .withSchema(SCHEMA).withConf(conf).withWriteMode(overwrite ? ParquetFileWriter.Mode.OVERWRITE : ParquetFileWriter.Mode.CREATE).build()) {
            w.write(row);
        }
    }
}
