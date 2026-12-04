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
        GenericData.Record r = new GenericData.Record(SCHEMA);
        r.put("run_id", cfg.runId);
        r.put("track", TRACK);
        r.put("run_kind", cfg.mode);
        r.put("assets_version", cfg.assetsVersion);
        r.put("code_commit", cfg.codeCommit);
        r.put("rule_version", rules.version);
        r.put("feature_version", cfg.featureVersion);
        r.put("model_versions", cfg.modelVersions);
        r.put("source_offsets", sourceOffsets);
        r.put("replay_speed", cfg.replaySpeed);
        r.put("replay_offset_ms", cfg.replayOffsetMs);
        r.put("reorder_lateness_ms", cfg.latenessMs);
        r.put("start_time", startMs);
        r.put("end_time", endMs);
        r.put("ucs", cfg.ucsString());
        r.put("rules_sha256", rules.sha256);
        r.put("args", new TreeMap<>(cfg.raw).toString());
        return r;
    }

    /** @param overwrite bounded bitişte başlangıç satırını end_time ile günceller. */
    public static void write(RunConfig cfg, GenericRecord row, boolean overwrite) throws IOException {
        Configuration conf = new Configuration();
        org.apache.hadoop.fs.Path p = new org.apache.hadoop.fs.Path(path(cfg));
        try (ParquetWriter<GenericRecord> w = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(p, conf))
                .withSchema(SCHEMA).withConf(conf).withWriteMode(overwrite ? ParquetFileWriter.Mode.OVERWRITE : ParquetFileWriter.Mode.CREATE).build()) {
            w.write(row);
        }
    }
}
