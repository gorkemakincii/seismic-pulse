package edu.hpdp.seismicpulse.common;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.BulkWriter;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.formats.avro.AvroWriters;
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;
import org.apache.flink.formats.parquet.avro.AvroParquetWriters;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;

import java.time.Instant;
import java.time.ZoneOffset;

/**
 * Sözleşme tablosuna yazan FileSink. Live → Avro, bounded → Parquet; dizin {@code OUT/<mode>/<tablo>/},
 * Hive partition'ları {@code <prefix>/dt=YYYY-MM-DD} (dt, event zamanından, UTC).
 *
 * Dosyalar checkpoint'te ve 5 s kayıtsız kalınca kapanır: dosya sayısı ≈ (checkpoint ya da boşta kalma sayısı) × alt
 * görev × bucket; açık yazıcı sayısı sınırlıdır.
 * Dosya adları part-&lt;uuid&gt;-&lt;n&gt;; her koşu kendi run_id kolonunu taşır, dosyalar koşular arasında paylaşılmaz.
 */
public final class ContractSink {
    /** Bu kadar süre kayıt almayan dosya kapanır (bkz. {@link CheckpointOrIdleRollingPolicy}). */
    static final long IDLE_ROLL_MS = 5_000;

    private ContractSink() {}

    /**
     * @param records    sözleşmenin Avro şemasındaki kayıtlar ({@link Contract#typeInfo})
     * @param partitions dt'den önceki Hive partition'ları, örn. "rule_version=v1" ya da
     *                   "model_name=eew_magnitude/model_version=v1"; yoksa ""
     * @param dtField    dt'nin hesaplandığı ms alanı
     */
    public static void write(DataStream<GenericRecord> records, RunConfig cfg, String table, String partitions,
                             String dtField) {
        write(records, cfg, table, Contract.avro(table), Contract.parquet(table), partitions, dtField);
    }

    /** Şemalar açıkça verilir (predictions_avro v2: modelin çıktı alanlarıyla, {@link Contract#predictions}). */
    public static void write(DataStream<GenericRecord> records, RunConfig cfg, String table, Schema avro, Schema pq,
                             String partitions, String dtField) {
        String dir = cfg.tableDir(table);
        Bucket bucket = new Bucket(partitions, dtField);
        // ML tabloları (predictions/labels/evaluation) her model için ayrı sink: uid model adını içerir (UC3 ve UC4
        // aynı job'da; aksi hâlde "Hash collision on user-specified ID"). Diğer tabloların uid'si değişmez.
        String uid = table + (partitions.startsWith("model_name=")
                ? "-" + partitions.split("/")[0].substring("model_name=".length()) : "") + "-sink";
        if (cfg.live()) {
            records.sinkTo(sink(dir, AvroWriters.forGenericRecord(avro), bucket, ".avro"))
                    .name(table + "-avro").uid(uid);
        } else {
            records.map(new ToParquet(pq.toString())).returns(new GenericRecordAvroTypeInfo(pq)).name(table + "-to-parquet")
                    .sinkTo(sink(dir, AvroParquetWriters.forGenericRecord(pq), bucket, ".parquet"))
                    .name(table + "-parquet").uid(uid);
        }
    }

    static FileSink<GenericRecord> sink(String dir, BulkWriter.Factory<GenericRecord> writer, Bucket bucket, String suffix) {
        return FileSink.forBulkFormat(new Path(dir), writer)
                .withBucketAssigner(bucket)
                .withRollingPolicy(new CheckpointOrIdleRollingPolicy<>(IDLE_ROLL_MS))
                .withBucketCheckInterval(1000)
                .withOutputFileConfig(OutputFileConfig.builder().withPartSuffix(suffix).build())
                .build();
    }

    static final class ToParquet implements MapFunction<GenericRecord, GenericRecord> {
        private final String schemaJson;
        private transient Schema schema;

        ToParquet(String schemaJson) {
            this.schemaJson = schemaJson;
        }

        @Override
        public GenericRecord map(GenericRecord r) {
            if (schema == null) schema = new Schema.Parser().parse(schemaJson);
            return Contract.toParquet(r, schema);
        }
    }

    /** {@code <partitions>/dt=YYYY-MM-DD}. */
    static final class Bucket implements BucketAssigner<GenericRecord, String> {
        private final String prefix;
        private final String dtField;

        Bucket(String partitions, String dtField) {
            this.prefix = partitions == null || partitions.isEmpty() ? "" : partitions + "/";
            this.dtField = dtField;
        }

        @Override
        public String getBucketId(GenericRecord r, Context ctx) {
            long ms = (Long) r.get(dtField);
            return prefix + "dt=" + Instant.ofEpochMilli(ms).atZone(ZoneOffset.UTC).toLocalDate();
        }

        @Override
        public SimpleVersionedSerializer<String> getSerializer() {
            return SimpleVersionedStringSerializer.INSTANCE;
        }
    }
}
