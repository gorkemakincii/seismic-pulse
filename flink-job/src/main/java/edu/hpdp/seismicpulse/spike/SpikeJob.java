package edu.hpdp.seismicpulse.spike;

import edu.hpdp.seismicpulse.common.HeartbeatWatermarks;
import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.MsgDeserializer;
import edu.hpdp.seismicpulse.common.PartitionClock;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.BulkWriter;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.formats.avro.AvroWriters;
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;
import org.apache.flink.formats.parquet.avro.AvroParquetWriters;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;

/**
 * Faz 0 teknoloji spike'ı.
 *
 * <pre>
 * --mode live|bounded   live: sınırsız okur; bounded: job başlarken son offset'lerde durur (STREAMING modu).
 * --bootstrap kafka:19092  --topic seis.waveform.chunks  --group spike-&lt;run_id&gt;
 * --run-id &lt;id&gt;  --lateness-ms 1000  --idle-ms 0 (kapalı)  --checkpoint-ms 60000
 * --out hdfs://namenode:8020/seismic/spike   tablo dizinlerinin kökü:
 *       live    → station_minute/     Avro, zaman BIGINT epoch ms
 *       bounded → station_minute_pq/  Parquet, zaman TIMESTAMP        (spec §7; --format avro|parquet ile değişir)
 *       station_minute_late/run_id=…/   partition saatine göre geç kalan chunk'lar (seed_id,start_event_ms)
 *       station_minute_closed/run_id=…/ dakikası kapanmışken gelen zamanında chunk'lar (beklenen: boş)
 *       Hepsi dt=YYYY-MM-DD bölümlü; live ve bounded aynı kökü kullanır, run_id kolonu ayırır.
 * </pre>
 *
 * Live ve bounded aynı {@link #build} fonksiyonunu kullanır; tek fark kaynağın sınırı ve çıktı biçimi.
 */
public final class SpikeJob {

    public static void main(String[] argv) throws Exception {
        Map<String, String> a = args(argv);
        String mode = a.getOrDefault("mode", "live");
        String runId = a.getOrDefault("run-id", "spike-" + System.currentTimeMillis());
        long lateness = Long.parseLong(a.getOrDefault("lateness-ms", "1000"));
        long idle = Long.parseLong(a.getOrDefault("idle-ms", "0"));
        if (!"live".equals(mode) && !"bounded".equals(mode)) {
            throw new IllegalArgumentException("--mode live|bounded");
        }
        String format = a.getOrDefault("format", "live".equals(mode) ? "avro" : "parquet");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Bulk dosyalar her checkpoint'te kapanır: aralık, alt görev × bucket başına dosya sayısını belirler (spec §9).
        env.enableCheckpointing(Long.parseLong(a.getOrDefault("checkpoint-ms", "60000")));

        var src = KafkaSource.<Msg>builder()
                .setBootstrapServers(a.getOrDefault("bootstrap", "localhost:9092"))
                .setTopics(a.getOrDefault("topic", "seis.waveform.chunks"))
                .setGroupId(a.getOrDefault("group", "spike-" + runId))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new MsgDeserializer());
        if ("bounded".equals(mode)) src.setBounded(OffsetsInitializer.latest());

        // Watermark kaynakta, partition başına üretilir (Kafka partition'ları ayrı izlenir).
        DataStream<Msg> in = env.fromSource(src.build(), watermarks(lateness, idle), "chunks");
        SingleOutputStreamOperator<Msg> onTime = partitionClock(in, lateness);
        SingleOutputStreamOperator<StationMinute> minutes = count(onTime, runId);
        DataStream<String> late = onTime.getSideOutput(PartitionClock.TOO_LATE).map(SpikeJob::chunkKey).name("late-key");
        DataStream<String> closed = minutes.getSideOutput(StationMinuteCounter.CLOSED_MINUTE).map(SpikeJob::chunkKey).name("closed-key");

        String out = a.get("out");
        if (out == null) {
            minutes.print("minute");
            late.print("late");
            closed.print("closed");
        } else if ("avro".equals(format)) {
            minutes.map(StationMinute::toAvro).returns(new GenericRecordAvroTypeInfo(StationMinute.SCHEMA))
                    .sinkTo(bulkSink(out + "/station_minute", AvroWriters.forGenericRecord(StationMinute.SCHEMA),
                            "minute_event_ms", ".avro")).name("avro-sink");
        } else if ("parquet".equals(format)) {
            minutes.map(StationMinute::toParquet).returns(new GenericRecordAvroTypeInfo(StationMinute.PQ_SCHEMA))
                    .sinkTo(bulkSink(out + "/station_minute_pq", AvroParquetWriters.forGenericRecord(StationMinute.PQ_SCHEMA),
                            "minute_ts", ".parquet")).name("parquet-sink");
        } else {
            throw new IllegalArgumentException("--format avro|parquet");
        }
        if (out != null) {
            late.sinkTo(textSink(out + "/station_minute_late/run_id=" + runId)).name("late-sink");
            closed.sinkTo(textSink(out + "/station_minute_closed/run_id=" + runId)).name("closed-sink");
        }
        env.execute("seismic-pulse-spike " + mode + " " + runId);
    }

    public static WatermarkStrategy<Msg> watermarks(long latenessMs, long idleMs) {
        return HeartbeatWatermarks.strategy(latenessMs, idleMs);
    }

    /** Heartbeat'ler burada tüketilir; geç kararı partition'ın kendi saatine göre verilir. */
    public static SingleOutputStreamOperator<Msg> partitionClock(DataStream<Msg> in, long latenessMs) {
        return in.keyBy(m -> m.partition).process(new PartitionClock(latenessMs)).name("partition-clock");
    }

    public static SingleOutputStreamOperator<StationMinute> count(DataStream<Msg> onTimeChunks, String runId) {
        return onTimeChunks.keyBy(m -> m.seedId).process(new StationMinuteCounter(runId)).name("station-minute");
    }

    /** Ortak pipeline (live ve bounded): partition saati → istasyon × dakika sayımı. */
    public static SingleOutputStreamOperator<StationMinute> build(DataStream<Msg> in, String runId, long latenessMs) {
        return count(partitionClock(in, latenessMs), runId);
    }

    static String chunkKey(Msg m) {
        return m.seedId + "," + m.eventMs;
    }

    static FileSink<GenericRecord> bulkSink(String base, BulkWriter.Factory<GenericRecord> writer, String timeField,
                                            String suffix) {
        return FileSink.forBulkFormat(new Path(base), writer)
                .withBucketAssigner(new DtBucket(timeField))
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .withOutputFileConfig(OutputFileConfig.builder().withPartSuffix(suffix).build())
                .build();
    }

    static FileSink<String> textSink(String base) {
        return FileSink.forRowFormat(new Path(base), new SimpleStringEncoder<String>())
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .withOutputFileConfig(OutputFileConfig.builder().withPartSuffix(".csv").build())
                .build();
    }

    /** Hive partition dizini: dt=YYYY-MM-DD (event zamanından, UTC). */
    static final class DtBucket implements BucketAssigner<GenericRecord, String> {
        private final String timeField;

        DtBucket(String timeField) {
            this.timeField = timeField;
        }

        @Override
        public String getBucketId(GenericRecord r, Context ctx) {
            long ms = (Long) r.get(timeField);
            return "dt=" + Instant.ofEpochMilli(ms).atZone(ZoneOffset.UTC).toLocalDate();
        }

        @Override
        public SimpleVersionedSerializer<String> getSerializer() {
            return SimpleVersionedStringSerializer.INSTANCE;
        }
    }

    static Map<String, String> args(String[] argv) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i < argv.length; i++) {
            if (!argv[i].startsWith("--")) throw new IllegalArgumentException("Beklenmeyen argüman: " + argv[i]);
            String k = argv[i].substring(2);
            m.put(k, i + 1 < argv.length && !argv[i + 1].startsWith("--") ? argv[++i] : "true");
        }
        return m;
    }

    private SpikeJob() {}
}
