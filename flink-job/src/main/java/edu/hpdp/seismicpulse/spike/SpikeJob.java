package edu.hpdp.seismicpulse.spike;

import edu.hpdp.seismicpulse.common.HeartbeatWatermarks;
import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.MsgDeserializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.formats.avro.AvroWriters;
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;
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
 * --mode live|bounded   live: sınırsız okur; bounded: job başlarken son offset'lerde durur.
 * --bootstrap kafka:19092  --topic seis.waveform.chunks  --group spike-&lt;run_id&gt;
 * --run-id &lt;id&gt;  --lateness-ms 1000  --idle-ms 30000
 * --out hdfs://namenode:8020/seismic/spike/station_minute  (Avro, dt=YYYY-MM-DD bölümlü;
 *       live ve bounded aynı tabloya yazar, run_id kolonu ayırır)
 * </pre>
 *
 * Live ve bounded aynı {@link #build} fonksiyonunu kullanır; tek fark kaynağın sınırı.
 */
public final class SpikeJob {

    public static void main(String[] argv) throws Exception {
        Map<String, String> a = args(argv);
        String mode = a.getOrDefault("mode", "live");
        String runId = a.getOrDefault("run-id", "spike-" + System.currentTimeMillis());
        long lateness = Long.parseLong(a.getOrDefault("lateness-ms", "1000"));
        long idle = Long.parseLong(a.getOrDefault("idle-ms", "30000"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(Long.parseLong(a.getOrDefault("checkpoint-ms", "10000")));

        var src = KafkaSource.<Msg>builder()
                .setBootstrapServers(a.getOrDefault("bootstrap", "localhost:9092"))
                .setTopics(a.getOrDefault("topic", "seis.waveform.chunks"))
                .setGroupId(a.getOrDefault("group", "spike-" + runId))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new MsgDeserializer());
        if ("bounded".equals(mode)) {
            src.setBounded(OffsetsInitializer.latest());
        } else if (!"live".equals(mode)) {
            throw new IllegalArgumentException("--mode live|bounded");
        }

        // Watermark kaynakta, partition başına üretilir (Kafka partition'ları ayrı izlenir).
        DataStream<Msg> in = env.fromSource(src.build(), watermarks(lateness, idle), "chunks");
        SingleOutputStreamOperator<StationMinute> minutes = build(in, runId);

        String out = a.get("out");
        if (out == null) {
            minutes.print("minute");
            minutes.getSideOutput(StationMinuteCounter.LATE).print("late");
        } else {
            minutes.map(StationMinute::toAvro)
                    .returns(new GenericRecordAvroTypeInfo(StationMinute.SCHEMA))
                    .sinkTo(avroSink(out))
                    .name("avro-sink");
            minutes.getSideOutput(StationMinuteCounter.LATE)
                    .sinkTo(FileSink.forRowFormat(new Path(out + "_late/run_id=" + runId),
                            new SimpleStringEncoder<String>()).build())
                    .name("late-sink");
        }
        env.execute("seismic-pulse-spike " + mode + " " + runId);
    }

    public static WatermarkStrategy<Msg> watermarks(long latenessMs, long idleMs) {
        return HeartbeatWatermarks.strategy(latenessMs, idleMs);
    }

    /** Ortak pipeline: heartbeat'ler sinyale girmez, yalnızca watermark'ı ilerletir. */
    public static SingleOutputStreamOperator<StationMinute> build(DataStream<Msg> in, String runId) {
        return in.filter(Msg::isChunk).name("chunks-only")
                .keyBy(m -> m.seedId)
                .process(new StationMinuteCounter(runId)).name("station-minute");
    }

    static FileSink<GenericRecord> avroSink(String base) {
        return FileSink.forBulkFormat(new Path(base), AvroWriters.forGenericRecord(StationMinute.SCHEMA))
                .withBucketAssigner(new DtBucket())
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .withOutputFileConfig(OutputFileConfig.builder().withPartSuffix(".avro").build())
                .build();
    }

    /** Hive partition dizini: dt=YYYY-MM-DD (event zamanından, UTC). */
    static final class DtBucket implements BucketAssigner<GenericRecord, String> {
        @Override
        public String getBucketId(GenericRecord r, Context ctx) {
            long ms = (Long) r.get("minute_event_ms");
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
