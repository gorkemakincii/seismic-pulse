package edu.hpdp.seismicpulse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.RunConfig;
import edu.hpdp.seismicpulse.common.SourceOffsets;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.hadoop.conf.Configuration;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Gerçek Kafka'yla entegrasyon (Docker'daki küme ya da CI'daki servis konteyneri; erişilemezse testler atlanır):
 * kaynak offset'lerinin çözülmesi ({@link SourceOffsets#resolve}), bounded koşunun job başlarken kaydedilen son
 * offset'lerde durması (spec §5) ve {@link Launcher#main}'in uçtan uca bounded koşusu (çıktı yerel dosya sistemine).
 * Bootstrap: KAFKA_BOOTSTRAP ortam değişkeni, yoksa localhost:9092.
 */
class KafkaIntegrationTest {
    static final String BOOT = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
    static final Path FIX = Path.of(System.getProperty("assets.dir", "../course-assets-v1/course-assets-v1"), "fixtures");
    static final String TAG = Long.toString(System.currentTimeMillis(), 36);
    static final List<String> TOPICS = new ArrayList<>();
    static Admin admin;

    @BeforeAll
    static void kafka() {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOT);
        p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
        p.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);
        try {
            admin = Admin.create(p);
            admin.listTopics().names().get(6, TimeUnit.SECONDS);
        } catch (Exception e) {
            if (admin != null) admin.close();
            admin = null;
        }
    }

    @BeforeEach
    void needsKafka() {
        Assumptions.assumeTrue(admin != null, "Kafka yok (" + BOOT + "): test atlandı");
    }

    @AfterAll
    static void cleanup() throws Exception {
        if (admin == null) return;
        if (!TOPICS.isEmpty()) admin.deleteTopics(TOPICS).all().get(30, TimeUnit.SECONDS);
        admin.close();
    }

    static String topic(String name, int partitions) throws Exception {
        String t = "it." + TAG + "." + name;
        admin.createTopics(List.of(new NewTopic(t, partitions, (short) 1))).all().get(30, TimeUnit.SECONDS);
        TOPICS.add(t);
        return t;
    }

    /** Kayıtlar verilen partition'a, verilen Kafka timestamp'iyle (sırayla) yazılır. */
    static void produce(String topic, List<Object[]> partitionTsJson) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOT);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        try (KafkaProducer<byte[], byte[]> pr = new KafkaProducer<>(p, new ByteArraySerializer(), new ByteArraySerializer())) {
            for (Object[] r : partitionTsJson) {
                pr.send(new ProducerRecord<>(topic, (Integer) r[0], (Long) r[1], null,
                        ((String) r[2]).getBytes(StandardCharsets.UTF_8)));
            }
            pr.flush();
        }
    }

    static String chunk(String seed, long t) {
        return "{\"seed_id\": \"" + seed + "\", \"start_event_ms\": " + t + ", \"sampling_rate\": 100.0, \"samples\": [1, 2, 3]}";
    }

    static Map<Integer, Long> byPartition(Map<TopicPartition, Long> m) {
        Map<Integer, Long> out = new HashMap<>();
        m.forEach((tp, off) -> out.put(tp.partition(), off));
        return out;
    }

    @Test
    void offsetsResolveFromEarliestLatestAndTimestamp() throws Exception {
        String t = topic("offsets", 3);
        List<Object[]> recs = new ArrayList<>();
        for (int i = 0; i < 10; i++) recs.add(new Object[]{0, 1000L * (i + 1), chunk("A", 1000L * (i + 1))});
        for (int i = 0; i < 5; i++) recs.add(new Object[]{1, 1000L * (i + 1), chunk("B", 1000L * (i + 1))});
        produce(t, recs);   // partition 2 boş
        assertEquals(Map.of(0, 0L, 1, 0L, 2, 0L), byPartition(SourceOffsets.resolve(BOOT, t, null, false)));
        assertEquals(Map.of(0, 10L, 1, 5L, 2, 0L), byPartition(SourceOffsets.resolve(BOOT, t, null, true)));
        // timestamp ≥ 3500 olan ilk kayıt (4000, offset 3); daha yenisi yoksa son offset
        assertEquals(Map.of(0, 3L, 1, 3L, 2, 0L), byPartition(SourceOffsets.resolve(BOOT, t, 3500L, false)));
        assertEquals(Map.of(0, 10L, 1, 5L, 2, 0L), byPartition(SourceOffsets.resolve(BOOT, t, 99_000L, false)));
        JsonNode j = new ObjectMapper().readTree(SourceOffsets.json(t, SourceOffsets.resolve(BOOT, t, null, false),
                SourceOffsets.resolve(BOOT, t, null, true)));
        assertEquals("{\"0\":0,\"1\":0,\"2\":0}", j.get(t).get("start").toString());
        assertEquals("{\"0\":10,\"1\":5,\"2\":0}", j.get(t).get("end").toString(), "experiment_runs.source_offsets biçimi");
    }

    @Test
    void boundedSourceStopsAtTheEndOffsetsRecordedAtStart() throws Exception {
        String t = topic("bounded", 2);
        List<Object[]> first = new ArrayList<>();
        for (int i = 0; i < 40; i++) first.add(new Object[]{i % 2, 1000L * i, chunk("S" + (i % 2), 1000L * i)});
        produce(t, first);
        RunConfig cfg = RunConfig.parse(new String[]{"--mode", "bounded", "--run-id", "it-bounded", "--bootstrap", BOOT,
                "--chunks-topic", t});
        // Launcher'daki gibi: başlangıç ve son offset'ler job kurulmadan önce kaydedilir
        Map<TopicPartition, Long> start = SourceOffsets.resolve(BOOT, t, null, false), end = SourceOffsets.resolve(BOOT, t, null, true);
        List<Object[]> later = new ArrayList<>();
        for (int i = 0; i < 25; i++) later.add(new Object[]{i % 2, 100_000L + i, chunk("LATE", 100_000L + i)});
        produce(t, later);   // kayıttan sonra yazılan: bounded koşu bunları okumamalı

        var src = Launcher.chunkSource(cfg, start, end);
        assertEquals(Boundedness.BOUNDED, src.getBoundedness());
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        List<Msg> got = new ArrayList<>();
        env.fromSource(src, WatermarkStrategy.noWatermarks(), "chunks").executeAndCollect("bounded-stop").forEachRemaining(got::add);
        assertEquals(40, got.size(), "yalnız başlangıçta kaydedilen aralık");
        assertTrue(got.stream().noneMatch(m -> "LATE".equals(m.seedId)));
        for (Msg m : got) assertEquals(m.seedId.equals("S0") ? 0 : 1, m.partition, "partition kaynakta taşınır");

        RunConfig live = RunConfig.parse(new String[]{"--mode", "live", "--run-id", "it-live", "--bootstrap", BOOT, "--chunks-topic", t});
        assertEquals(Boundedness.CONTINUOUS_UNBOUNDED, Launcher.chunkSource(live, start, null).getBoundedness());
    }

    static List<GenericRecord> parquet(Path dir) throws Exception {
        List<GenericRecord> out = new ArrayList<>();
        try (Stream<Path> s = Files.walk(dir)) {
            for (Path f : s.filter(p -> p.toString().endsWith(".parquet") && !p.getFileName().toString().startsWith(".")).toList()) {
                try (ParquetReader<GenericRecord> rd = AvroParquetReader.<GenericRecord>builder(
                        HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(f.toUri()), new Configuration())).build()) {
                    for (GenericRecord r = rd.read(); r != null; r = rd.read()) out.add(r);
                }
            }
        }
        return out;
    }

    @Test
    void launcherRunsABoundedJobEndToEnd() throws Exception {
        // girdi: kursun sıralama fixture'ı (chunk'lar + heartbeat'ler), Kafka timestamp'i olay zamanı
        String t = topic("launcher", 1);
        List<Object[]> recs = new ArrayList<>();
        ObjectMapper json = new ObjectMapper();
        for (String line : Files.readAllLines(FIX.resolve("ordering_in_order.jsonl"))) {
            if (line.isBlank()) continue;
            JsonNode n = json.readTree(line);
            long ts = n.has("start_event_ms") ? n.get("start_event_ms").asLong() : n.get("event_ms").asLong();
            recs.add(new Object[]{0, ts, line});
        }
        produce(t, recs);
        Path out = Path.of("target/launcher-it").toAbsolutePath().resolve(TAG);
        String runId = "it-launcher-" + TAG;
        String[] args = {"--mode", "bounded", "--run-id", runId, "--uc", "1", "--bootstrap", BOOT, "--chunks-topic", t,
                "--out", out.toUri().toString().replaceAll("/$", ""), "--checkpoint-ms", "500", "--code-commit", "test",
                "--lateness-ms", "1000"};
        Launcher.main(args);

        // trigger'lar: fixture'ın beklediği (L = 1 s)
        JsonNode e = json.readTree(FIX.resolve("ordering_expected.json").toFile()).get("cases").get("in_order").get("L=1s");
        List<String> want = new ArrayList<>(), got = new ArrayList<>();
        e.get("triggers").forEach(x -> want.add(x.get("kind").asText() + "@" + x.get("time_ms").asLong()));
        for (GenericRecord r : parquet(out.resolve("bounded/triggers_avro")))
            got.add(r.get("kind") + "@" + r.get("trigger_event_ms"));
        got.sort((a, b) -> Long.compare(Long.parseLong(a.split("@")[1]), Long.parseLong(b.split("@")[1])));
        assertEquals(want, got);
        assertTrue(parquet(out.resolve("bounded/station_health_avro")).size() > 0);

        // experiment_runs: tek satır, kaydedilen offset'ler, bitiş zamanı
        List<GenericRecord> runs = parquet(out.resolve("bounded/experiment_runs"));
        assertEquals(1, runs.size());
        GenericRecord row = runs.get(0);
        assertEquals("bounded", row.get("run_kind").toString());
        JsonNode off = json.readTree(row.get("source_offsets").toString()).get(t);
        assertEquals("{\"0\":0}", off.get("start").toString());
        assertEquals("{\"0\":" + recs.size() + "}", off.get("end").toString());
        assertNotNull(row.get("end_time"), "bounded bitişte end_time yazılır");

        // aynı run_id ikinci kez: reddedilir (koşu başına tek satır); live'da --end anlamsız
        assertThrows(IllegalStateException.class, () -> Launcher.main(args));
        assertThrows(IllegalArgumentException.class, () -> Launcher.main(new String[]{"--mode", "live", "--run-id",
                "it-live-end-" + TAG, "--uc", "1", "--bootstrap", BOOT, "--chunks-topic", t, "--end", "2019-07-18T00:00:00Z",
                "--out", out.toUri().toString().replaceAll("/$", "")}));
    }
}
