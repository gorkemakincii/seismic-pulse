package edu.hpdp.seismicpulse.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;

/**
 * Kaynak offset'leri job başlamadan önce Kafka'dan okunur ve sabitlenir:
 * bounded koşu bu son offset'lerde durur (spec §5: "end offsets recorded at start") ve her ikisi
 * experiment_runs.source_offsets'e yazılır.
 */
public final class SourceOffsets {
    private SourceOffsets() {}

    /** ts verilmişse Kafka timestamp'i ts'ye eşit/büyük ilk offset (yoksa son offset), verilmemişse earliest/latest. */
    public static Map<TopicPartition, Long> resolve(String bootstrap, String topic, Long tsMs, boolean latestIfNoTs)
            throws ExecutionException, InterruptedException {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (Admin admin = Admin.create(p)) {
            var desc = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
            Map<TopicPartition, OffsetSpec> spec = new HashMap<>();
            Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
            desc.partitions().forEach(pi -> {
                TopicPartition tp = new TopicPartition(topic, pi.partition());
                spec.put(tp, tsMs != null ? OffsetSpec.forTimestamp(tsMs)
                        : latestIfNoTs ? OffsetSpec.latest() : OffsetSpec.earliest());
                latest.put(tp, OffsetSpec.latest());
            });
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> got = admin.listOffsets(spec).all().get();
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> end = admin.listOffsets(latest).all().get();
            // HashMap: OffsetsInitializer.offsets() job grafiğiyle serileştirilir (lambda karşılaştırıcılı TreeMap olmaz).
            Map<TopicPartition, Long> out = new HashMap<>();
            got.forEach((tp, info) -> out.put(tp, info.offset() >= 0 ? info.offset() : end.get(tp).offset()));
            return out;
        }
    }

    /** {"topic": {"start": {"0": 12, ...}, "end": {...} | null}} */
    public static String json(String topic, Map<TopicPartition, Long> start, Map<TopicPartition, Long> end) {
        return json(Map.of(topic, start), end == null ? null : Map.of(topic, end));
    }

    /** Birden çok topic: {"topic": {"start": ..., "end": ...}, ...} */
    public static String json(Map<String, Map<TopicPartition, Long>> starts, Map<String, Map<TopicPartition, Long>> ends) {
        Map<String, Object> all = new TreeMap<>();
        starts.forEach((topic, start) -> {
            Map<String, Object> t = new LinkedHashMap<>();
            t.put("start", byPartition(start));
            t.put("end", ends == null ? null : byPartition(ends.get(topic)));
            all.put(topic, t);
        });
        try {
            return new ObjectMapper().writeValueAsString(all);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Map<String, Long> byPartition(Map<TopicPartition, Long> m) {
        Map<String, Long> out = new LinkedHashMap<>();
        new TreeMap<>(m.entrySet().stream().collect(java.util.stream.Collectors.toMap(e -> e.getKey().partition(),
                Map.Entry::getValue))).forEach((p, off) -> out.put(String.valueOf(p), off));
        return out;
    }
}
