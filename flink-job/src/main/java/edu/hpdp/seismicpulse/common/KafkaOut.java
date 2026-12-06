package edu.hpdp.seismicpulse.common;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.TreeMap;

/**
 * Live koşunun türetilmiş Kafka topic'leri (spec §5: "writing Avro and Kafka topics"; §3 diyagramı).
 * <ul>
 *   <li>{@code seis.triggers}: triggers_avro satırları, anahtar seed_id (12 partition, istasyon sırası korunur)</li>
 *   <li>{@code seis.candidates}: candidates_avro durum değişiklikleri, anahtar candidate_id</li>
 *   <li>{@code seis.predictions}: predictions satırları + model_name/model_version, anahtar entity_id
 *       (UC4 alarmları {@code alerted = true}; UC3 haftalık tahminleri)</li>
 * </ul>
 * Değer: sözleşme satırının JSON'u (Avro şemasıyla aynı alan adları, zamanlar epoch ms) — HDFS satırıyla birebir aynı
 * içerik, böylece Kafka tüketicisi ile Hive aynı run_id'yi ve deterministik anahtarları görür.
 *
 * Garanti: AT_LEAST_ONCE (checkpoint'te flush). Alarm, dosyanın checkpoint'te kapanmasını beklemeden ms içinde
 * yayınlanır; yeniden başlatmada son checkpoint'ten sonraki satırlar tekrar yayınlanabilir, tüketici deterministik
 * anahtarla (trigger_id / candidate_id + state / entity_id) tekilleştirir. EXACTLY_ONCE (transactional) seçilmedi:
 * okuma tarafı read_committed ile satırları ancak checkpoint'te görür, bu da düşük gecikme amacını bozar.
 * HDFS tarafı ayrıca exactly-once'tır (FileSink, checkpoint'te commit). Bounded koşu Kafka'ya yazmaz.
 */
public final class KafkaOut {
    public static final String TRIGGERS = "seis.triggers", CANDIDATES = "seis.candidates", PREDICTIONS = "seis.predictions";

    private KafkaOut() {}

    /** Live ve {@code --kafka-out} açıksa (varsayılan) satırları topic'e yazar. */
    public static void write(DataStream<GenericRecord> rows, RunConfig cfg, String topic, String keyField,
                             Map<String, String> extra, String uid) {
        if (!cfg.live() || !cfg.kafkaOut) return;
        KafkaSink<GenericRecord> sink = KafkaSink.<GenericRecord>builder()
                .setBootstrapServers(cfg.bootstrap)
                .setRecordSerializer(new JsonRows(topic, keyField, extra))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setProperty("linger.ms", "0")
                .build();
        var s = rows.sinkTo(sink).name(topic + "-kafka").uid(uid + "-kafka");
        // Aday durumları ve tahminler tek partition'lı topic'lere üretici sırasıyla gitmeli: UC2/UC3/UC4 operatörleri
        // paralellik 1; sink de 1 olursa zincir forward kalır (yoksa rebalance satırları birden çok üreticiye dağıtır ve
        // aynı adayın PRELIMINARY/CONFIRMED satırları Kafka'da yer değiştirebilir). Triggers istasyon anahtarlı: UC1'le aynı.
        if (!TRIGGERS.equals(topic)) s.setParallelism(1);
    }

    /** GenericRecord → JSON (Avro'nun JSON gösterimi; map/array dahil) + sabit ek alanlar. */
    public static final class JsonRows implements KafkaRecordSerializationSchema<GenericRecord> {
        private final String topic, keyField;
        private final TreeMap<String, String> extra;

        public JsonRows(String topic, String keyField, Map<String, String> extra) {
            this.topic = topic;
            this.keyField = keyField;
            this.extra = extra == null ? new TreeMap<>() : new TreeMap<>(extra);
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(GenericRecord r, KafkaSinkContext ctx, Long timestamp) {
            Object k = r.get(keyField);
            byte[] key = k == null ? null : k.toString().getBytes(StandardCharsets.UTF_8);
            // Zaman damgası null → üreticinin duvar saati (CreateTime = yayın anı; alarm gecikmesi ve deney 4'ün kurtarma
            // süresi buradan okunur). Olay zamanı JSON'da.
            return new ProducerRecord<>(topic, null, null, key, json(r, extra).getBytes(StandardCharsets.UTF_8));
        }

        static String json(GenericRecord r, Map<String, String> extra) {
            String body = GenericData.get().toString(r);
            if (extra.isEmpty()) return body;
            StringBuilder sb = new StringBuilder(body.substring(0, body.length() - 1));
            for (Map.Entry<String, String> e : extra.entrySet()) {
                sb.append(", \"").append(e.getKey()).append("\": \"").append(e.getValue()).append('"');
            }
            return sb.append('}').toString();
        }
    }
}
