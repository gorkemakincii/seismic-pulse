package edu.hpdp.seismicpulse.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.generic.GenericData;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KafkaOutTest {
    @Test
    void candidateRowBecomesKeyedJsonWithTheSameFields() throws Exception {
        GenericData.Record r = Contract.record(Contract.CANDIDATES);
        r.put("run_id", "r1");
        r.put("candidate_id", "abc");
        r.put("state", "PRELIMINARY");
        r.put("first_trigger_event_ms", 1_562_382_000_000L);
        r.put("stations", List.of("CI.CLC..HHZ", "CI.SRT..HHZ", "CI.TOW2..HHZ"));
        r.put("catalog_event_id", null);
        r.put("catalog_version", null);
        r.put("state_event_ms", 1_562_382_002_000L);
        ProducerRecord<byte[], byte[]> pr = new KafkaOut.JsonRows(KafkaOut.CANDIDATES, "candidate_id",
                Map.of("rule_version", "v1")).serialize(r, null, 5L);
        assertEquals(KafkaOut.CANDIDATES, pr.topic());
        assertEquals("abc", new String(pr.key(), StandardCharsets.UTF_8));
        JsonNode j = new ObjectMapper().readTree(pr.value());
        assertEquals("PRELIMINARY", j.get("state").asText());
        assertEquals(1_562_382_002_000L, j.get("state_event_ms").asLong());
        assertEquals(3, j.get("stations").size());
        assertEquals("v1", j.get("rule_version").asText());
        assertEquals(true, j.get("catalog_event_id").isNull());
    }

    @Test
    void predictionMapFeaturesAreJson() throws Exception {
        GenericData.Record r = Contract.record(Contract.PREDICTIONS);
        Map<String, Double> f = new LinkedHashMap<>();
        f.put("mean_log_pd", -5.5);
        r.put("run_id", "r1");
        r.put("entity_id", "e\"1");
        r.put("features", f);
        r.put("prediction", 4.2);
        r.put("baseline", null);
        r.put("alerted", true);
        r.put("is_warmup", false);
        r.put("event_ms", 1L);
        r.put("third_chunk_arrival_wall_ms", 2L);
        r.put("ready_wall_ms", 3L);
        r.put("emitted_wall_ms", 4L);
        String s = new String(new KafkaOut.JsonRows(KafkaOut.PREDICTIONS, "entity_id",
                Map.of("model_name", "eew_magnitude", "model_version", "v1")).serialize(r, null, null).value(), StandardCharsets.UTF_8);
        JsonNode j = new ObjectMapper().readTree(s);
        assertEquals(-5.5, j.get("features").get("mean_log_pd").asDouble());
        assertEquals("e\"1", j.get("entity_id").asText());
        assertEquals("eew_magnitude", j.get("model_name").asText());
        assertEquals(true, j.get("alerted").asBoolean());
    }
}
