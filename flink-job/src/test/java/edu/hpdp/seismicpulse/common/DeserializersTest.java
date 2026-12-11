package edu.hpdp.seismicpulse.common;

import edu.hpdp.seismicpulse.uc2.CatalogDeserializer;
import edu.hpdp.seismicpulse.uc2.CatalogMsg;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Kafka kaynaklarının deserializer'ları, kursun producer'larının yazdığı biçimle (spec §3.2;
 * course-assets-v1/producers/waveform_producer.py, catalog_producer.py, replay.py heartbeat'i).
 */
class DeserializersTest {

    static ConsumerRecord<byte[], byte[]> rec(String topic, int partition, String key, String json) {
        return new ConsumerRecord<>(topic, partition, 42L, key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                json.getBytes(StandardCharsets.UTF_8));
    }

    static List<Msg> msgs(ConsumerRecord<byte[], byte[]> r) throws IOException {
        List<Msg> out = new ArrayList<>();
        new MsgDeserializer().deserialize(r, new ListCollector<>(out));
        return out;
    }

    static CatalogMsg cat(String json) throws IOException {
        List<CatalogMsg> out = new ArrayList<>();
        new CatalogDeserializer().deserialize(rec("seis.catalog.feed", 0, null, json), new ListCollector<>(out));
        assertEquals(1, out.size());
        return out.get(0);
    }

    @Test
    void waveformChunkCarriesPartitionAndSourceArrivalTime() throws Exception {
        long before = System.currentTimeMillis();
        List<Msg> out = msgs(rec("seis.waveform.chunks", 7, "CI.CLC..HHZ",
                "{\"seed_id\": \"CI.CLC..HHZ\", \"start_event_ms\": 1562383192000, \"sampling_rate\": 100.0, "
                        + "\"samples\": [12, -3, 0, 2147483647]}"));
        long after = System.currentTimeMillis();
        assertEquals(1, out.size());
        Msg m = out.get(0);
        assertTrue(m.isChunk());
        assertEquals("CI.CLC..HHZ", m.seedId);
        assertEquals(1_562_383_192_000L, m.eventMs);
        assertEquals(100.0, m.samplingRate);
        assertArrayEquals(new int[]{12, -3, 0, Integer.MAX_VALUE}, m.samples);
        assertEquals(7, m.partition, "PartitionClock partition'a göre anahtarlanır");
        assertTrue(m.arrivalWallMs >= before && m.arrivalWallMs <= after,
                "varış anı kaynakta atanır (UC4 uçtan uca gecikmesi kuyruklanmayı da kapsar)");
        assertEquals(1_562_383_192_000L + 40, m.endMs(), "4 örnek × 10 ms");
    }

    @Test
    void heartbeatOnEveryPartition() throws Exception {
        Msg h = msgs(rec("seis.waveform.chunks", 11, null, "{\"type\": \"heartbeat\", \"event_ms\": 1562383200000}")).get(0);
        assertFalse(h.isChunk(), "heartbeat sinyale girmez");
        assertEquals(1_562_383_200_000L, h.eventMs);
        assertEquals(11, h.partition);
    }

    @Test
    void catalogPublicationSlotTickAndHeartbeat() throws Exception {
        CatalogMsg p = cat("{\"type\": \"publication\", \"event_id\": \"38457511\", \"version\": 2, "
                + "\"available_at_ms\": 1562384100000, \"origin_ms\": 1562383193040, \"lat\": 35.7695, "
                + "\"lon\": -117.5993, \"depth_km\": 8.0, \"magnitude\": 7.1, \"mag_type\": \"w\"}");
        assertTrue(p.isPublication());
        assertEquals("38457511", p.eventId);
        assertEquals(2, p.version);
        assertEquals(1_562_384_100_000L, p.timeMs, "zaman = available_at (spec §3.2: Kafka timestamp'i)");
        assertEquals(1_562_383_193_040L, p.originMs);
        assertEquals(35.7695, p.lat);
        assertEquals(-117.5993, p.lon);
        assertEquals(8.0, p.depthKm);
        assertEquals(7.1, p.magnitude);
        assertEquals("w", p.magType);

        assertNull(cat("{\"type\": \"publication\", \"event_id\": \"e\", \"version\": 1, \"available_at_ms\": 1, "
                + "\"origin_ms\": 0, \"lat\": 0, \"lon\": 0, \"depth_km\": 0, \"magnitude\": 1, \"mag_type\": null}").magType);

        CatalogMsg t = cat("{\"type\": \"slot_tick\", \"slot_ms\": 1562392800000}");
        assertEquals(CatalogMsg.SLOT_TICK, t.type);
        assertEquals(1_562_392_800_000L, t.timeMs);
        assertFalse(t.isPublication());

        CatalogMsg h = cat("{\"type\": \"heartbeat\", \"event_ms\": 1562383260000}");
        assertEquals(CatalogMsg.HEARTBEAT, h.type);
        assertEquals(1_562_383_260_000L, h.timeMs);
    }

    @Test
    void unknownCatalogMessageFailsLoudly() {
        assertThrows(IOException.class, () -> cat("{\"type\": \"retraction\", \"event_id\": \"x\"}"));
    }
}
