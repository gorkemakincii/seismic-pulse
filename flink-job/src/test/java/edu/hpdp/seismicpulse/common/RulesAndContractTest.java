package edu.hpdp.seismicpulse.common;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RulesAndContractTest {
    @Test
    void rulesV1HoldTheSpecThresholds() {
        Rules r = Rules.load("v1");
        assertEquals(4.0, r.d("uc1.on"));
        assertEquals(1.5, r.d("uc1.off"));
        assertEquals(30.0, r.d("uc1.warmup_s"));
        assertEquals(15.0, r.d("uc2.assoc_window_s"));
        assertEquals(150.0, r.d("uc2.assoc_radius_km"));
        assertEquals(4.0, r.d("uc4.alert_min_mag"));
        assertEquals(64, r.sha256.length());
        assertThrows(IllegalArgumentException.class, () -> r.d("uc1.yok"));
        assertThrows(IllegalArgumentException.class, () -> Rules.load("v99"));
    }

    @Test
    void parquetTwinKeepsContractColumnsAndAddsTimestamps() {
        for (String t : Contract.AVRO_TABLES) {
            Schema avro = Contract.avro(t), pq = Contract.parquet(t);
            for (Schema.Field f : avro.getFields()) {
                assertEquals(f.schema(), pq.getField(f.name()).schema(), t + "." + f.name());
            }
        }
        Schema pq = Contract.parquet(Contract.PREDICTIONS);
        assertNotNull(pq.getField("event_ts"));
        assertNotNull(pq.getField("emitted_wall_ts"));
        assertNotNull(pq.getField("ready_wall_ts"));
        assertEquals("timestamp-millis", pq.getField("event_ts").schema().getLogicalType().getName());
        assertTrue(pq.getField("ready_wall_ts").schema().isNullable());
        assertNotNull(Contract.parquet(Contract.TRIGGERS).getField("trigger_event_ts"));
        assertNotNull(Contract.parquet(Contract.CANDIDATES).getField("first_trigger_event_ts"));
        assertNotNull(Contract.parquet(Contract.STATION_HEALTH).getField("minute_event_ts"));
        assertNull(Contract.parquet(Contract.STATION_HEALTH).getField("mean_delay_ts"), "süre, zaman değil");
    }

    @Test
    void regionProfilesSlotStartIsBigintInAvroAndTimestampInParquet() {
        Schema avro = Contract.avro(Contract.REGION_PROFILES), pq = Contract.parquet(Contract.REGION_PROFILES);
        assertEquals(Schema.Type.LONG, avro.getField("slot_start").schema().getType());
        assertNull(avro.getField("slot_start").schema().getLogicalType());
        assertEquals("timestamp-millis", pq.getField("slot_start").schema().getLogicalType().getName());
        assertNull(pq.getField("slot_start_ts"));
    }

    @Test
    void toParquetCopiesValuesIntoTimestampTwins() {
        GenericData.Record r = Contract.record(Contract.PREDICTIONS);
        r.put("run_id", "r"); r.put("entity_id", "c1"); r.put("features", Map.of("x", 1.0)); r.put("prediction", 4.2);
        r.put("is_warmup", false); r.put("event_ms", 1562383200000L); r.put("emitted_wall_ms", 5L);
        GenericRecord p = Contract.toParquet(r, Contract.parquet(Contract.PREDICTIONS));
        assertEquals(1562383200000L, p.get("event_ts"));
        assertEquals(5L, p.get("emitted_wall_ts"));
        assertNull(p.get("ready_wall_ts"));
        assertEquals(4.2, p.get("prediction"));
    }

    @Test
    void runConfigValidates() {
        RunConfig c = RunConfig.parse(new String[]{"--mode", "bounded", "--run-id", "dev-1", "--uc", "2,1",
                "--start", "2019-07-06T00:00:00Z", "--out", "file:///tmp/x"});
        assertEquals("1,2", c.ucsString());
        assertEquals(1562371200000L, c.startMs);
        assertEquals("file:///tmp/x/bounded/triggers_avro", c.tableDir(Contract.TRIGGERS));
        assertThrows(IllegalArgumentException.class, () -> RunConfig.parse(new String[]{"--mode", "live"}));
        assertThrows(IllegalArgumentException.class, () -> RunConfig.parse(new String[]{"--run-id", "a b"}));
        assertThrows(IllegalArgumentException.class, () -> RunConfig.parse(new String[]{"--run-id", "a", "--uc", "5"}));
        assertEquals(List.of(), List.copyOf(RunConfig.parse(new String[]{"--run-id", "a"}).ucs));
    }
}
