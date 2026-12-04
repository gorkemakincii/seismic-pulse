package edu.hpdp.seismicpulse.uc1;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import edu.hpdp.seismicpulse.common.HeartbeatWatermarks;
import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.common.Stations;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Spec §4 UC1 kabul kontrolü: 5 sıralama fixture'ı × L = 1 s / 5 s = 10 vaka, kursun
 * fixtures/ordering_expected.json'ına birebir (trigger'lar, tekrarlar, geç chunk'lar, sıfırlamalar).
 * Her vaka iki kez koşar: saf mantık ({@link Uc1}) ve Flink operatörü ({@link Uc1Operator}, MiniCluster).
 */
class OrderingFixturesTest {
    static final Path FIX = Path.of(System.getProperty("assets.dir", "../course-assets-v1/course-assets-v1"), "fixtures");
    static final ObjectMapper JSON = new ObjectMapper();
    static final Stations STATIONS = Stations.load();

    static List<Msg> load(String name) throws IOException {
        List<Msg> out = new ArrayList<>();
        for (String line : Files.readAllLines(FIX.resolve("ordering_" + name + ".jsonl"))) {
            if (!line.isBlank()) {
                Msg m = Msg.parse(line.getBytes());
                m.partition = 0;
                out.add(m);
            }
        }
        return out;
    }

    record Result(List<String> triggers, long duplicates, long tooLate, long resets) {}

    static Result pure(List<Msg> msgs, Uc1Params p) {
        List<String> trig = new ArrayList<>();
        long[] dupLate = new long[2];
        Uc1.Out out = new Uc1.Out() {
            public void trigger(String s, String kind, long t, double r) { trig.add(kind + "@" + t); }
            public void health(String s, long m, long c, long d, long l, double g, long md) {}
            public void tooLate(Msg c) { dupLate[1]++; }
            public void duplicate(Msg c) { dupLate[0]++; }
        };
        Map<String, StationState> st = new HashMap<>();
        long wm = -1;
        for (Msg m : msgs) wm = Uc1.onMessage(m, wm, st, s -> STATIONS.get(s).sensitivity(), p, out);
        Uc1.flush(st, s -> STATIONS.get(s).sensitivity(), p, out);
        long resets = st.values().stream().mapToLong(s -> s.resets).sum();
        return new Result(trig, dupLate[0], dupLate[1], resets);
    }

    static Result flink(List<Msg> msgs, Uc1Params p) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<Msg> in = env.fromData(msgs)
                .assignTimestampsAndWatermarks(HeartbeatWatermarks.strategy(p.latenessMs() + p.maxChunkMs(), 0));
        var trig = in.keyBy(m -> m.partition).process(new Uc1Operator(p, "fixture"));
        DataStream<String> all = trig.map(t -> "T," + t.kind + "@" + t.timeMs)
                .union(trig.getSideOutput(Uc1Operator.HEALTH).map(OrderingFixturesTest::healthKey));
        List<String> rows = new ArrayList<>();
        all.executeAndCollect("fixture").forEachRemaining(rows::add);
        List<String> t = rows.stream().filter(r -> r.startsWith("T,")).map(r -> r.substring(2)).toList();
        long dup = 0, late = 0;
        for (String r : rows) {
            if (r.startsWith("H,")) {
                String[] f = r.split(",");
                dup += Long.parseLong(f[1]);
                late += Long.parseLong(f[2]);
            }
        }
        return new Result(t, dup, late, -1);
    }

    static String healthKey(GenericRecord r) {
        return "H," + r.get("duplicates") + "," + r.get("chunks_too_late");
    }

    @TestFactory
    Stream<DynamicTest> tenOrderingCases() throws IOException {
        JsonNode expected = JSON.readTree(FIX.resolve("ordering_expected.json").toFile()).get("cases");
        Rules rules = Rules.load("v1");
        List<DynamicTest> tests = new ArrayList<>();
        expected.fieldNames().forEachRemaining(name -> {
            for (long L : new long[]{1000, 5000}) {
                JsonNode e = expected.get(name).get("L=" + L / 1000 + "s");
                List<String> trig = new ArrayList<>();
                e.get("triggers").forEach(t -> trig.add(t.get("kind").asText() + "@" + t.get("time_ms").asLong()));
                Result want = new Result(trig, e.get("duplicates").asLong(), e.get("too_late").asLong(),
                        e.get("resets").asLong());
                tests.add(DynamicTest.dynamicTest(name + " L=" + L / 1000 + "s", () -> {
                    Uc1Params p = Uc1Params.of(rules, L);
                    List<Msg> msgs = load(name);
                    assertEquals(want, pure(msgs, p), "saf mantık");
                    Result f = flink(msgs, p);
                    assertEquals(new Result(want.triggers(), want.duplicates(), want.tooLate(), -1), f, "Flink operatörü");
                }));
            }
        });
        assertEquals(10, tests.size());
        return tests.stream();
    }
}
