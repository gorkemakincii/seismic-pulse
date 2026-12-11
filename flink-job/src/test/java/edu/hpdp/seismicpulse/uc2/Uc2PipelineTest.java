package edu.hpdp.seismicpulse.uc2;

import edu.hpdp.seismicpulse.Pipeline;
import edu.hpdp.seismicpulse.common.RunConfig;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.uc1.TriggerEvent;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static edu.hpdp.seismicpulse.uc2.Uc2EngineTest.ST;
import static edu.hpdp.seismicpulse.uc2.Uc2EngineTest.T;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * UC2'nin Flink katmanı: {@link Pipeline#uc2}'nin gerçek bağlantısı ({@link Uc2Associator} → CLOSED yan çıktısı →
 * {@link Uc2Operator}, katalog ikinci girdi; PRELIMINARY ve etiket yan çıktıları) yerel MiniCluster'da,
 * checkpoint açık, olay başına watermark'la koşar. candidates satırları, PRELIMINARY'ler ve UC4 etiketleri tek
 * motorun ({@link Uc2Engine}, BOTH) aynı girdiyle verdiğiyle birebir aynı olmalı; geç girdi sayacı 0.
 * Senaryolar {@link Uc2SplitTest}'inkiler (yayınlar, revizyonlar, geç katalog → UNMATCHED → MATCHED).
 */
class Uc2PipelineTest {
    static final String OUT = Path.of("target/uc2-pipeline-test").toAbsolutePath().toUri().toString().replaceAll("/$", "");

    /** Kaynak her kayıttan sonra watermark (t − 1) yayar: operatörler zamanı adım adım görür (live'daki gibi). */
    static <X> WatermarkStrategy<X> perEvent(SerializableTimestampAssigner<X> ts) {
        return WatermarkStrategy.<X>forGenerator(ctx -> new WatermarkGenerator<X>() {
            @Override
            public void onEvent(X e, long t, WatermarkOutput out) {
                out.emitWatermark(new Watermark(t - 1));
            }

            @Override
            public void onPeriodicEmit(WatermarkOutput out) {}
        }).withTimestampAssigner(ts);
    }

    static String row(Object id, Object state, Object t, Object first, List<?> stations, Object evId, Object evVersion) {
        return "C " + id + " " + state + "@" + t + " first " + first + " "
                + stations.stream().map(Object::toString).collect(Collectors.joining(","))
                + (evId == null ? "" : " " + evId + "/" + evVersion);
    }

    static String row(GenericRecord r) {
        return row(r.get("candidate_id"), r.get("state"), r.get("state_event_ms"), r.get("first_trigger_event_ms"),
                (List<?>) r.get("stations"), r.get("catalog_event_id"), r.get("catalog_version"));
    }

    static String prelim(Object id, long first, List<?> seeds, List<?> times) {
        return "P " + id + " " + first + " " + seeds + " " + times;
    }

    static String label(Object id, long eventMs, double mag, int v, long decided, String source) {
        return "L " + id + " " + eventMs + " " + mag + " v" + v + "@" + decided + " " + source;
    }

    static String label(edu.hpdp.seismicpulse.ml.LabelEvent l) {
        return label(l.entityId, l.eventMs, l.label, l.labelVersion, l.decidedEventMs, l.source) + " " + l.status();
    }

    /** Tek motor (BOTH), 30 s'lik watermark adımlarıyla (Uc2SplitTest'teki gibi). */
    static List<String> reference(List<Uc2SplitTest.In> in, Uc2Params p) {
        List<String> out = new ArrayList<>();
        Uc2Engine both = new Uc2Engine();
        Uc2Engine.Out o = new Uc2Engine.Out() {
            public void candidate(Uc2Engine.Candidate c, String s, long t, Uc2Engine.Event m) {
                out.add(row(c.id, s, t, c.firstMs, c.stations, m == null ? null : m.id, m == null ? null : m.version));
            }

            public void preliminary(Uc2Engine.Candidate c, long t) {
                out.add(prelim(c.id, c.firstMs, c.stations.subList(0, 3), c.triggerMs.subList(0, 3)));
            }

            public void label(Uc2Engine.Candidate c, Uc2Engine.Event e, int v, long t) {
                out.add(Uc2PipelineTest.label(c.id, c.firstMs, e.magnitude, v, t, e.id + "/" + e.version) + " DECIDED");
            }

            public void labelRetracted(Uc2Engine.Candidate c, int v, long t) {
                out.add(Uc2PipelineTest.label(c.id, c.firstMs, Double.NaN, v, t, null) + " RETRACTED");
            }
        };
        long wm = T;
        int i = 0;
        while (i < in.size() || wm < Long.MAX_VALUE) {
            wm = i < in.size() ? wm + 30_000 : Long.MAX_VALUE;
            for (; i < in.size() && in.get(i).time() <= wm; i++) {
                if (in.get(i).trig() != null) both.addTrigger(in.get(i).trig());
                else both.addPublication(in.get(i).pub());
            }
            both.advance(wm, ST, p, o);
        }
        Collections.sort(out);
        return out;
    }

    static List<String> flink(List<Uc2SplitTest.In> in, String runId, String... extra) throws Exception {
        List<String> args = new ArrayList<>(List.of("--mode", "bounded", "--run-id", runId, "--out", OUT,
                "--code-commit", "test"));
        args.addAll(List.of(extra));
        RunConfig cfg = RunConfig.parse(args.toArray(new String[0]));
        Rules rules = Rules.load("v1");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(200);   // durum yolunda checkpoint'ler de alınır
        List<TriggerEvent> trig = in.stream().map(Uc2SplitTest.In::trig).filter(x -> x != null).toList();
        List<CatalogMsg> pubs = in.stream().map(Uc2SplitTest.In::pub).filter(x -> x != null).toList();
        DataStream<TriggerEvent> triggers = env.fromData(trig, TypeInformation.of(TriggerEvent.class))
                .assignTimestampsAndWatermarks(perEvent((t, ts) -> t.timeMs));
        DataStream<CatalogMsg> catalog = env.fromData(pubs, TypeInformation.of(CatalogMsg.class))
                .assignTimestampsAndWatermarks(perEvent((m, ts) -> m.timeMs));
        Pipeline.Uc2Streams s = Pipeline.uc2(triggers, catalog, cfg, rules);
        DataStream<String> all = s.rows().map(Uc2PipelineTest::row).returns(Types.STRING)
                .union(s.preliminary().map(p -> prelim(p.candidateId, p.firstTriggerMs, p.seeds, p.triggerMs)).returns(Types.STRING),
                        s.labels().map(Uc2PipelineTest::label).returns(Types.STRING));
        List<String> got = new ArrayList<>();
        try (CloseableIterator<String> it = all.collectAsync()) {
            JobClient job = env.executeAsync("uc2-pipeline-" + runId);
            it.forEachRemaining(got::add);
            JobExecutionResult r = job.getJobExecutionResult().get();
            Object late = r.getAccumulatorResult(Uc2Operator.LATE_ACCUMULATOR);
            assertEquals(0L, late == null ? 0L : ((Number) late).longValue(), "watermark'ı geçtikten sonra gelen girdi");
        }
        Collections.sort(got);
        return got;
    }

    @Test
    void flinkOperatorsEqualTheSingleEngine() throws Exception {
        Rules rules = Rules.load("v1");
        Set<String> seen = new TreeSet<>();
        for (long seed = 1; seed <= 3; seed++) {
            List<Uc2SplitTest.In> in = Uc2SplitTest.scenario(seed);
            // kural dosyasındaki pay (10 s) ve kanonik girdideki 0 (--agenda-slack-ms 0)
            List<String> ref = reference(in, Uc2Params.of(rules).withAgendaSlackMs(null));
            assertEquals(ref, flink(in, "uc2p-" + seed), "seed " + seed + ", pay 10 s");
            List<String> ref0 = reference(in, Uc2Params.of(rules).withAgendaSlackMs(0L));
            assertEquals(ref0, flink(in, "uc2p0-" + seed, "--agenda-slack-ms", "0"), "seed " + seed + ", pay 0");
            for (String x : ref) {
                for (String st : List.of("PRELIMINARY", "CONFIRMED", "DISCARDED", "PENDING_VALIDATION", "MATCHED",
                        "UNMATCHED", "REVISED")) if (x.contains(" " + st + "@")) seen.add(st);
                if (x.startsWith("P ")) seen.add("P");
                if (x.startsWith("L ")) seen.add(x.contains(" v1@") ? "L1" : "L2+");
                if (x.endsWith(" RETRACTED")) seen.add("retracted");
            }
        }
        assertTrue(seen.containsAll(List.of("PRELIMINARY", "CONFIRMED", "DISCARDED", "PENDING_VALIDATION", "MATCHED",
                "UNMATCHED", "REVISED", "P", "L1", "L2+", "retracted")), "senaryolar bütün durumları kapsamalı: " + seen);
    }
}
