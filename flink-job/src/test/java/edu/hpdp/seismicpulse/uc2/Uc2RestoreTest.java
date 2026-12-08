package edu.hpdp.seismicpulse.uc2;

import edu.hpdp.seismicpulse.common.Contract;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.ml.LabelEvent;
import edu.hpdp.seismicpulse.uc1.TriggerEvent;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.function.IntPredicate;

import static edu.hpdp.seismicpulse.uc2.Uc2EngineTest.T;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deney 4'ün otomatik karşılığı (UC2): iki operatörün durumu (motor + event-time timer'ları) checkpoint'ten geri
 * yüklenince çıktı kesintisiz koşuyla birebir aynı — kayıp, tekrar ya da farklı karar yok. Snapshot gerçek durum
 * serileştirmesinden geçer (yeni operatör örneği, initializeState). Senaryolar {@link Uc2SplitTest}'inkiler.
 */
class Uc2RestoreTest {
    static final KeySelector<TriggerEvent, Integer> K_TRIG = t -> 0;
    static final KeySelector<Uc2Engine.Candidate, Integer> K_CAND = c -> 0;
    static final KeySelector<CatalogMsg, Integer> K_CAT = m -> 0;

    /** Çıktı kopyası kursun Avro şemasıyla (varsayılan Kryo GenericRecord'u kopyalayamaz); Flink'te de bu tip. */
    static org.apache.flink.api.common.typeutils.TypeSerializer<GenericRecord> rows(String table) {
        return Contract.typeInfo(table).createSerializer(new SerializerConfigImpl());
    }

    static KeyedOneInputStreamOperatorTestHarness<Integer, TriggerEvent, GenericRecord> assoc(Uc2Params p) throws Exception {
        var h = new KeyedOneInputStreamOperatorTestHarness<>(new KeyedProcessOperator<>(new Uc2Associator(p, "r")), K_TRIG, Types.INT);
        h.setup(rows(Contract.CANDIDATES));
        return h;
    }

    static KeyedTwoInputStreamOperatorTestHarness<Integer, Uc2Engine.Candidate, CatalogMsg, GenericRecord> match(Uc2Params p)
            throws Exception {
        var h = new KeyedTwoInputStreamOperatorTestHarness<>(new KeyedCoProcessOperator<>(new Uc2Operator(p, "r")),
                K_CAND, K_CAT, Types.INT);
        h.setup(rows(Contract.CANDIDATES));
        return h;
    }

    static <X> void drain(Queue<X> q, java.util.function.Consumer<X> to) {
        if (q == null) return;
        for (X x; (x = q.poll()) != null; ) to.accept(x);
    }

    /** 30 s'lik watermark adımları; {@code restore} doğru olan adımdan sonra iki operatör snapshot'tan yeniden kurulur. */
    static List<String> run(List<Uc2SplitTest.In> in, Uc2Params p, IntPredicate restore) throws Exception {
        List<String> out = new ArrayList<>();
        var a = assoc(p);
        var m = match(p);
        a.open();
        m.open();
        long wm = T;
        int i = 0, step = 0, restores = 0;
        while (i < in.size() || wm < Long.MAX_VALUE) {
            wm = i < in.size() ? wm + 30_000 : Long.MAX_VALUE;
            for (; i < in.size() && in.get(i).time() <= wm; i++) {
                Uc2SplitTest.In x = in.get(i);
                if (x.trig() != null) a.processElement(new StreamRecord<>(x.trig(), x.trig().timeMs));
                else m.processElement2(new StreamRecord<>(x.pub(), x.pub().timeMs));
            }
            a.processWatermark(new Watermark(wm));
            var closed = a.getSideOutput(Uc2Associator.CLOSED);
            var mm = m;
            drain(closed, r -> {
                try {
                    mm.processElement1(r);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            m.processWatermark1(new Watermark(wm));
            m.processWatermark2(new Watermark(wm));
            collect(a.getOutput(), out);
            collect(m.getOutput(), out);
            drain(a.getSideOutput(Uc2Associator.PRELIMINARY), r -> {
                PreliminaryEvent e = r.getValue();
                out.add(Uc2PipelineTest.prelim(e.candidateId, e.firstTriggerMs, e.seeds, e.triggerMs));
            });
            drain(m.getSideOutput(Uc2Operator.LABELS), r -> {
                LabelEvent l = r.getValue();
                out.add(Uc2PipelineTest.label(l.entityId, l.eventMs, l.label, l.labelVersion, l.decidedEventMs, l.source));
            });
            step++;
            if (wm < Long.MAX_VALUE && restore.test(step)) {
                OperatorSubtaskState sa = a.snapshot(step, wm), sm = m.snapshot(step, wm);
                a.close();
                m.close();
                a = assoc(p);
                a.initializeState(sa);
                a.open();
                m = match(p);
                m.initializeState(sm);
                m.open();
                restores++;
            }
        }
        a.close();
        m.close();
        if (restore.test(1)) assertTrue(restores > 10, "geri yükleme sayısı " + restores);
        Collections.sort(out);
        return out;
    }

    @SuppressWarnings("unchecked")
    static void collect(Queue<Object> q, List<String> out) {
        drain(q, o -> {
            if (o instanceof StreamRecord<?> r) out.add(Uc2PipelineTest.row((GenericRecord) r.getValue()));
        });
    }

    @Test
    void restoreFromSnapshotGivesTheUninterruptedOutput() throws Exception {
        Uc2Params p = Uc2Params.of(Rules.load("v1"));
        for (long seed = 1; seed <= 4; seed++) {
            List<Uc2SplitTest.In> in = Uc2SplitTest.scenario(seed);
            List<String> plain = run(in, p, s -> false);
            assertEquals(Uc2PipelineTest.reference(in, p), plain, "harness = tek motor, seed " + seed);
            assertEquals(plain, run(in, p, s -> s % 37 == 0), "her 37 adımda bir geri yükleme, seed " + seed);
            if (seed == 1) assertEquals(plain, run(in, p, s -> s <= 300), "yoğun kısımda her adımda geri yükleme");
        }
    }
}
