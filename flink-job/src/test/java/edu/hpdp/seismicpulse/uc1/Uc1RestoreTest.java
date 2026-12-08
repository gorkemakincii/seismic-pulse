package edu.hpdp.seismicpulse.uc1;

import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.Rules;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.function.IntPredicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deney 4'ün otomatik karşılığı (UC1): bölüm saati, istasyon başına STA/LTA ve filtre durumu, sıralama tamponu ve açık
 * P pencereleri checkpoint'ten geri yüklenince trigger'lar, station health, geç chunk'lar ve P özellikleri kesintisiz
 * koşuyla aynı (duvar saati alanları hariç). Girdi kursun 5 sıralama fixture'ı × L = 1 s / 5 s.
 */
class Uc1RestoreTest {
    static final KeySelector<Msg, Integer> KEY = m -> m.partition;

    static KeyedOneInputStreamOperatorTestHarness<Integer, Msg, TriggerEvent> harness(Uc1Params p) throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(new KeyedProcessOperator<>(new Uc1Operator(p, "r")), KEY, Types.INT);
    }

    static <X> void drain(Queue<X> q, java.util.function.Consumer<X> to) {
        if (q == null) return;
        for (X x; (x = q.poll()) != null; ) to.accept(x);
    }

    static void collect(KeyedOneInputStreamOperatorTestHarness<Integer, Msg, TriggerEvent> h, List<String> out) {
        drain(h.getOutput(), o -> {
            if (o instanceof StreamRecord<?> r) {
                TriggerEvent t = (TriggerEvent) r.getValue();
                out.add("T " + t.seedId + " " + t.kind + "@" + t.timeMs + " " + t.peakRatio);
            }
        });
        drain(h.getSideOutput(Uc1Operator.HEALTH), r -> out.add("H " + r.getValue()));
        drain(h.getSideOutput(Uc1Operator.TOO_LATE), r -> out.add("X " + r.getValue().seedId + " " + r.getValue().eventMs));
        drain(h.getSideOutput(Uc1Operator.PWAVE), r -> {
            PwaveFeature f = r.getValue();
            out.add("P " + f.seedId + " " + f.triggerMs + " " + f.pd + " " + f.tauc);
        });
    }

    static List<String> run(List<Msg> in, Uc1Params p, IntPredicate restoreAfter) throws Exception {
        List<String> out = new ArrayList<>();
        var h = harness(p);
        h.open();
        for (int i = 0; i < in.size(); i++) {
            h.processElement(new StreamRecord<>(in.get(i), in.get(i).eventMs));
            collect(h, out);
            if (restoreAfter.test(i)) {
                OperatorSubtaskState s = h.snapshot(i, i);
                h.close();
                h = harness(p);
                h.initializeState(s);
                h.open();
            }
        }
        h.processWatermark(new Watermark(Long.MAX_VALUE));   // bounded girdinin sonu: tampon boşalır
        collect(h, out);
        h.close();
        return out;   // tek bölüm, girdi sırası: çıktı sırası da aynı olmalı
    }

    @Test
    void restoreFromSnapshotGivesTheUninterruptedOutput() throws Exception {
        Rules rules = Rules.load("v1");
        int triggers = 0;
        for (String name : List.of("in_order", "reversed", "duplicated", "jittered_5s", "gapped_6s")) {
            List<Msg> in = OrderingFixturesTest.load(name);
            for (long L : new long[]{1000, 5000}) {
                Uc1Params p = Uc1Params.of(rules, L);
                List<String> plain = run(in, p, i -> false);
                triggers += (int) plain.stream().filter(x -> x.startsWith("T ")).count();
                assertTrue(plain.stream().anyMatch(x -> x.startsWith("H ")), name);
                assertEquals(plain, run(in, p, i -> i % 13 == 0), name + " L=" + L + ", seyrek geri yükleme");
                if (L == 1000) assertEquals(plain, run(in, p, i -> true), name + ", her chunk'tan sonra geri yükleme");
            }
        }
        assertTrue(triggers > 0, "fixture'lar trigger üretmeli");
    }
}
