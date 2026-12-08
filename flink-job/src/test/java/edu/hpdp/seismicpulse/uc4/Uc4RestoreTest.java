package edu.hpdp.seismicpulse.uc4;

import edu.hpdp.seismicpulse.common.Contract;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.ml.PredictionEvent;
import edu.hpdp.seismicpulse.uc1.PwaveFeature;
import edu.hpdp.seismicpulse.uc2.PreliminaryEvent;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Queue;
import java.util.Random;
import java.util.function.IntPredicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deney 4'ün otomatik karşılığı (UC4): operatörün durumu (bekleyen PRELIMINARY'ler, P özellikleri, süre timer'ları)
 * checkpoint'ten geri yüklenince uc4_features satırları ve eew_magnitude v1 tahminleri kesintisiz koşuyla aynı
 * (duvar saati alanları hariç). Girdi: sentetik adaylar; özelliklerin bir kısmı PRELIMINARY'den önce gelir, bir kısmı
 * hiç gelmez (INCOMPLETE), bir kısmı geçersiz (INVALID); adaysız trigger'ların özellikleri süre dolunca atılır.
 */
class Uc4RestoreTest {
    static final String[] SEEDS = {"CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.JRC2..HHZ", "CI.SLA..HHZ"};
    static final long T = 1_562_382_000_000L;   // 2019-07-06T03:00:00Z
    static final KeySelector<PwaveFeature, Integer> K_F = f -> 0;
    static final KeySelector<PreliminaryEvent, Integer> K_P = p -> 0;

    record In(long at, PwaveFeature feature, PreliminaryEvent prelim) {}

    static List<In> inputs(long seed) {
        Random r = new Random(seed);
        List<In> in = new ArrayList<>();
        long t = T;
        for (int k = 0; k < 60; k++) {
            t += 20_000 + r.nextInt(70_000);
            List<String> st = new ArrayList<>(List.of(SEEDS));
            Collections.shuffle(st, r);
            PreliminaryEvent p = new PreliminaryEvent();
            p.candidateId = "c" + k;
            p.firstTriggerMs = t;
            long tt = t;
            for (int j = 0; j < 3; j++) {
                if (j > 0) tt += 200 + r.nextInt(3_000);
                p.seeds.add(st.get(j));
                p.triggerMs.add(tt);
                double u = r.nextDouble();
                if (u < 0.08) continue;   // özellik hiç gelmez → INCOMPLETE
                double pd = u < 0.12 ? 0.0 : Math.pow(10, -6 + r.nextDouble() * 2.5);   // pd 0 → INVALID
                // pencere (3 s) tamamlanınca; kimi PRELIMINARY'den önce (girdi sırası farklı)
                in.add(new In(tt + 3_000 + r.nextInt(1_500), new PwaveFeature(st.get(j), tt, pd, 0.3 + r.nextDouble() * 1.5, 0, 0), null));
            }
            in.add(new In(tt + r.nextInt(4_000), null, p));
            if (r.nextDouble() < 0.3) {   // adaysız trigger'ın özelliği (süre dolunca atılır)
                long to = t + 5_000 + r.nextInt(10_000);
                in.add(new In(to + 3_000, new PwaveFeature(st.get(4), to, 1e-5, 0.8, 0, 0), null));
            }
        }
        in.sort(Comparator.comparingLong(In::at));
        return in;
    }

    static KeyedTwoInputStreamOperatorTestHarness<Integer, PwaveFeature, PreliminaryEvent, GenericRecord> harness() throws Exception {
        var h = new KeyedTwoInputStreamOperatorTestHarness<>(new KeyedCoProcessOperator<>(
                new Uc4Operator(Uc4Params.of(Rules.load("v1")), "r", "v1")), K_F, K_P, Types.INT);
        h.setup(Contract.typeInfo(Contract.UC4_FEATURES).createSerializer(new SerializerConfigImpl()));
        return h;
    }

    static <X> void drain(Queue<X> q, java.util.function.Consumer<X> to) {
        if (q == null) return;
        for (X x; (x = q.poll()) != null; ) to.accept(x);
    }

    static List<String> run(List<In> in, IntPredicate restoreAfter) throws Exception {
        List<String> out = new ArrayList<>();
        var h = harness();
        h.open();
        long wm = T;
        int i = 0, step = 0;
        while (i < in.size() || wm < Long.MAX_VALUE) {
            wm = i < in.size() ? wm + 5_000 : Long.MAX_VALUE;
            for (; i < in.size() && in.get(i).at() <= wm; i++) {
                In x = in.get(i);
                if (x.feature() != null) h.processElement1(new StreamRecord<>(x.feature(), x.at()));
                else h.processElement2(new StreamRecord<>(x.prelim(), x.at()));
            }
            h.processWatermark1(new Watermark(wm));
            h.processWatermark2(new Watermark(wm));
            drain(h.getOutput(), o -> {
                if (o instanceof StreamRecord<?> r) out.add("R " + r.getValue());
            });
            drain(h.getSideOutput(Uc4Operator.PREDICTIONS), r -> {
                PredictionEvent p = r.getValue();   // duvar saati alanları hariç
                out.add("M " + p.entityId + " " + p.eventMs + " " + p.prediction + " " + p.alerted + " " + p.features);
            });
            step++;
            if (wm < Long.MAX_VALUE && restoreAfter.test(step)) {
                OperatorSubtaskState s = h.snapshot(step, wm);
                h.close();
                h = harness();
                h.initializeState(s);
                h.open();
            }
        }
        h.close();
        Collections.sort(out);
        return out;
    }

    @Test
    void restoreFromSnapshotGivesTheUninterruptedOutput() throws Exception {
        for (long seed = 1; seed <= 3; seed++) {
            List<In> in = inputs(seed);
            List<String> plain = run(in, s -> false);
            assertEquals(60, plain.stream().filter(x -> x.startsWith("R ")).count(), "her PRELIMINARY'ye bir satır");
            for (String st : List.of("COMPLETE", "INCOMPLETE", "INVALID")) {
                assertTrue(plain.stream().anyMatch(x -> x.contains("\"status\": \"" + st + "\"")), st + ", seed " + seed);
            }
            assertTrue(plain.stream().anyMatch(x -> x.startsWith("M ") && x.contains(" true ")), "alarm");
            assertEquals(plain, run(in, s -> s % 7 == 0), "seyrek geri yükleme, seed " + seed);
            if (seed == 1) assertEquals(plain, run(in, s -> true), "her adımdan sonra geri yükleme");
        }
    }
}
