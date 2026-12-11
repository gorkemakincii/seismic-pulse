package edu.hpdp.seismicpulse.uc3;

import edu.hpdp.seismicpulse.common.Contract;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.ml.LabelEvent;
import edu.hpdp.seismicpulse.ml.PredictionEvent;
import edu.hpdp.seismicpulse.uc2.CatalogMsg;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Queue;
import java.util.Random;
import java.util.function.IntPredicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deney 4'ün otomatik karşılığı (UC3): operatörün durumu (hücre başına son-sürüm haritası, bekleyen etiketler)
 * checkpoint'ten geri yüklenince profiller, forecast_m3_7d v1 tahminleri ve etiketler kesintisiz koşuyla aynı.
 * Girdi sentetik katalog: warm-up'tan itibaren 6 saatlik slot tick'leri, Ridgecrest ağırlıklı yayınlar ve revizyonlar
 * (büyüklük ve hücre değiştiren).
 */
class Uc3RestoreTest {
    static final long H = 3_600_000L, DAY = 24 * H;
    static final KeySelector<CatalogMsg, Integer> KEY = m -> 0;

    static List<CatalogMsg> catalog(long seed) {
        Random r = new Random(seed);
        long from = Instant.parse("2019-06-04T00:00:00Z").toEpochMilli(), to = Instant.parse("2019-08-05T00:00:00Z").toEpochMilli();
        List<CatalogMsg> out = new ArrayList<>();
        for (long t = from; t <= to; t += 6 * H) {
            CatalogMsg m = new CatalogMsg();
            m.type = CatalogMsg.SLOT_TICK;
            m.timeMs = t;
            out.add(m);
        }
        for (int k = 0; k < 450; k++) {
            long origin = from - 40 * DAY + (long) (r.nextDouble() * (to - from + 35 * DAY));
            boolean ridgecrest = r.nextDouble() < 0.7;
            double lat = ridgecrest ? 35.5 + r.nextDouble() * 0.6 : 32.2 + r.nextDouble() * 4.6;
            double lon = ridgecrest ? -117.9 + r.nextDouble() * 0.7 : -120.8 + r.nextDouble() * 6.6;
            double mag = Math.min(6.5, 1.0 - Math.log(1 - r.nextDouble()) * 0.9);
            long avail = origin + 5 * 60_000L + r.nextInt(55 * 60_000);
            out.add(CatalogMsg.publication("e" + k, 1, avail, origin, lat, lon, mag));
            if (r.nextDouble() < 0.3) {   // revizyon: büyüklük (M2.9 → M3.1 türü) ve bazen hücre değişir
                long a2 = avail + H + (long) (r.nextDouble() * 6 * DAY);
                out.add(CatalogMsg.publication("e" + k, 2, a2, origin, lat + (r.nextDouble() - 0.5) * 0.8,
                        lon + (r.nextDouble() - 0.5) * 0.8, Math.max(0.5, mag + (r.nextDouble() - 0.5) * 0.8)));
            }
        }
        out.sort(Comparator.comparingLong(m -> m.timeMs));   // topic sırası = available_at
        return out;
    }

    static KeyedOneInputStreamOperatorTestHarness<Integer, CatalogMsg, GenericRecord> harness() throws Exception {
        var h = new KeyedOneInputStreamOperatorTestHarness<>(new KeyedProcessOperator<>(
                new Uc3Operator(Uc3Params.of(Rules.load("v1"), null), "r", "v1")), KEY, Types.INT);
        h.setup(Contract.typeInfo(Contract.REGION_PROFILES).createSerializer(new SerializerConfigImpl()));
        return h;
    }

    static <X> void drain(Queue<X> q, java.util.function.Consumer<X> to) {
        if (q == null) return;
        for (X x; (x = q.poll()) != null; ) to.accept(x);
    }

    static void collect(KeyedOneInputStreamOperatorTestHarness<Integer, CatalogMsg, GenericRecord> h, List<String> out) {
        drain(h.getOutput(), o -> {
            if (o instanceof StreamRecord<?> r) out.add("R " + r.getValue());
        });
        drain(h.getSideOutput(Uc3Operator.PREDICTIONS), r -> {
            PredictionEvent p = r.getValue();   // duvar saati alanları hariç
            out.add("F " + p.entityId + " " + p.eventMs + " " + p.prediction + " " + p.baseline + " " + p.warmup + " " + p.features);
        });
        drain(h.getSideOutput(Uc3Operator.LABELS), r -> {
            LabelEvent l = r.getValue();
            out.add("L " + l.entityId + " " + l.eventMs + " " + (long) l.label + " v" + l.labelVersion + "@" + l.decidedEventMs);
        });
    }

    static List<String> run(List<CatalogMsg> in, IntPredicate restoreAfter) throws Exception {
        List<String> out = new ArrayList<>();
        var h = harness();
        h.open();
        int restores = 0;
        for (int i = 0; i < in.size(); i++) {
            h.processElement(new StreamRecord<>(in.get(i), in.get(i).timeMs));
            collect(h, out);
            if (restoreAfter.test(i)) {
                OperatorSubtaskState s = h.snapshot(i, in.get(i).timeMs);
                h.close();
                h = harness();
                h.initializeState(s);
                h.open();
                restores++;
            }
        }
        h.close();
        if (restoreAfter.test(1)) assertTrue(restores > 0);
        return out;   // tek anahtar, girdi sırası: çıktı sırası da aynı olmalı
    }

    @Test
    void restoreFromSnapshotGivesTheUninterruptedOutput() throws Exception {
        for (long seed = 1; seed <= 2; seed++) {
            List<CatalogMsg> in = catalog(seed);
            List<String> plain = run(in, i -> false);
            long rows = plain.stream().filter(x -> x.startsWith("R ")).count();
            assertEquals(140L * in.stream().filter(m -> CatalogMsg.SLOT_TICK.equals(m.type)).count(), rows,
                    "her slotta 140 hücre, sessizler dahil");
            assertTrue(plain.stream().anyMatch(x -> x.startsWith("F ")), "tahmin");
            assertTrue(plain.stream().anyMatch(x -> x.startsWith("L ") && x.contains(" 1 v1")), "pozitif etiket");
            assertTrue(plain.stream().anyMatch(x -> x.startsWith("L ") && x.contains(" 0 v1")), "negatif etiket");
            assertEquals(plain, run(in, i -> i % 97 == 0), "seyrek geri yükleme, seed " + seed);
            assertEquals(plain, run(in, i -> i >= 300 && i < 400), "her mesajdan sonra geri yükleme, seed " + seed);
        }
    }
}
