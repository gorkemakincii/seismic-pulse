package edu.hpdp.seismicpulse.common;

import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Deney 4'ün hatası: restore'dan sonra kayıt okumayan kaynağın watermark'ı geri gelmeli. */
class RestoredWatermarkTest {

    private static List<Long> watermarks(OneInputStreamOperatorTestHarness<String, String> h) {
        return h.getOutput().stream().filter(o -> o instanceof Watermark)
                .map(o -> ((Watermark) o).getTimestamp()).collect(Collectors.toList());
    }

    @Test
    void restoredWatermarkIsReEmittedWithoutNewRecords() throws Exception {
        OperatorSubtaskState snapshot;
        try (var h = new OneInputStreamOperatorTestHarness<String, String>(new RestoredWatermark<>())) {
            h.open();
            h.processElement("a", 100);
            h.processWatermark(new Watermark(100));
            h.processWatermark(new Watermark(50));      // geri giden watermark yutulur
            h.processWatermark(new Watermark(200));
            assertEquals(List.of(100L, 200L), watermarks(h));
            snapshot = h.snapshot(1, 1);
        }
        try (var h = new OneInputStreamOperatorTestHarness<String, String>(new RestoredWatermark<>())) {
            h.initializeState(snapshot);
            h.open();
            h.setProcessingTime(h.getProcessingTime() + 1);   // açılışta kurulan zamanlayıcı
            assertEquals(List.of(200L), watermarks(h), "restore'dan sonra yeni kayıt olmadan watermark 200");
            h.processWatermark(new Watermark(150));     // kaynağın yeniden başlayan düşük watermark'ı yutulur
            h.processWatermark(new Watermark(300));
            assertEquals(List.of(200L, 300L), watermarks(h));
        }
    }

    @Test
    void freshStartEmitsNothingUntilSourceDoes() throws Exception {
        try (var h = new OneInputStreamOperatorTestHarness<String, String>(new RestoredWatermark<>())) {
            h.open();
            h.setProcessingTime(h.getProcessingTime() + 1);
            assertTrue(watermarks(h).isEmpty());
        }
    }
}
