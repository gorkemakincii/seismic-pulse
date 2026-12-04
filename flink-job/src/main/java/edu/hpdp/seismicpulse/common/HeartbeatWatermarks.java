package edu.hpdp.seismicpulse.common;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

import java.time.Duration;

/**
 * Veri güdümlü (punctuated) watermark: yalnızca heartbeat geldiğinde, o ana kadar görülen
 * en büyük event zamanı − L − 1 olarak ilerler. Periyodik (wall-clock) emisyon yok.
 *
 * Neden: periyodik watermark'ta bir elemanın geldiği andaki watermark işleme hızına bağlıdır;
 * "too late" kararı ve timer sırası live (yavaş) ile bounded (azami hız) arasında farklılaşır.
 * Burada her partition'ın watermark dizisi, o partition'ın offset sırasının saf bir fonksiyonudur.
 * withIdleness yalnızca hiç veri gelmeyen partition'lar için emniyet supabıdır.
 */
public final class HeartbeatWatermarks implements WatermarkGenerator<Msg> {
    private final long latenessMs;
    private long maxTs = Long.MIN_VALUE + 1;

    public HeartbeatWatermarks(long latenessMs) {
        this.latenessMs = latenessMs;
    }

    public static WatermarkStrategy<Msg> strategy(long latenessMs, long idleMs) {
        WatermarkGeneratorSupplier<Msg> gen = ctx -> new HeartbeatWatermarks(latenessMs);
        return WatermarkStrategy.forGenerator(gen)
                .withTimestampAssigner((m, kafkaTs) -> m.eventMs)
                .withIdleness(Duration.ofMillis(idleMs));
    }

    @Override
    public void onEvent(Msg m, long ts, WatermarkOutput out) {
        maxTs = Math.max(maxTs, m.isChunk() ? m.endMs() : ts);
        if (!m.isChunk()) out.emitWatermark(new Watermark(maxTs - latenessMs - 1));
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput out) {
        // bilinçli olarak boş: watermark yalnızca veriyle ilerler
    }
}
