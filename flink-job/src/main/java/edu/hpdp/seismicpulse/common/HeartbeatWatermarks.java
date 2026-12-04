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
 * Kafka kaynağında her split (partition) kendi üretecini alır; aynı formül {@link PartitionClock}
 * içinde de uygulanır, böylece "too late" kararı partition'ın kendi saatine dayanır ve
 * diğer partition'ların okuma hızından bağımsızdır.
 *
 * Bilinen uç durum: maxTs tekrar ve geç chunk'ların bitişlerini de sayar, UC1'in partition saati saymaz. Izgara
 * dışı, örtüşen bir geç chunk watermark'ı UC1 saatinin önüne geçirebilir; kurs chunker'ı böyle chunk üretmez
 * (chunk'lar örtüşmez). Jitter'li koşularda UC2 ajandası watermark'ın --agenda-slack-ms gerisinde çalışır.
 *
 * withIdleness varsayılan olarak KAPALI (idleMs = 0). Her partition saniyede bir heartbeat
 * aldığı için gerekmez; açıldığında duvar saatine bağlıdır ve job producer'dan önce başlarsa
 * tüm split'leri idle sayıp watermark'ı ilk uyanan partition'a göre ilerletir (Faz 0 bulgusu,
 * results/spike-dev-2026-12-04). Yalnızca heartbeat'i kesilen bir partition için emniyet supabı.
 */
public final class HeartbeatWatermarks implements WatermarkGenerator<Msg> {
    private final long latenessMs;
    private long maxTs = Long.MIN_VALUE + 1;

    public HeartbeatWatermarks(long latenessMs) {
        this.latenessMs = latenessMs;
    }

    public static WatermarkStrategy<Msg> strategy(long latenessMs, long idleMs) {
        WatermarkGeneratorSupplier<Msg> gen = ctx -> new HeartbeatWatermarks(latenessMs);
        WatermarkStrategy<Msg> s = WatermarkStrategy.forGenerator(gen)
                .withTimestampAssigner((m, kafkaTs) -> m.eventMs);
        return idleMs > 0 ? s.withIdleness(Duration.ofMillis(idleMs)) : s;
    }

    /** Bir mesajın partition saatini ne kadar ilerlettiği: chunk için bitişi, heartbeat için zamanı. */
    public static long progress(Msg m) {
        return m.isChunk() ? m.endMs() : m.eventMs;
    }

    /** Partition watermark'ı: görülen en büyük zaman − L − 1. */
    public static long watermark(long maxTs, long latenessMs) {
        return maxTs - latenessMs - 1;
    }

    @Override
    public void onEvent(Msg m, long ts, WatermarkOutput out) {
        maxTs = Math.max(maxTs, progress(m));
        if (!m.isChunk()) out.emitWatermark(new Watermark(watermark(maxTs, latenessMs)));
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput out) {
        // bilinçli olarak boş: watermark yalnızca veriyle ilerler
    }
}
