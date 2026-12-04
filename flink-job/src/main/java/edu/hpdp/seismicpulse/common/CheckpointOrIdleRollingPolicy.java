package edu.hpdp.seismicpulse.common;

import org.apache.flink.streaming.api.functions.sink.filesystem.PartFileInfo;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.CheckpointRollingPolicy;

/**
 * Bulk dosyaları her checkpoint'te ve ayrıca {@code idleMs} boyunca yeni kayıt almayınca kapatır (kapanan dosya bir
 * sonraki checkpoint'te commit edilir).
 *
 * Neden: tablolar dt=gün bölümlü. Hızlı replay'de (bounded, ya da live'ın katalog geçmişini okuması) bir checkpoint
 * aralığında yüzlerce gün geçer; yalnız checkpoint'te kapatınca her gün için bir yazıcı açık kalır. Faz 4'te ölçüldü:
 * bounded'da Parquet yazıcıları TaskManager'ı OOM'a düşürdü, live'da açık HDFS dosyaları (her biri bir blok kadar yer
 * ayırır) datanode'u "0 of 1 minReplication" hatasıyla doldurdu. Event-time sıralı akışta geçmiş bir güne bir daha
 * kayıt gelmez; o günün dosyası kısa sürede kapanır, açık yazıcı sayısı sınırlı kalır. Çıktı içeriği değişmez.
 */
public final class CheckpointOrIdleRollingPolicy<IN, B> extends CheckpointRollingPolicy<IN, B> {
    private final long idleMs;

    public CheckpointOrIdleRollingPolicy(long idleMs) {
        this.idleMs = idleMs;
    }

    @Override
    public boolean shouldRollOnEvent(PartFileInfo<B> part, IN element) {
        return false;
    }

    @Override
    public boolean shouldRollOnProcessingTime(PartFileInfo<B> part, long now) {
        return now - part.getLastUpdateTime() >= idleMs;
    }
}
