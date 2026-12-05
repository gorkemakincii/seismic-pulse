package edu.hpdp.seismicpulse.common;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.util.List;

/**
 * Kaynağın arkasında (paralellik 1) son iletilen watermark'ı checkpoint'e yazar ve restore'dan sonra hemen yeniden yayar.
 *
 * <p>Neden (deney 4): Flink watermark'ları checkpoint'lenmez; restore edilen bir kaynak, yeni kayıt okuyana kadar
 * watermark üretmez (MIN). Kanonik katalog topic'i 2020-01-15'e kadar baştan yazılıdır: live job onu ilk dakikalarda
 * sonuna kadar okur, restore'dan sonra okuyacak kaydı kalmaz → katalog girdisinin watermark'ı MIN kalır, iki girdinin
 * minimumunu kullanan UC2 (ve UC3) bir daha ilerlemez. TaskManager kill'inde gözlendi: trigger'lar sürdü, kill'den sonra
 * tek aday yazılmadı.
 *
 * <p>Doğruluk: saklanan değer checkpoint bariyerine kadar iletilen en yüksek watermark'tır; bariyerden sonra okunan
 * (restore'da yeniden okunacak) kayıtların zamanı ondan büyüktür (monoton kaynak), dolayısıyla hiçbiri geç kalmaz.
 * Kaynak yeni kayıt okuyup daha ileri bir watermark üretirse o iletilir; geri giden watermark'lar yutulur.
 */
public class RestoredWatermark<T> extends AbstractStreamOperator<T> implements OneInputStreamOperator<T, T> {
    private transient ListState<Long> state;
    private long last = Long.MIN_VALUE;

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        state = ctx.getOperatorStateStore().getUnionListState(new ListStateDescriptor<>("last-watermark", Long.class));
        if (ctx.isRestored()) {
            for (Long v : state.get()) last = Math.max(last, v);
        }
    }

    @Override
    public void open() throws Exception {
        super.open();
        if (last > Long.MIN_VALUE) {
            long restored = last;
            // görev çalışmaya başlar başlamaz (mailbox iş parçacığında): kaynak bu arada daha ileri gitmediyse yay
            getProcessingTimeService().registerTimer(getProcessingTimeService().getCurrentProcessingTime(), t -> {
                if (last == restored) output.emitWatermark(new Watermark(restored));
            });
        }
    }

    @Override
    public void processElement(StreamRecord<T> element) {
        output.collect(element);
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        if (mark.getTimestamp() > last) {
            last = mark.getTimestamp();
            super.processWatermark(mark);
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext ctx) throws Exception {
        super.snapshotState(ctx);
        state.update(List.of(last));
    }

    /** Test için: şu ana kadar iletilen en yüksek watermark. */
    long lastWatermark() {
        return last;
    }
}
