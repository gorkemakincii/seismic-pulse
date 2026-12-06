package edu.hpdp.seismicpulse.common;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * "Too late" kararını Kafka partition'ının KENDİ saatine göre verir (keyBy(partition)).
 *
 * Partition saati {@link HeartbeatWatermarks} ile aynı formüldür: son heartbeat anında görülen en büyük
 * zaman − L − 1. Bir chunk, bitişi bu değeri geçmemişse geç kalmıştır. Karar yalnızca o partition'ın
 * offset sırasının fonksiyonudur; diğer partition'ların ne kadar hızlı okunduğuna (live ↔ bounded,
 * parallelism, idleness) bağlı değildir.
 *
 * Neden global watermark değil: keyed operatördeki watermark tüm partition'ların minimumudur. Bounded
 * koşuda partition'lar farklı hızlarda okunur; aynı chunk live'da geç, bounded'da zamanında sayılabilir.
 *
 * Sıra korunur: bir partition'ın tüm kayıtları aynı kaynak alt görevinden aynı alt göreve gider.
 * Heartbeat'ler burada tüketilir; aşağıya yalnızca zamanında gelen chunk'lar iner.
 */
public class PartitionClock extends KeyedProcessFunction<Integer, Msg, Msg> {
    public static final OutputTag<Msg> TOO_LATE = new OutputTag<>("too-late-chunks") {};

    private final long latenessMs;
    private transient ValueState<Long> maxTs;
    private transient ValueState<Long> frontier;

    public PartitionClock(long latenessMs) {
        this.latenessMs = latenessMs;
    }

    @Override
    public void open(OpenContext ctx) {
        maxTs = getRuntimeContext().getState(new ValueStateDescriptor<>("max-ts", Long.class));
        frontier = getRuntimeContext().getState(new ValueStateDescriptor<>("frontier", Long.class));
    }

    @Override
    public void processElement(Msg m, Context ctx, Collector<Msg> out) throws Exception {
        Long max = maxTs.value();
        // Kaynaktaki watermark üreteciyle aynı güncelleme (geç bir chunk'ın bitişi zaten maksimumun altındadır).
        long newMax = Math.max(max == null ? Long.MIN_VALUE + 1 : max, HeartbeatWatermarks.progress(m));
        maxTs.update(newMax);
        if (!m.isChunk()) {
            frontier.update(HeartbeatWatermarks.watermark(newMax, latenessMs));
        } else if (isLate(m, frontier.value())) {
            ctx.output(TOO_LATE, m);
        } else {
            out.collect(m);
        }
    }

    /** Chunk, partition saati bitişine ulaştıktan sonra geldiyse geç kalmıştır. */
    public static boolean isLate(Msg chunk, Long partitionWatermark) {
        return partitionWatermark != null && chunk.endMs() <= partitionWatermark;
    }
}
