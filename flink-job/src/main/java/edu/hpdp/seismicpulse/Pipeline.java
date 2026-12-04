package edu.hpdp.seismicpulse;

import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.PartitionClock;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.common.RunConfig;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/**
 * Tek pipeline: live ve bounded aynı grafiği kurar (spec §5 "same code"). Fark yalnızca kaynağın sınırı
 * ve sink biçimi ({@link edu.hpdp.seismicpulse.common.ContractSink}).
 *
 * Faz 1: yalnız ortak altyapı (partition saati). UC'ler fazlarında buraya eklenir:
 * UC1 Faz 2, UC2 Faz 3, UC3 Faz 4, UC4 Faz 5.
 */
public final class Pipeline {
    private Pipeline() {}

    public static void build(DataStream<Msg> chunks, RunConfig cfg, Rules rules) {
        SingleOutputStreamOperator<Msg> onTime = partitionClock(chunks, cfg.latenessMs);
        for (int uc : cfg.ucs) {
            throw new UnsupportedOperationException("UC" + uc + " henüz uygulanmadı (bkz. docs/STATUS.md)");
        }
        // Altyapı koşusu: veri okunur, partition saati işler, çıktı yok.
        onTime.sinkTo(new DiscardingSink<>()).name("no-uc").uid("no-uc");
        onTime.getSideOutput(PartitionClock.TOO_LATE).sinkTo(new DiscardingSink<>()).name("no-uc-late").uid("no-uc-late");
    }

    /** Heartbeat'ler burada tüketilir; "too late" kararı partition'ın kendi saatine göre verilir. */
    public static SingleOutputStreamOperator<Msg> partitionClock(DataStream<Msg> in, long latenessMs) {
        return in.keyBy(m -> m.partition).process(new PartitionClock(latenessMs)).name("partition-clock").uid("partition-clock");
    }
}
