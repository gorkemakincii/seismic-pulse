package edu.hpdp.seismicpulse;

import edu.hpdp.seismicpulse.common.Contract;
import edu.hpdp.seismicpulse.common.ContractSink;
import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.PartitionClock;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.common.RunConfig;
import edu.hpdp.seismicpulse.uc1.TriggerEvent;
import edu.hpdp.seismicpulse.uc1.Uc1Operator;
import edu.hpdp.seismicpulse.uc1.Uc1Params;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/**
 * Tek pipeline: live ve bounded aynı grafiği kurar (spec §5 "same code"). Fark yalnızca kaynağın sınırı
 * ve sink biçimi ({@link ContractSink}).
 *
 * UC1 (Faz 2) hazır. UC2 Faz 3, UC3 Faz 4, UC4 Faz 5'te eklenir.
 */
public final class Pipeline {
    private Pipeline() {}

    /** Kaynak watermark'ı L + en uzun chunk kadar geride: UC1'in sonradan yayacağı trigger'lar geç kalmasın. */
    public static long watermarkLagMs(RunConfig cfg, Rules rules) {
        return cfg.latenessMs + rules.l("uc1.max_chunk_ms");
    }

    public static void build(DataStream<Msg> chunks, RunConfig cfg, Rules rules) {
        for (int uc : cfg.ucs) {
            if (uc != 1) throw new UnsupportedOperationException("UC" + uc + " henüz uygulanmadı (bkz. docs/STATUS.md)");
        }
        if (cfg.ucs.contains(1)) {
            uc1(chunks, cfg, rules);
        } else {
            // Altyapı koşusu: veri okunur, partition saati işler, çıktı yok.
            SingleOutputStreamOperator<Msg> onTime = partitionClock(chunks, cfg.latenessMs);
            onTime.sinkTo(new DiscardingSink<>()).name("no-uc").uid("no-uc");
            onTime.getSideOutput(PartitionClock.TOO_LATE).sinkTo(new DiscardingSink<>()).name("no-uc-late").uid("no-uc-late");
        }
    }

    /** UC1: istasyon trigger'ları + dakikalık station_health. Trigger akışı UC2'nin girdisidir. */
    public static DataStream<TriggerEvent> uc1(DataStream<Msg> chunks, RunConfig cfg, Rules rules) {
        SingleOutputStreamOperator<TriggerEvent> triggers = chunks.keyBy(m -> m.partition)
                .process(new Uc1Operator(Uc1Params.of(rules, cfg.latenessMs), cfg.runId)).name("uc1-station").uid("uc1-station");
        String runId = cfg.runId;
        DataStream<GenericRecord> trigRows = triggers.map(t -> t.toAvro(runId))
                .returns(Contract.typeInfo(Contract.TRIGGERS)).name("triggers-avro");
        ContractSink.write(trigRows, cfg, Contract.TRIGGERS, "rule_version=" + rules.version, "trigger_event_ms");
        ContractSink.write(triggers.getSideOutput(Uc1Operator.HEALTH), cfg, Contract.STATION_HEALTH, "", "minute_event_ms");
        return triggers;
    }

    /** Heartbeat'ler burada tüketilir; "too late" kararı partition'ın kendi saatine göre verilir (UC1'siz koşular). */
    public static SingleOutputStreamOperator<Msg> partitionClock(DataStream<Msg> in, long latenessMs) {
        return in.keyBy(m -> m.partition).process(new PartitionClock(latenessMs)).name("partition-clock").uid("partition-clock");
    }
}
