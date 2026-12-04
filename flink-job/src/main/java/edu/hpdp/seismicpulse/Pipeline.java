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
import edu.hpdp.seismicpulse.uc2.CatalogMsg;
import edu.hpdp.seismicpulse.uc2.Uc2Operator;
import edu.hpdp.seismicpulse.uc2.Uc2Params;
import edu.hpdp.seismicpulse.ml.Model;
import edu.hpdp.seismicpulse.uc3.Uc3Operator;
import edu.hpdp.seismicpulse.uc3.Uc3Params;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/**
 * Tek pipeline: live ve bounded aynı grafiği kurar (spec §5 "same code"). Fark yalnızca kaynağın sınırı
 * ve sink biçimi ({@link ContractSink}).
 *
 * UC1 (Faz 2) ve UC2 (Faz 3) hazır. UC3 Faz 4, UC4 Faz 5'te eklenir.
 */
public final class Pipeline {
    private Pipeline() {}

    /** Kaynak watermark'ı L + en uzun chunk kadar geride: UC1'in sonradan yayacağı trigger'lar geç kalmasın. */
    public static long watermarkLagMs(RunConfig cfg, Rules rules) {
        return cfg.latenessMs + rules.l("uc1.max_chunk_ms");
    }

    /** --start/--end: chunk'lar start_event_ms ∈ [start, end) ile süzülür; heartbeat'ler saati ilerletmek için geçer. */
    public static DataStream<Msg> inWindow(DataStream<Msg> chunks, RunConfig cfg) {
        if (cfg.startMs == null && cfg.endMs == null) return chunks;
        long lo = cfg.startMs == null ? Long.MIN_VALUE : cfg.startMs, hi = cfg.endMs == null ? Long.MAX_VALUE : cfg.endMs;
        return chunks.filter(m -> !m.isChunk() || (m.eventMs >= lo && m.eventMs < hi)).name("window").uid("window");
    }

    public static void build(DataStream<Msg> chunks, DataStream<CatalogMsg> catalog, RunConfig cfg, Rules rules) {
        for (int uc : cfg.ucs) {
            if (uc > 3) throw new UnsupportedOperationException("UC" + uc + " henüz uygulanmadı (bkz. docs/STATUS.md)");
        }
        if (cfg.ucs.contains(3)) uc3(catalog, cfg, rules);
        if (cfg.ucs.contains(2) && !cfg.ucs.contains(1)) throw new IllegalArgumentException("UC2, UC1'in trigger'larını kullanır: --uc 1,2");
        if (cfg.ucs.contains(1)) {
            DataStream<TriggerEvent> triggers = uc1(chunks, cfg, rules);
            if (cfg.ucs.contains(2)) uc2(triggers, catalog, cfg, rules);
        } else if (chunks != null) {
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
        DataStream<GenericRecord> late = triggers.getSideOutput(Uc1Operator.TOO_LATE).map(m -> {
            org.apache.avro.generic.GenericData.Record r = Contract.record(Contract.LATE_CHUNKS);
            r.put("run_id", runId);
            r.put("seed_id", m.seedId);
            r.put("start_event_ms", m.eventMs);
            r.put("end_event_ms", m.endMs());
            r.put("partition", m.partition);
            return (GenericRecord) r;
        }).returns(Contract.typeInfo(Contract.LATE_CHUNKS)).name("late-chunks-avro");
        ContractSink.write(late, cfg, Contract.LATE_CHUNKS, "rule_version=" + rules.version, "start_event_ms");
        return triggers;
    }

    /** UC2: adaylar + katalog eşleştirme, tek anahtarlı operatör (düşük hacim; event-time ajandası). */
    public static DataStream<GenericRecord> uc2(DataStream<TriggerEvent> triggers, DataStream<CatalogMsg> catalog,
                                                RunConfig cfg, Rules rules) {
        SingleOutputStreamOperator<GenericRecord> rows = triggers.filter(TriggerEvent::isOn).name("trigger-on")
                .keyBy(t -> 0)
                .connect(catalog.filter(CatalogMsg::isPublication).name("publications").setParallelism(1).keyBy(m -> 0))
                .process(new Uc2Operator(Uc2Params.of(rules), cfg.runId))
                .returns(Contract.typeInfo(Contract.CANDIDATES))
                .name("uc2-candidates").uid("uc2-candidates").setParallelism(1).setMaxParallelism(1);
        ContractSink.write(rows, cfg, Contract.CANDIDATES, "rule_version=" + rules.version, "first_trigger_event_ms");
        return rows;
    }

    /** UC3: bölge profilleri, tahmin, etiket, değerlendirme (yalnız katalog; tek anahtar, sıra = topic sırası). */
    public static void uc3(DataStream<CatalogMsg> catalog, RunConfig cfg, Rules rules) {
        String mv = Model.versionFor(cfg.modelVersions, Uc3Operator.MODEL_NAME);
        SingleOutputStreamOperator<GenericRecord> profiles = catalog.keyBy(m -> 0)
                .process(new Uc3Operator(Uc3Params.of(rules, cfg.uc3LiveFromMs), cfg.runId, mv))
                .returns(Contract.typeInfo(Contract.REGION_PROFILES))
                .name("uc3-regions").uid("uc3-regions").setParallelism(1).setMaxParallelism(1);
        ContractSink.write(profiles, cfg, Contract.REGION_PROFILES, "rule_version=" + rules.version, "slot_start");
        if (mv != null) {
            String model = "model_name=" + Uc3Operator.MODEL_NAME;
            ContractSink.write(profiles.getSideOutput(Uc3Operator.PREDICTIONS), cfg, Contract.PREDICTIONS,
                    model + "/model_version=" + mv, "event_ms");
            ContractSink.write(profiles.getSideOutput(Uc3Operator.LABELS), cfg, Contract.LABELS, model, "event_ms");
            ContractSink.write(profiles.getSideOutput(Uc3Operator.EVALUATION), cfg, Contract.EVALUATION,
                    model + "/model_version=" + mv, "event_ms");
        }
    }

    /** Heartbeat'ler burada tüketilir; "too late" kararı partition'ın kendi saatine göre verilir (UC1'siz koşular). */
    public static SingleOutputStreamOperator<Msg> partitionClock(DataStream<Msg> in, long latenessMs) {
        return in.keyBy(m -> m.partition).process(new PartitionClock(latenessMs)).name("partition-clock").uid("partition-clock");
    }
}
