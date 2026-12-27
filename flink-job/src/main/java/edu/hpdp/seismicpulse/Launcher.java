package edu.hpdp.seismicpulse;

import edu.hpdp.seismicpulse.common.ExperimentRuns;
import edu.hpdp.seismicpulse.common.HeartbeatWatermarks;
import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.MsgDeserializer;
import edu.hpdp.seismicpulse.common.RestoredWatermark;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.common.RunConfig;
import edu.hpdp.seismicpulse.common.SourceOffsets;
import edu.hpdp.seismicpulse.uc2.CatalogDeserializer;
import edu.hpdp.seismicpulse.uc2.CatalogMsg;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.common.TopicPartition;

import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;

/**
 * Live ve bounded koşuların ortak giriş noktası (STREAMING modu, spec §5). Argümanlar: {@link RunConfig}.
 *
 * <ol>
 *   <li>run_id benzersiz mi (experiment_runs'ta dosyası yoksa devam);</li>
 *   <li>kaynak offset'leri sabitlenir: başlangıç (--start ya da earliest), bounded için son (--end ya da şu anki latest);</li>
 *   <li>aynı {@link Pipeline#build} grafiği kurulur;</li>
 *   <li>experiment_runs satırı iki modda da job gönderilmeden önce yazılır (end_time boş). live: job gönderilir, end_time'ı
 *       scripts/stop-live.sh yazar; bounded: job bitene kadar beklenir (attached çalıştırılmalı), bitişte aynı satıra
 *       end_time ve sonuç sayaçları eklenir.</li>
 * </ol>
 */
public final class Launcher {
    private Launcher() {}

    /** Offset çözümlemesinde jitter payı (deney 2: jitter ≤ 5 s); doğruluk job içindeki start_event_ms süzgecinden gelir. */
    static final long OFFSET_JITTER_PAD_MS = 10_000;

    /** Katalog başlangıcı: --catalog-start ya da rules uc3.warmup_from (2019-06-04, spec §3.2). */
    static long catalogStart(RunConfig cfg, Rules rules) {
        return cfg.catalogStartMs != null ? cfg.catalogStartMs : Instant.parse(rules.s("uc3.warmup_from")).toEpochMilli();
    }

    /**
     * Dalga formu kaynağı: verilen başlangıç offset'lerinden okur; bounded koşuda job başlarken kaydedilen son
     * offset'lerde durur (spec §5 "end offsets recorded at start"), sonradan yazılan kayıtları okumaz. Live'da sınırsız.
     */
    static KafkaSource<Msg> chunkSource(RunConfig cfg, Map<TopicPartition, Long> start, Map<TopicPartition, Long> end) {
        KafkaSourceBuilder<Msg> src = KafkaSource.<Msg>builder()
                .setBootstrapServers(cfg.bootstrap)
                .setTopics(cfg.chunksTopic)
                .setGroupId(cfg.group)
                .setStartingOffsets(OffsetsInitializer.offsets(start))
                .setDeserializer(new MsgDeserializer());
        if (cfg.bounded()) src.setBounded(OffsetsInitializer.offsets(end));
        return src.build();
    }

    public static void main(String[] argv) throws Exception {
        RunConfig cfg = RunConfig.parse(argv);
        Rules rules = Rules.load(cfg.ruleVersion);
        if (!cfg.resume) ExperimentRuns.ensureNew(cfg);

        if (cfg.live() && cfg.endMs != null) {
            throw new IllegalArgumentException("--end yalnız bounded koşuda anlamlı");
        }
        Map<String, Map<TopicPartition, Long>> starts = new TreeMap<>(), ends = cfg.bounded() ? new TreeMap<>() : null;
        // Kafka timestamp'i chunk başlangıcı, ama chunk bitişinde (+ jitter) ve o anki heartbeat'ten sonra gönderilir:
        // offset'ler pay bırakılarak çözülür, aralık job içinde start_event_ms'e göre süzülür (Pipeline.inWindow).
        // Pay jitter'i de kapsamalı (bounded'ın son offset'i: gecikmiş bir chunk, timestamp'i bitiş + pay'dan büyük bir
        // mesajdan sonra yazılmış olabilir). Ajanda payı artık kanonik girdide 0 olduğu için ayrı, sabit bir pay.
        long pad = rules.l("uc1.max_chunk_ms") + Math.max(OFFSET_JITTER_PAD_MS,
                cfg.agendaSlackMs != null ? cfg.agendaSlackMs : Math.round(rules.d("uc2.agenda_slack_s") * 1000));
        // UC3 yalnız katalogla çalışır: --uc 3 tek başınaysa waveform topic'i hiç okunmaz.
        boolean needChunks = cfg.ucs.isEmpty() || cfg.ucs.contains(1) || cfg.ucs.contains(2) || cfg.ucs.contains(4);
        if (needChunks) {
            starts.put(cfg.chunksTopic, SourceOffsets.resolve(cfg.bootstrap, cfg.chunksTopic,
                    cfg.startMs == null ? null : cfg.startMs - pad, false));
            if (ends != null) ends.put(cfg.chunksTopic, SourceOffsets.resolve(cfg.bootstrap, cfg.chunksTopic,
                    cfg.endMs == null ? null : cfg.endMs + pad, true));
        }
        // --catalog-topic none: katalogsuz UC2 (UC4 eğitimi: yalnız association; etiketler training window index'inden)
        boolean noCatalog = "none".equals(cfg.catalogTopic);
        boolean catalog = (cfg.ucs.contains(2) || cfg.ucs.contains(3)) && !noCatalog;
        if (noCatalog && cfg.ucs.contains(3)) throw new IllegalArgumentException("UC3 katalogsuz çalışamaz");
        if (catalog) {
            // Katalog live'da da bounded'da da aynı yerden başlar (spec §3.2: 2019-06-04, UC3 warm-up); bounded'da
            // son offset, job başlarken topic'te olan her şey (revizyonlar chunk aralığından sonra da gelir).
            // Offset araması optimizasyon; doğruluk job içindeki available_at süzgecinden gelir (topic başlangıç
            // anında o zamana henüz ulaşmamışsa arama "latest" döner, sonra yazılan eski kayıtları süzgeç atar).
            starts.put(cfg.catalogTopic, SourceOffsets.resolve(cfg.bootstrap, cfg.catalogTopic, catalogStart(cfg, rules), false));
            if (ends != null) ends.put(cfg.catalogTopic, SourceOffsets.resolve(cfg.bootstrap, cfg.catalogTopic, cfg.catalogEndMs, true));
        }
        String offsets = SourceOffsets.json(starts, ends);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Spec §5: bounded koşu da STREAMING modunda (sınırlı KafkaSource, aynı timer/watermark anlamı); BATCH değil.
        // Varsayılan da STREAMING'dir; açıkça yazılır ki yapılandırma (execution.runtime-mode) değiştiremesin.
        env.setRuntimeMode(org.apache.flink.api.common.RuntimeExecutionMode.STREAMING);
        // Bulk dosyalar her checkpoint'te kapanır; aralık hem dosya sayısını hem recovery süresini belirler.
        env.enableCheckpointing(cfg.checkpointMs);
        if (cfg.resume && env.getConfiguration().getOptional(
                org.apache.flink.configuration.StateRecoveryOptions.SAVEPOINT_PATH).isEmpty()) {
            // -s olmadan baştan başlar ve aynı run_id altında her şeyi ikinci kez yazardı
            throw new IllegalArgumentException("--resume yalnız checkpoint/savepoint ile: SAVEPOINT=<yol> infra/run-job.sh ...");
        }
        // Deney 4 (fault tolerance): job iptal edilse de son checkpoint kalır; --resume ile ondan devam edilir.
        env.getCheckpointConfig().setExternalizedCheckpointRetention(
                org.apache.flink.configuration.ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        DataStream<Msg> chunks = null;
        if (needChunks) {
            KafkaSource<Msg> src = chunkSource(cfg, starts.get(cfg.chunksTopic), ends == null ? null : ends.get(cfg.chunksTopic));
            chunks = Pipeline.inWindow(env.fromSource(src,
                    HeartbeatWatermarks.strategy(Pipeline.watermarkLagMs(cfg, rules), cfg.idleMs), cfg.chunksTopic)
                    .uid("chunks-source"), cfg);
        }

        DataStream<CatalogMsg> catalogStream = null;
        if (catalog) {
            KafkaSourceBuilder<CatalogMsg> cs = KafkaSource.<CatalogMsg>builder()
                    .setBootstrapServers(cfg.bootstrap)
                    .setTopics(cfg.catalogTopic)
                    .setGroupId(cfg.group + "-catalog")
                    .setStartingOffsets(OffsetsInitializer.offsets(starts.get(cfg.catalogTopic)))
                    .setDeserializer(new CatalogDeserializer());
            if (cfg.bounded()) cs.setBounded(OffsetsInitializer.offsets(ends.get(cfg.catalogTopic)));
            // Tek partition, available_at sırasıyla yazılır: watermark = görülen en büyük zaman − 1.
            // Paralellik 1: topic tek partition'lı. Split almayan bir alt görev live'da watermark yaymaz ve
            // UC2'nin iki girdili watermark'ını (minimum) sonsuza dek tutar (Faz 3'te ölçüldü: live'da 0 aday).
            long lo = catalogStart(cfg, rules), hi = cfg.catalogEndMs == null ? Long.MAX_VALUE : cfg.catalogEndMs;
            catalogStream = env.fromSource(cs.build(), WatermarkStrategy.<CatalogMsg>forMonotonousTimestamps()
                    .withTimestampAssigner((m, ts) -> m.timeMs), cfg.catalogTopic).uid("catalog-source").setParallelism(1)
                    // restore'dan sonra katalog watermark'ı geri gelsin (deney 4; RestoredWatermark javadoc'u)
                    .transform("catalog-clock", TypeInformation.of(CatalogMsg.class), new RestoredWatermark<CatalogMsg>())
                    .uid("catalog-clock").setParallelism(1)
                    .filter(m -> m.timeMs >= lo && m.timeMs < hi).name("catalog-window").uid("catalog-window").setParallelism(1);
        }

        if (noCatalog) {
            // Flink 2.2'nin fromData'sı boş listeyle hata veriyor: tek bir heartbeat (UC2 yalnız yayınları alır, atılır)
            CatalogMsg none = new CatalogMsg();
            none.type = CatalogMsg.HEARTBEAT;
            catalogStream = env.fromData(org.apache.flink.api.common.typeinfo.TypeInformation.of(CatalogMsg.class), none)
                    .name("no-catalog").setParallelism(1);
        }
        Pipeline.build(chunks, catalogStream, cfg, rules);

        long startMs = System.currentTimeMillis();
        // Satır job'dan önce yazılır: yarıda kalan bir koşunun run_id'si bir daha kullanılamaz (çift sayım olmaz).
        // --resume (checkpoint'ten devam): ilk satır korunur.
        // Etkin paralellik her zaman kayda girer (deney 5); -p verilmediyse küme varsayılanı (parallelism.default).
        Map<String, String> extra = new TreeMap<>();
        int parallelism = env.getParallelism() > 0 ? env.getParallelism()
                : env.getConfiguration().get(org.apache.flink.configuration.CoreOptions.DEFAULT_PARALLELISM);
        extra.put("parallelism", Integer.toString(parallelism));
        if (!cfg.resume) ExperimentRuns.write(cfg, ExperimentRuns.row(cfg, rules, offsets, startMs, null, extra), false);
        JobClient job = env.executeAsync("seismic-pulse " + cfg.mode + " " + cfg.runId);
        if (cfg.live()) {
            System.out.println("live job " + job.getJobID() + " gönderildi; experiment_runs: " + ExperimentRuns.path(cfg));
        } else {
            org.apache.flink.api.common.JobExecutionResult res = job.getJobExecutionResult().get();
            Object late = res.getAllAccumulatorResults().get(edu.hpdp.seismicpulse.uc2.Uc2Operator.LATE_ACCUMULATOR);
            if (late != null) extra.put("result.uc2_late_items", String.valueOf(late));
            System.out.println("sonuç: " + extra);
            ExperimentRuns.finish(cfg, System.currentTimeMillis(), ExperimentRuns.args(cfg, extra));
            System.out.println("bounded job " + job.getJobID() + " bitti; experiment_runs: " + ExperimentRuns.path(cfg));
        }
    }
}
