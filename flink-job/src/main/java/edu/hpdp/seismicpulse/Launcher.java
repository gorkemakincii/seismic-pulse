package edu.hpdp.seismicpulse;

import edu.hpdp.seismicpulse.common.ExperimentRuns;
import edu.hpdp.seismicpulse.common.HeartbeatWatermarks;
import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.MsgDeserializer;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.common.RunConfig;
import edu.hpdp.seismicpulse.common.SourceOffsets;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.common.TopicPartition;

import java.util.Map;

/**
 * Live ve bounded koşuların ortak giriş noktası (STREAMING modu, spec §5). Argümanlar: {@link RunConfig}.
 *
 * <ol>
 *   <li>run_id benzersiz mi (experiment_runs'ta dosyası yoksa devam);</li>
 *   <li>kaynak offset'leri sabitlenir: başlangıç (--start ya da earliest), bounded için son (--end ya da şu anki latest);</li>
 *   <li>aynı {@link Pipeline#build} grafiği kurulur;</li>
 *   <li>live: job gönderilir, experiment_runs satırı hemen yazılır (end_time boş);
 *       bounded: job bitene kadar beklenir (attached çalıştırılmalı), satır bitişte yazılır.</li>
 * </ol>
 */
public final class Launcher {
    private Launcher() {}

    public static void main(String[] argv) throws Exception {
        RunConfig cfg = RunConfig.parse(argv);
        Rules rules = Rules.load(cfg.ruleVersion);
        ExperimentRuns.ensureNew(cfg);

        Map<TopicPartition, Long> start = SourceOffsets.resolve(cfg.bootstrap, cfg.chunksTopic, cfg.startMs, false);
        Map<TopicPartition, Long> end = cfg.bounded()
                ? SourceOffsets.resolve(cfg.bootstrap, cfg.chunksTopic, cfg.endMs, true) : null;
        if (cfg.live() && cfg.endMs != null) {
            throw new IllegalArgumentException("--end yalnız bounded koşuda anlamlı");
        }
        String offsets = SourceOffsets.json(cfg.chunksTopic, start, end);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Bulk dosyalar her checkpoint'te kapanır; aralık hem dosya sayısını hem recovery süresini belirler.
        env.enableCheckpointing(cfg.checkpointMs);

        KafkaSourceBuilder<Msg> src = KafkaSource.<Msg>builder()
                .setBootstrapServers(cfg.bootstrap)
                .setTopics(cfg.chunksTopic)
                .setGroupId(cfg.group)
                .setStartingOffsets(OffsetsInitializer.offsets(start))
                .setDeserializer(new MsgDeserializer());
        if (cfg.bounded()) src.setBounded(OffsetsInitializer.offsets(end));
        DataStream<Msg> chunks = env.fromSource(src.build(),
                HeartbeatWatermarks.strategy(Pipeline.watermarkLagMs(cfg, rules), cfg.idleMs), cfg.chunksTopic).uid("chunks-source");

        Pipeline.build(chunks, cfg, rules);

        long startMs = System.currentTimeMillis();
        JobClient job = env.executeAsync("seismic-pulse " + cfg.mode + " " + cfg.runId);
        if (cfg.live()) {
            ExperimentRuns.write(cfg, ExperimentRuns.row(cfg, rules, offsets, startMs, null));
            System.out.println("live job " + job.getJobID() + " gönderildi; experiment_runs: " + ExperimentRuns.path(cfg));
        } else {
            job.getJobExecutionResult().get();
            ExperimentRuns.write(cfg, ExperimentRuns.row(cfg, rules, offsets, startMs, System.currentTimeMillis()));
            System.out.println("bounded job " + job.getJobID() + " bitti; experiment_runs: " + ExperimentRuns.path(cfg));
        }
    }
}
