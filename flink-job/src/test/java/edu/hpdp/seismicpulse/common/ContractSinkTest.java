package edu.hpdp.seismicpulse.common;

import org.apache.avro.file.DataFileReader;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Sözleşme tablolarına live (Avro) ve bounded (Parquet) yazar, geri okur ve experiment_runs satırını yazar.
 * Çıktı target/contract-smoke/ altında kalır: py/check_contract_smoke.sh scorer'ı bunun üzerinde çalıştırır.
 */
class ContractSinkTest {
    static final long T = 1_562_383_200_000L; // 2019-07-06T03:20:00Z
    static final Path OUT = Path.of("target/contract-smoke").toAbsolutePath();

    static List<GenericRecord> rows(String table, String runId) {
        GenericData.Record r = Contract.record(table);
        r.put("run_id", runId);
        switch (table) {
            case Contract.TRIGGERS -> {
                r.put("trigger_id", "t1"); r.put("seed_id", "CI.CLC..HHZ"); r.put("kind", "TRIGGER_ON");
                r.put("trigger_event_ms", T); r.put("peak_ratio", 5.5); r.put("emitted_wall_ms", 1L);
            }
            case Contract.CANDIDATES -> {
                r.put("candidate_id", "c1"); r.put("state", "PRELIMINARY"); r.put("first_trigger_event_ms", T);
                r.put("stations", List.of("CI.CLC..HHZ", "CI.SRT..HHZ", "CI.SLA..HHZ"));
                r.put("state_event_ms", T + 2000);
            }
            case Contract.STATION_HEALTH -> {
                r.put("seed_id", "CI.CLC..HHZ"); r.put("minute_event_ms", T); r.put("chunks", 30); r.put("duplicates", 0);
                r.put("chunks_too_late", 0); r.put("gap_seconds", 0.0); r.put("mean_delay_ms", 12L);
            }
            case Contract.PREDICTIONS -> {
                r.put("entity_id", "c1"); r.put("features", Map.of("mean_log_pd", -5.1)); r.put("prediction", 3.2);
                r.put("alerted", false); r.put("is_warmup", false); r.put("event_ms", T); r.put("emitted_wall_ms", 9L);
            }
            default -> throw new IllegalArgumentException(table);
        }
        return List.of(r);
    }

    static String dtField(String table) {
        return switch (table) {
            case Contract.TRIGGERS -> "trigger_event_ms";
            case Contract.CANDIDATES -> "first_trigger_event_ms";
            case Contract.STATION_HEALTH -> "minute_event_ms";
            default -> "event_ms";
        };
    }

    static String partitions(String table) {
        return switch (table) {
            case Contract.STATION_HEALTH -> "";
            case Contract.PREDICTIONS -> "model_name=eew_magnitude/model_version=v1";
            default -> "rule_version=v1";
        };
    }

    static List<Path> files(Path dir, String suffix) throws IOException {
        try (Stream<Path> s = Files.walk(dir)) {
            return s.filter(p -> p.toString().endsWith(suffix) && !p.getFileName().toString().startsWith(".")).toList();
        }
    }

    @Test
    void writesEveryContractTableLiveAndBoundedAndRunRows() throws Exception {
        // Hadoop'un yerel dosya sistemi Windows'ta winutils.exe ister (HADOOP_HOME); yoksa test Linux'ta (CI / konteyner) koşar.
        Assumptions.assumeTrue(!System.getProperty("os.name").toLowerCase().startsWith("windows")
                || System.getenv("HADOOP_HOME") != null, "Windows'ta HADOOP_HOME/winutils yok");
        deleteRecursively(OUT.toFile());
        for (String mode : List.of(RunConfig.LIVE, RunConfig.BOUNDED)) {
            String runId = "smoke-" + mode;
            RunConfig cfg = RunConfig.parse(new String[]{"--mode", mode, "--run-id", runId, "--out", OUT.toUri().toString().replaceAll("/$", ""),
                    "--code-commit", "test", "--replay-speed", "60", "--replay-offset-ms", "100"});
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(1);
            env.enableCheckpointing(100);
            for (String t : Contract.AVRO_TABLES) {
                ContractSink.write(env.fromData(Contract.typeInfo(t), rows(t, runId).toArray(new GenericRecord[0])),
                        cfg, t, partitions(t), dtField(t));
            }
            env.execute("contract-smoke-" + mode);

            ExperimentRuns.ensureNew(cfg);
            ExperimentRuns.write(cfg, ExperimentRuns.row(cfg, Rules.load("v1"), "{}", 1L, null), false);
            assertThrows(IllegalStateException.class, () -> ExperimentRuns.ensureNew(cfg));
            assertThrows(IOException.class, () -> ExperimentRuns.write(cfg, ExperimentRuns.row(cfg, Rules.load("v1"), "{}", 1L, null), false));
            ExperimentRuns.finish(cfg, 2L); // bitişte yalnız end_time
        }

        // live: Avro, kursun şemasıyla; dizinler partition düzeninde
        Path trig = OUT.resolve("live/triggers_avro/rule_version=v1/dt=2019-07-06");
        assertEquals(1, files(trig, ".avro").size());
        Path pred = OUT.resolve("live/predictions_avro/model_name=eew_magnitude/model_version=v1/dt=2019-07-06");
        try (DataFileReader<GenericRecord> rd = new DataFileReader<>(files(pred, ".avro").get(0).toFile(),
                new GenericDatumReader<>())) {
            GenericRecord r = rd.next();
            assertEquals(Contract.avro(Contract.PREDICTIONS), rd.getSchema());
            assertEquals(T, r.get("event_ms"));
        }
        // bounded: Parquet, sözleşme kolonları + TIMESTAMP ikizleri
        Path health = OUT.resolve("bounded/station_health_avro/dt=2019-07-06");
        List<GenericRecord> got = readParquet(files(health, ".parquet").get(0));
        assertEquals(1, got.size());
        assertEquals(T, got.get(0).get("minute_event_ms"));
        assertEquals(T, got.get(0).get("minute_event_ts"));
        // experiment_runs
        List<GenericRecord> runs = readParquet(OUT.resolve("bounded/experiment_runs/smoke-live.parquet"));
        assertEquals("C-flink", runs.get(0).get("track").toString());
        assertEquals(100L, runs.get(0).get("replay_offset_ms"));
        assertTrue(Files.exists(OUT.resolve("bounded/experiment_runs/smoke-bounded.parquet")));
        assertEquals(1, runs.size());
        assertEquals(2L, runs.get(0).get("end_time"));
        assertEquals(1L, runs.get(0).get("start_time"));   // başlangıç satırı korunur
        assertEquals("{}", runs.get(0).get("source_offsets").toString());
    }

    static List<GenericRecord> readParquet(Path p) throws IOException {
        List<GenericRecord> out = new ArrayList<>();
        try (ParquetReader<GenericRecord> rd = AvroParquetReader.<GenericRecord>builder(
                HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(p.toUri()), new Configuration())).build()) {
            for (GenericRecord r = rd.read(); r != null; r = rd.read()) out.add(r);
        }
        return out;
    }

    static void deleteRecursively(File f) {
        File[] kids = f.listFiles();
        if (kids != null) for (File k : kids) deleteRecursively(k);
        f.delete();
    }
}
