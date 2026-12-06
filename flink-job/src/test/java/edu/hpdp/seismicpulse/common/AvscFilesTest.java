package edu.hpdp.seismicpulse.common;

import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Teslim paketi "Avro schemas" (spec §8.2): ../schemas/*.avsc, job'ın yazdığı şemalarla (Contract) aynı kalmalı.
 * Dosyaları yeniden üretmek için: {@code mvn test -Dtest=AvscFilesTest -Davsc.write=true}.
 */
class AvscFilesTest {
    static final Path DIR = Path.of("..", "schemas");
    static final List<String> TABLES = List.of(Contract.TRIGGERS, Contract.CANDIDATES, Contract.STATION_HEALTH,
            Contract.PREDICTIONS, Contract.LATE_CHUNKS, Contract.REGION_PROFILES, Contract.LABELS, Contract.EVALUATION,
            Contract.UC4_FEATURES);

    static List<String[]> expected() {
        List<String[]> out = new ArrayList<>();
        for (String t : TABLES) {
            out.add(new String[]{t + ".avsc", Contract.avro(t).toString(true) + "\n"});
            out.add(new String[]{t + ".parquet.avsc", Contract.parquet(t).toString(true) + "\n"});
        }
        out.add(new String[]{"experiment_runs.avsc", ExperimentRuns.SCHEMA.toString(true) + "\n"});
        // deney 3: v2 modelinin yazdığı predictions şeması (varsayılanı null olan "lift"); Hive tablosu bununla okur
        out.add(new String[]{"predictions_avro.v2.avsc", Contract.predictions(List.of("lift")).toString(true) + "\n"});
        out.add(new String[]{"predictions_avro.v2.parquet.avsc",
                Contract.predictionsParquet(List.of("lift")).toString(true) + "\n"});
        return out;
    }

    @Test
    void schemaFilesMatchTheJob() throws Exception {
        boolean write = Boolean.getBoolean("avsc.write");
        if (write) Files.createDirectories(DIR);
        for (String[] e : expected()) {
            Path p = DIR.resolve(e[0]);
            if (write) Files.writeString(p, e[1], StandardCharsets.UTF_8);
            assertTrue(Files.exists(p), "eksik: " + p + " (-Davsc.write=true ile üretin)");
            String got = Files.readString(p, StandardCharsets.UTF_8).replace("\r\n", "\n");
            assertEquals(new Schema.Parser().parse(e[1]), new Schema.Parser().parse(got), e[0]);
        }
    }
}
