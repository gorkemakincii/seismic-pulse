package edu.hpdp.seismicpulse.common;

import edu.hpdp.seismicpulse.ml.MlRecords;
import edu.hpdp.seismicpulse.ml.PredictionEvent;
import org.apache.avro.Schema;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Deney 3: v1 dosyası (kurs şeması) v2 okuyucu şemasıyla okunur → yeni alan varsayılanı (null) alır; v2 dosyası
 * lift'i taşır. Hive tablosu v2 şemasına geçince eski partition'lar böyle okunur.
 */
class PredictionSchemaEvolutionTest {
    static PredictionEvent event() {
        PredictionEvent p = new PredictionEvent();
        p.modelName = "forecast_m3_7d";
        p.modelVersion = "v1";
        p.entityId = "c1";
        p.eventMs = 1000;
        p.prediction = 0.2;
        p.baseline = 0.05;
        p.warmup = false;
        p.emittedWallMs = 5;
        return p;
    }

    static File write(Schema s, GenericRecord r) throws Exception {
        File f = Files.createTempFile("pred", ".avro").toFile();
        try (DataFileWriter<GenericRecord> w = new DataFileWriter<>(new GenericDatumWriter<>(s))) {
            w.create(s, f);
            w.append(r);
        }
        return f;
    }

    static GenericRecord read(File f, Schema reader) throws Exception {
        try (DataFileReader<GenericRecord> in = new DataFileReader<>(f, new GenericDatumReader<>(null, reader))) {
            return in.next();
        }
    }

    @Test
    void oldFilesReadThroughTheNewSchema() throws Exception {
        Schema v1 = Contract.avro(Contract.PREDICTIONS), v2 = Contract.predictions(List.of("lift"));
        assertEquals(v1.getFullName(), v2.getFullName());
        File old = write(v1, MlRecords.prediction("r", event()));
        GenericRecord viaV2 = read(old, v2);
        assertNull(viaV2.get("lift"));
        assertEquals(0.2, (Double) viaV2.get("prediction"), 0);
        File neu = write(v2, MlRecords.prediction("r", event(), v2));
        assertEquals(4.0, (Double) read(neu, v2).get("lift"), 1e-12);
        // geri alma (rollback): v1 şemasıyla okuyan eski tüketici yeni dosyayı da okur (alan yok sayılır)
        assertEquals(0.2, (Double) read(neu, v1).get("prediction"), 0);
    }

    /** evaluation_avro'ya sonradan eklenen label_status: bu değişiklikten önce yazılmış dosyalar NULL okunur. */
    @Test
    void evaluationFilesWrittenBeforeLabelStatusStayReadable() throws Exception {
        Schema now = Contract.avro(Contract.EVALUATION);
        Schema before = org.apache.avro.Schema.createRecord(now.getName(), now.getDoc(), now.getNamespace(), false,
                now.getFields().stream().filter(f -> !f.name().equals("label_status"))
                        .map(f -> new Schema.Field(f, f.schema())).toList());
        GenericRecord old = new org.apache.avro.generic.GenericData.Record(before);
        for (Schema.Field f : before.getFields()) old.put(f.name(), switch (f.name()) {
            case "run_id", "model_name", "model_version", "entity_id" -> "x";
            case "event_ms" -> 1L;
            case "label_version" -> 1;
            case "is_warmup" -> false;
            case "baseline", "sq_err_baseline" -> null;
            default -> 0.5;
        });
        GenericRecord viaNow = read(write(before, old), now);
        assertNull(viaNow.get("label_status"));
        assertEquals(0.5, (Double) viaNow.get("abs_err"), 0);
    }
}
