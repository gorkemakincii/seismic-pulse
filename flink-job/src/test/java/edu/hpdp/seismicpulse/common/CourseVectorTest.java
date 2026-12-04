package edu.hpdp.seismicpulse.common;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Kurs paketinin Java helper'larını (edu.hpdp.seismo.Dsp, StpPhase) paylaşılan test vektörleri ve
 * STP fixture'ı ile doğrular. Kursun VectorTest'i System.exit çağırdığı için ayrı JVM'de çalışır.
 */
class CourseVectorTest {
    @Test
    void courseHelpersReproduceSharedTestVectors() throws Exception {
        Path assets = Path.of(System.getProperty("assets.dir", "../course-assets-v1/course-assets-v1"));
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        Process p = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), "edu.hpdp.seismo.VectorTest",
                assets.resolve("test_vectors").toString(), assets.resolve("fixtures").toString())
                .redirectErrorStream(true).redirectOutput(new File("target/course-vector-test.log")).start();
        assertEquals(0, p.waitFor(), "VectorTest başarısız: target/course-vector-test.log");
    }
}
