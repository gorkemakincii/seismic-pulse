package edu.hpdp.seismicpulse.common;

import edu.hpdp.seismicpulse.Pipeline;
import edu.hpdp.seismicpulse.uc2.CatalogMsg;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tam grafik (UC1–UC4, iki model, live: Avro + Kafka, bounded: Parquet) JobGraph'a çevrilebilmeli: uid'ler tekil
 * (UC3 ve UC4'ün ML sink'leri aynı job'da). Job çalıştırılmaz; HDFS/Kafka'ya bağlanılmaz.
 */
class FullGraphTest {
    @ParameterizedTest
    @ValueSource(strings = {"live", "bounded"})
    void allUseCasesInOneJob(String mode) {
        RunConfig cfg = RunConfig.parse(new String[]{"--mode", mode, "--run-id", "graph-test", "--uc", "1,2,3,4",
                "--model-versions", "forecast_m3_7d=v2,eew_magnitude=v1", "--out", "file:///tmp/graph-test"});
        Rules rules = Rules.load("v1");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        Msg hb = new Msg();
        hb.kind = Msg.HEARTBEAT;
        CatalogMsg c = new CatalogMsg();
        c.type = CatalogMsg.HEARTBEAT;
        DataStream<Msg> chunks = env.fromData(TypeInformation.of(Msg.class), hb)
                .assignTimestampsAndWatermarks(WatermarkStrategy.noWatermarks());
        DataStream<CatalogMsg> catalog = env.fromData(TypeInformation.of(CatalogMsg.class), c).setParallelism(1);
        Pipeline.build(chunks, catalog, cfg, rules);
        int vertices = env.getStreamGraph().getJobGraph().getNumberOfVertices();
        assertTrue(vertices > 5, "köşe sayısı " + vertices);
    }
}
