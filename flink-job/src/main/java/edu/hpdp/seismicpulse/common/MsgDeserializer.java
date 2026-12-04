package edu.hpdp.seismicpulse.common;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;

/**
 * Kafka kaydını (JSON değer) Msg'ye çevirir; partition numarasını ve kaynağa varış anını (duvar saati) taşır.
 * Varış anı burada, kaynakta atanır: UC4'ün end-to-end gecikmesi (emitted − 3. chunk'ın varışı, spec UC4 Timing)
 * kaynak ile UC1 arasındaki kuyruklanmayı (backpressure) da kapsamalı.
 */
public class MsgDeserializer implements KafkaRecordDeserializationSchema<Msg> {
    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Msg> out) throws IOException {
        Msg m = Msg.parse(record.value());
        m.partition = record.partition();
        m.arrivalWallMs = System.currentTimeMillis();
        out.collect(m);
    }

    @Override
    public TypeInformation<Msg> getProducedType() {
        return TypeInformation.of(Msg.class);
    }
}
