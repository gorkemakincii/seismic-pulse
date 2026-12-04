package edu.hpdp.seismicpulse.uc2;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;

public class CatalogDeserializer implements KafkaRecordDeserializationSchema<CatalogMsg> {
    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<CatalogMsg> out) throws IOException {
        out.collect(CatalogMsg.parse(record.value()));
    }

    @Override
    public TypeInformation<CatalogMsg> getProducedType() {
        return TypeInformation.of(CatalogMsg.class);
    }
}
