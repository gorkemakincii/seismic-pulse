package edu.hpdp.seismicpulse.common;

import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;

import java.io.IOException;

/** Kafka değerini (JSON) Msg'ye çevirir. */
public class MsgDeserializer extends AbstractDeserializationSchema<Msg> {
    @Override
    public Msg deserialize(byte[] message) throws IOException {
        return Msg.parse(message);
    }
}
