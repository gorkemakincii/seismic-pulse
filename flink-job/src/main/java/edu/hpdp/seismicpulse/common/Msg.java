package edu.hpdp.seismicpulse.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;

/**
 * seis.waveform.chunks mesajı: ya bir chunk ya da heartbeat.
 * Chunk:     {"seed_id","start_event_ms","sampling_rate","samples":[int...]}
 * Heartbeat: {"type":"heartbeat","event_ms":t}  (anahtarsız, her partition'a)
 * Flink POJO kuralları için public alanlar + boş kurucu.
 */
public class Msg {
    public static final String CHUNK = "chunk";
    public static final String HEARTBEAT = "heartbeat";

    private static final ObjectMapper JSON = new ObjectMapper();

    public String kind;
    /** Heartbeat için null. */
    public String seedId;
    /** Chunk: start_event_ms; heartbeat: event_ms. Event-time zaman damgası budur. */
    public long eventMs;
    public double samplingRate;
    /** Heartbeat için null. */
    public int[] samples;
    /** Kafka partition'ı (kaynak dışı testlerde -1). Geç kalma kararı partition'ın kendi saatine göre verilir. */
    public int partition = -1;
    /** Operatöre geliş anı (duvar saati; yalnız UC4 gecikme alanları için, sonuçlara girmez). */
    public long arrivalWallMs;

    public Msg() {}

    public static Msg heartbeat(long eventMs) {
        Msg m = new Msg();
        m.kind = HEARTBEAT;
        m.eventMs = eventMs;
        return m;
    }

    public static Msg chunk(String seedId, long startMs, double rate, int[] samples) {
        Msg m = new Msg();
        m.kind = CHUNK;
        m.seedId = seedId;
        m.eventMs = startMs;
        m.samplingRate = rate;
        m.samples = samples;
        return m;
    }

    public boolean isChunk() {
        return CHUNK.equals(kind);
    }

    /** Chunk'ın bitiş zamanı (son örnekten sonraki an). */
    public long endMs() {
        return eventMs + Math.round(samples.length * 1000.0 / samplingRate);
    }

    public static Msg parse(byte[] json) throws IOException {
        JsonNode n = JSON.readTree(json);
        JsonNode type = n.get("type");
        if (type != null && HEARTBEAT.equals(type.asText())) {
            return heartbeat(n.get("event_ms").asLong());
        }
        JsonNode s = n.get("samples");
        int[] samples = new int[s.size()];
        for (int i = 0; i < samples.length; i++) samples[i] = s.get(i).asInt();
        return chunk(n.get("seed_id").asText(), n.get("start_event_ms").asLong(),
                n.get("sampling_rate").asDouble(), samples);
    }
}
