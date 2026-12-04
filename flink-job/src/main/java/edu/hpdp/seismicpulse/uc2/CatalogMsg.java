package edu.hpdp.seismicpulse.uc2;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.Serializable;

/**
 * seis.catalog.feed mesajı (kursun catalog_producer.py biçimi): yayın, 6 saatlik slot tick ya da dakikalık heartbeat.
 * Zaman damgası available_at (yayın), slot_ms (tick), event_ms (heartbeat).
 */
public class CatalogMsg implements Serializable {
    public static final String PUBLICATION = "publication", SLOT_TICK = "slot_tick", HEARTBEAT = "heartbeat";
    private static final ObjectMapper JSON = new ObjectMapper();

    public String type;
    public long timeMs;
    public String eventId;
    public int version;
    public long originMs;
    public double lat, lon, depthKm, magnitude;
    public String magType;

    public CatalogMsg() {}

    public boolean isPublication() {
        return PUBLICATION.equals(type);
    }

    public static CatalogMsg parse(byte[] json) throws IOException {
        JsonNode n = JSON.readTree(json);
        CatalogMsg m = new CatalogMsg();
        m.type = n.get("type").asText();
        switch (m.type) {
            case HEARTBEAT -> m.timeMs = n.get("event_ms").asLong();
            case SLOT_TICK -> m.timeMs = n.get("slot_ms").asLong();
            case PUBLICATION -> {
                m.timeMs = n.get("available_at_ms").asLong();
                m.eventId = n.get("event_id").asText();
                m.version = n.get("version").asInt();
                m.originMs = n.get("origin_ms").asLong();
                m.lat = n.get("lat").asDouble();
                m.lon = n.get("lon").asDouble();
                m.depthKm = n.get("depth_km").asDouble();
                m.magnitude = n.get("magnitude").asDouble();
                m.magType = n.hasNonNull("mag_type") ? n.get("mag_type").asText() : null;
            }
            default -> throw new IOException("Bilinmeyen katalog mesajı: " + m.type);
        }
        return m;
    }

    public static CatalogMsg publication(String eventId, int version, long availableMs, long originMs, double lat,
                                         double lon, double mag) {
        CatalogMsg m = new CatalogMsg();
        m.type = PUBLICATION;
        m.eventId = eventId;
        m.version = version;
        m.timeMs = availableMs;
        m.originMs = originMs;
        m.lat = lat;
        m.lon = lon;
        m.magnitude = mag;
        return m;
    }
}
