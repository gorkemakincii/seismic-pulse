package edu.hpdp.seismicpulse.common;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Kursun data/stations.csv'si (jar'a gömülü): SEED id → koordinat ve duyarlılık. */
public final class Stations implements Serializable {
    public record Station(String seedId, double lat, double lon, double samplingRate, double sensitivity, boolean devTier)
            implements Serializable {}

    private final Map<String, Station> bySeed;

    private Stations(Map<String, Station> bySeed) {
        this.bySeed = Collections.unmodifiableMap(bySeed);
    }

    public static Stations load() {
        try (InputStream in = Stations.class.getClassLoader().getResourceAsStream("data/stations.csv")) {
            if (in == null) throw new IllegalStateException("data/stations.csv jar'da yok");
            BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            List<String> head = List.of(r.readLine().split(","));
            int seed = head.indexOf("seed_id"), lat = head.indexOf("lat"), lon = head.indexOf("lon"),
                    fs = head.indexOf("sampling_rate"), sens = head.indexOf("sensitivity_counts_per_m_s"),
                    dev = head.indexOf("dev_tier");
            Map<String, Station> m = new HashMap<>();
            for (String line = r.readLine(); line != null; line = r.readLine()) {
                if (line.isBlank()) continue;
                String[] c = line.split(",");
                m.put(c[seed], new Station(c[seed], Double.parseDouble(c[lat]), Double.parseDouble(c[lon]),
                        Double.parseDouble(c[fs]), Double.parseDouble(c[sens]), "yes".equals(c[dev])));
            }
            return new Stations(m);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    public Station get(String seedId) {
        Station s = bySeed.get(seedId);
        if (s == null) throw new IllegalArgumentException("stations.csv'de olmayan kanal: " + seedId);
        return s;
    }

    /** (lat, lon)'un en yakın istasyona uzaklığı (km). */
    public double minDistanceKm(double lat, double lon) {
        double best = Double.MAX_VALUE;
        for (Station s : bySeed.values()) best = Math.min(best, edu.hpdp.seismo.Dsp.distanceKm(s.lat(), s.lon(), lat, lon));
        return best;
    }

    public int size() {
        return bySeed.size();
    }
}
