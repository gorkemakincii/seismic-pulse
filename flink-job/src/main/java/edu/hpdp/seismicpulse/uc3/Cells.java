package edu.hpdp.seismicpulse.uc3;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** 140 hücre (0,5°, 32–37°N, 121–114°W) ve statik özellikleri: features/&lt;fv&gt;/cell_rates.csv (py/uc3_static.py). */
public final class Cells implements Serializable {
    public record Cell(String id, double faultKm, double lambdaM3PerDay, double weeklyAvgM15) implements Serializable {}

    public final String featureVersion;
    public final List<Cell> all;
    private final Map<String, Cell> byId;

    private Cells(String fv, List<Cell> cells) {
        featureVersion = fv;
        all = Collections.unmodifiableList(cells);
        byId = new HashMap<>();
        for (Cell c : cells) byId.put(c.id(), c);
    }

    public static Cells load(String featureVersion) {
        String res = "features/" + featureVersion + "/cell_rates.csv";
        try (InputStream in = Cells.class.getClassLoader().getResourceAsStream(res)) {
            if (in == null) throw new IllegalArgumentException("Yok: " + res);
            BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            List<String> h = List.of(r.readLine().split(","));
            List<Cell> cells = new ArrayList<>();
            for (String line = r.readLine(); line != null; line = r.readLine()) {
                if (line.isBlank()) continue;
                String[] c = line.split(",");
                cells.add(new Cell(c[h.indexOf("region_cell")], Double.parseDouble(c[h.indexOf("fault_km")]),
                        Double.parseDouble(c[h.indexOf("lambda_m3_per_day")]), Double.parseDouble(c[h.indexOf("weekly_avg_m15")])));
            }
            cells.sort((a, b) -> a.id().compareTo(b.id()));
            if (cells.size() != 140) throw new IllegalStateException("140 hücre beklenirken " + cells.size());
            return new Cells(featureVersion, cells);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    public Cell get(String id) {
        return byId.get(id);
    }

    /** Scorer'daki cell_id ile aynı: güneybatı köşe "35.5_-118.0"; ızgara dışı → null. */
    public static String cellId(double lat, double lon) {
        if (!(32.0 <= lat && lat < 37.0 && -121.0 <= lon && lon < -114.0)) return null;
        double la = 32.0 + Math.floor((lat - 32.0) / 0.5) * 0.5, lo = -121.0 + Math.floor((lon + 121.0) / 0.5) * 0.5;
        return String.format(Locale.ROOT, "%.1f_%.1f", la, lo);
    }
}
