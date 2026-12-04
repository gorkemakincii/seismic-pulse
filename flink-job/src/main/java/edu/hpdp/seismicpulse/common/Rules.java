package edu.hpdp.seismicpulse.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;

/** rules/&lt;version&gt;.yaml (jar içinde). Değerlere noktalı yolla erişilir: {@code rules.d("uc1.on")}. */
public final class Rules implements Serializable {
    public final String version;
    public final String sha256;
    private final Map<String, Object> values;

    private Rules(String version, String text, Map<String, Object> values) {
        this.version = version;
        this.values = values;
        try {
            this.sha256 = HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        Object declared = values.get("rule_version");
        if (!version.equals(declared)) {
            throw new IllegalStateException("rules/" + version + ".yaml içinde rule_version=" + declared);
        }
    }

    @SuppressWarnings("unchecked")
    public static Rules load(String version) {
        String res = "rules/" + version + ".yaml";
        try (InputStream in = Rules.class.getClassLoader().getResourceAsStream(res)) {
            if (in == null) throw new IllegalArgumentException("Kural dosyası yok: " + res);
            String text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            return new Rules(version, text, new ObjectMapper(new YAMLFactory()).readValue(text, Map.class));
        } catch (IOException e) {
            throw new IllegalStateException("Kural dosyası okunamadı: " + res, e);
        }
    }

    @SuppressWarnings("unchecked")
    public Object get(String path) {
        Object cur = values;
        for (String part : path.split("\\.")) {
            if (!(cur instanceof Map)) throw new IllegalArgumentException("Kural yok: " + path);
            cur = ((Map<String, Object>) cur).get(part);
        }
        if (cur == null) throw new IllegalArgumentException("Kural yok: " + path);
        return cur;
    }

    public double d(String path) {
        return ((Number) get(path)).doubleValue();
    }

    public long l(String path) {
        return ((Number) get(path)).longValue();
    }

    public String s(String path) {
        return String.valueOf(get(path));
    }
}
