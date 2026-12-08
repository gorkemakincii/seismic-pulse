package edu.hpdp.seismicpulse.ml;

/**
 * Ortak etiket olayı (labels_avro). Etiket değişince aynı anahtarla daha yüksek labelVersion'lı yeni olay gelir
 * (UC4: katalog büyüklüğü revizyonu ya da eşleşme değişikliği); UC3'te tek sürüm (t + 14 g'de karar).
 */
public class LabelEvent {
    public String modelName;
    public String entityId;
    public long eventMs;
    public double label;
    public int labelVersion;
    /** Etiketin karar verildiği olay zamanı (UC3: t + 14 g'deki slot; UC4: eşleşmenin/revizyonun zamanı). */
    public long decidedEventMs;
    /** Bilgi amaçlı (UC4: katalog olay kimliği/sürümü). */
    public String source;
    /** Geri çekilmiş etiket (UC4: aday eşini kaybetti); label NaN. labels/evaluation'da label_status = RETRACTED. */
    public boolean retracted;

    public LabelEvent() {}

    public static LabelEvent retraction(String modelName, String entityId, long eventMs, int labelVersion, long decidedEventMs) {
        LabelEvent l = new LabelEvent(modelName, entityId, eventMs, Double.NaN, labelVersion, decidedEventMs, null);
        l.retracted = true;
        return l;
    }

    public String status() {
        return retracted ? "RETRACTED" : "DECIDED";
    }

    public LabelEvent(String modelName, String entityId, long eventMs, double label, int labelVersion, long decidedEventMs,
                      String source) {
        this.modelName = modelName;
        this.entityId = entityId;
        this.eventMs = eventMs;
        this.label = label;
        this.labelVersion = labelVersion;
        this.decidedEventMs = decidedEventMs;
        this.source = source;
    }

    public String joinKey() {
        return modelName + "|" + entityId + "|" + eventMs;
    }
}
