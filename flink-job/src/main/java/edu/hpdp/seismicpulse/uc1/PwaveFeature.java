package edu.hpdp.seismicpulse.uc1;

/**
 * UC4 girdisi: bir istasyonun TRIGGER_ON'undan sonraki 3 s'lik P penceresinin özellikleri (kursun Dsp.pdTauc'u).
 * Anahtar (seedId, triggerMs) = UC1 trigger'ı. Duvar saatleri yalnız gecikme ölçümü içindir.
 */
public class PwaveFeature {
    public String seedId;
    public long triggerMs;
    /** Tepe yer değiştirme (m). */
    public double pd;
    /** Baskın periyot (s). */
    public double tauc;
    /** Pencereyi tamamlayan chunk'ın UC1'e gelişi. */
    public long arrivalWallMs;
    /** Pencere tamamlanıp özellik hesaplandığı an. */
    public long readyWallMs;

    public PwaveFeature() {}

    public PwaveFeature(String seedId, long triggerMs, double pd, double tauc, long arrivalWallMs, long readyWallMs) {
        this.seedId = seedId;
        this.triggerMs = triggerMs;
        this.pd = pd;
        this.tauc = tauc;
        this.arrivalWallMs = arrivalWallMs;
        this.readyWallMs = readyWallMs;
    }

    public String key() {
        return seedId + "|" + triggerMs;
    }
}
