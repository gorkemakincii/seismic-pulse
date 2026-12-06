package edu.hpdp.seismicpulse.uc2;

import java.util.ArrayList;
import java.util.List;

/** UC4 girdisi: PRELIMINARY anındaki aday ve ilk 3 istasyonu (trigger sırasıyla) ile trigger zamanları. */
public class PreliminaryEvent {
    public String candidateId;
    public long firstTriggerMs;
    public List<String> seeds = new ArrayList<>();
    public List<Long> triggerMs = new ArrayList<>();

    public PreliminaryEvent() {}
}
