package edu.hpdp.seismicpulse.ml;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * Ortak gecikmeli etiket join'i (spec §4.5): anahtar (model_name, entity_id, event_ms). Bir tahmin, etiketi gelince
 * ve etiket her değiştiğinde (yeni labelVersion) yeniden değerlendirilir. Çıktı, gelme sırasından bağımsız olarak
 * her (tahmin sürümü, etiket sürümü) çifti için bir değerlendirme satırıdır → live = bounded.
 * Tahminler yeniden yazılmaz: aynı model sürümünün ikinci tahmini yok sayılır. Durum, event_ms + saklama süresinde silinir.
 */
public class DelayedLabelJoin extends KeyedCoProcessFunction<String, PredictionEvent, LabelEvent, DelayedLabelJoin.Evaluation> {

    public static class Evaluation implements Serializable {
        public PredictionEvent prediction;
        public LabelEvent label;

        public Evaluation() {}

        Evaluation(PredictionEvent p, LabelEvent l) {
            prediction = p;
            label = l;
        }
    }

    /** Saf mantık (test edilebilir). */
    public static class JoinState implements Serializable {
        public ArrayList<PredictionEvent> predictions = new ArrayList<>();
        public ArrayList<LabelEvent> labels = new ArrayList<>();

        public List<Evaluation> onPrediction(PredictionEvent p) {
            for (PredictionEvent q : predictions) if (q.modelVersion.equals(p.modelVersion)) return List.of();
            predictions.add(p);
            List<Evaluation> out = new ArrayList<>();
            for (LabelEvent l : labels) out.add(new Evaluation(p, l));
            return out;
        }

        public List<Evaluation> onLabel(LabelEvent l) {
            for (LabelEvent m : labels) if (m.labelVersion == l.labelVersion) return List.of();
            labels.add(l);
            List<Evaluation> out = new ArrayList<>();
            for (PredictionEvent p : predictions) out.add(new Evaluation(p, l));
            return out;
        }
    }

    private final long retentionMs;
    private transient ValueState<JoinState> state;

    public DelayedLabelJoin(long retentionMs) {
        this.retentionMs = retentionMs;
    }

    @Override
    public void open(OpenContext ctx) {
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("ml-join", JoinState.class));
    }

    private JoinState get(long eventMs, Context ctx) throws Exception {
        JoinState s = state.value();
        if (s == null) {
            s = new JoinState();
            ctx.timerService().registerEventTimeTimer(eventMs + retentionMs);
        }
        return s;
    }

    @Override
    public void processElement1(PredictionEvent p, Context ctx, Collector<Evaluation> out) throws Exception {
        JoinState s = get(p.eventMs, ctx);
        s.onPrediction(p).forEach(out::collect);
        state.update(s);
    }

    @Override
    public void processElement2(LabelEvent l, Context ctx, Collector<Evaluation> out) throws Exception {
        JoinState s = get(l.eventMs, ctx);
        s.onLabel(l).forEach(out::collect);
        state.update(s);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<Evaluation> out) {
        state.clear();
    }
}
