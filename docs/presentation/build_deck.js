// Seismic Pulse — Track C presentation deck (pptxgenjs 3.12, structured: theme + layouts + sections).
//   npm install pptxgenjs@3.12.0
//   node docs/presentation/build_deck.js docs/presentation/seismic-pulse-trackC.pptx <apply_theme.js>
// apply_theme.js writes THEME's colours into the deck's theme part (any equivalent post-processor works; without it
// PowerPoint shows Office's stock palette). Numbers come from docs/report/report.md; speaker notes name the run_ids.
const path = require("path");
const pptxgen = require("pptxgenjs");
const { applyTheme } = require(process.argv[3]);

const REPO = path.join(__dirname, "..", "..");
const OUT = process.argv[2];
const img = (p) => path.join(REPO, p);

const THEME = {
  name: "Seismic Pulse",
  headFontFace: "Cambria",
  bodyFontFace: "Calibri",
  colors: {
    dk1: "1B1F24", lt1: "FFFFFF", dk2: "26343D", lt2: "EEF1F3",
    accent1: "D9481C", accent2: "1F7A8C", accent3: "E8A33D", accent4: "6B7A86",
    accent5: "3C8D5A", accent6: "8C2F39", hlink: "1F7A8C", folHlink: "6B7A86",
  },
};
const HEX = THEME.colors;

const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE"; // 13.33 x 7.5 in
pres.theme = { headFontFace: THEME.headFontFace, bodyFontFace: THEME.bodyFontFace };
pres.title = "Seismic Pulse — Track C";
const C = pres.SchemeColor;

// ---------------------------------------------------------------- layouts
pres.defineSlideMaster({
  title: "TITLE_DARK",
  background: { color: C.text2 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.8, y: 2.1, w: 11.7, h: 1.4, fontSize: 44, bold: true, color: C.background1, valign: "bottom", align: "left" }, text: "" } },
    { placeholder: { options: { name: "body", type: "body", x: 0.8, y: 3.6, w: 11.7, h: 1.0, fontSize: 20, color: C.background2 }, text: "" } },
  ],
});
pres.defineSlideMaster({
  title: "CONTENT",
  background: { color: C.background1 },
  margin: [0.5, 0.6, 0.6, 0.6],
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.6, y: 0.35, w: 12.1, h: 0.9, fontSize: 32, bold: true, color: C.text2, valign: "middle" }, text: "" } },
    { text: { text: "Seismic Pulse · Track C (Apache Flink)", options: { x: 0.6, y: 7.0, w: 6, h: 0.3, fontSize: 10, color: C.accent4 } } },
  ],
  slideNumber: { x: 12.2, y: 7.0, w: 0.6, h: 0.3, fontSize: 10, color: C.accent4, align: "right" },
});
pres.defineSlideMaster({
  title: "SECTION_DARK",
  background: { color: C.text2 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.6, y: 0.35, w: 12.1, h: 0.9, fontSize: 32, bold: true, color: C.background1, valign: "middle" }, text: "" } },
  ],
  slideNumber: { x: 12.2, y: 7.0, w: 0.6, h: 0.3, fontSize: 10, color: C.background2, align: "right" },
});

// ---------------------------------------------------------------- helpers
function card(slide, name, x, y, w, h, head, body, accent) {
  slide.addShape(pres.shapes.ROUNDED_RECTANGLE, {
    objectName: name, x, y, w, h, rectRadius: 0.08, fill: { color: C.background2 }, line: { color: C.background2 },
  });
  slide.addText(head, { objectName: name + " head", isTextBox: true, x: x + 0.25, y: y + 0.2, w: w - 0.5, h: 0.5, fontSize: 18, bold: true, color: accent, margin: 0 });
  slide.addText(body, { objectName: name + " body", isTextBox: true, x: x + 0.25, y: y + 0.75, w: w - 0.5, h: h - 0.95, fontSize: 14, color: C.text1, valign: "top", margin: 0, paraSpaceAfter: 4 });
}
function stat(slide, name, x, y, w, value, label, color) {
  slide.addText(value, { objectName: name, isTextBox: true, x, y, w, h: 0.9, fontSize: 40, bold: true, color, fontFace: THEME.headFontFace, margin: 0 });
  slide.addText(label, { objectName: name + " label", isTextBox: true, x, y: y + 0.9, w, h: 0.6, fontSize: 13, color: C.accent4, valign: "top", margin: 0 });
}
function bullets(items) {
  return items.map((t, i) => ({ text: t, options: { bullet: true, breakLine: i < items.length - 1 } }));
}

// ---------------------------------------------------------------- 1 title
pres.addSection({ title: "Intro" });
let s = pres.addSlide({ masterName: "TITLE_DARK", sectionTitle: "Intro" });
s.addText("Seismic Pulse — Track C", { placeholder: "title" });
s.addText("One Kafka log, one Flink job, replayed live and bounded: triggers, candidates, forecasts and early alerts for the 2019 Ridgecrest sequence", { placeholder: "body" });
s.addText("Görkem Ege Akıncı — 05220000315 · Mert Akyıldız — 05220000358 · 30 December 2026", {
  objectName: "names", isTextBox: true, x: 0.8, y: 6.2, w: 11.7, h: 0.5, fontSize: 14, color: C.accent3, margin: 0,
});
s.addNotes("Track C: Apache Flink 2.2.1 in Java. Everything shown is reproducible from the Kafka topics; every number names its run_id in experiment_runs.");

// ---------------------------------------------------------------- 2 what we built
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Intro" });
s.addText("Four use cases on one replayable log", { placeholder: "title" });
const ucs = [
  ["UC1 · Station triggers", "Reorder per channel by partition clock, STA/LTA on/off at 4.0 / 1.5, duplicates, too-late chunks, minute station health", C.accent1],
  ["UC2 · Candidates", "15 s / 150 km association, PRELIMINARY → CONFIRMED → matched to the catalog, REVISED on catalog revisions", C.accent2],
  ["UC3 · Forecasts", "140 cells × 6-hour slots, point-in-time features, P(M ≥ 3 in 7 days), labels decided at t + 14 d", C.accent5],
  ["UC4 · Early magnitude", "First 3 stations of a PRELIMINARY candidate → Pd, τc → M̂, alert if M̂ ≥ 4.0, latency budget", C.accent6],
];
ucs.forEach(([h, b, col], i) => card(s, `uc card ${i + 1}`, 0.6 + i * 3.1, 1.6, 2.85, 2.7, h, b, col));
s.addText("Shared ML platform: one model JSON format and one scoring function in Java and Python; training sets, model registry, delayed-label evaluation", {
  objectName: "ml platform", isTextBox: true, x: 0.6, y: 4.75, w: 12.1, h: 0.8, fontSize: 16, italic: true, color: C.text2, margin: 0,
});
s.addNotes("Spec section 4. All four run in one Flink job; the same jar runs live (Avro + Kafka outputs) and bounded (Parquet).");

// ---------------------------------------------------------------- 3 architecture
pres.addSection({ title: "Design" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Design" });
s.addText("Deployment: Docker Compose on one laptop", { placeholder: "title" });
const boxes = [
  ["Course producers", "waveform chunks (12 partitions, heartbeat per event-second) · catalog feed", 0.6, C.accent4],
  ["Kafka 4.1 (KRaft)", "seis.waveform.chunks · seis.catalog.feed · retention −1 = the replay log", 3.65, C.accent3],
  ["Flink 2.2.1 job", "UC1 → UC2 assoc → UC4; catalog → UC2 match, UC3; ML platform", 6.7, C.accent1],
  ["HDFS 3.4 + Hive 4.0.1", "live: Avro + Kafka outputs · bounded: Parquet · experiment_runs", 9.75, C.accent2],
];
boxes.forEach(([h, b, x, col], i) => {
  card(s, `arch box ${i + 1}`, x, 1.7, 2.75, 2.0, h, b, col);
  if (i < 3) s.addShape(pres.shapes.RIGHT_ARROW, { objectName: `arch arrow ${i + 1}`, x: x + 2.78, y: 2.52, w: 0.24, h: 0.35, fill: { color: C.accent4 }, line: { color: C.accent4 } });
});
s.addText(bullets([
  "Kappa: bounded = same job, bounded KafkaSource over the same offsets; only the sink format differs",
  "Python: training (bounded feature runs → uc3_train / uc4_train), course scorer, plots",
  "Checkpoints and savepoints on HDFS; HDFS output exactly-once, Kafka outputs at-least-once",
]), { objectName: "arch notes", isTextBox: true, x: 0.6, y: 4.1, w: 12.1, h: 1.8, fontSize: 16, color: C.text1, paraSpaceAfter: 6 });
s.addNotes("Report section 3. Every run writes one experiment_runs row with commit, rule/model versions and SHA-256, Kafka offsets, replay speed and offset, L.");

// ---------------------------------------------------------------- 4 spike lesson
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Design" });
s.addText("The spike set our main design rule", { placeholder: "title" });
stat(s, "spike before", 0.6, 1.7, 5.6, "840 chunks", "late only in the live run: \"too late\" judged against the global watermark with withIdleness(30 s)", C.accent1);
stat(s, "spike after", 0.6, 3.6, 5.6, "identical", "live = bounded after deciding \"too late\" on each partition's own clock (last heartbeat − L − 1 ms), idleness off", C.accent5);
s.addText(bullets([
  "The global watermark depends on how fast each partition is read — different live and bounded",
  "A partition's own clock depends only on its offset order — the same in both modes",
  "Every later live ↔ bounded comparison was identical up to the explained tail",
]), { objectName: "spike bullets", isTextBox: true, x: 6.8, y: 1.8, w: 5.9, h: 3.8, fontSize: 16, color: C.text1, paraSpaceAfter: 8 });
s.addNotes("Spike: Dev tier, 2019-07-06 03:00-03:20, jitter 0 and 5 s; runs spike-live-j0/j5 and spike-bounded-j0/j5.");

// ---------------------------------------------------------------- 5 UC1 + UC2
pres.addSection({ title: "Results" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Results" });
s.addText("UC1 and UC2 on the full tier: 40 stations, 14 days", { placeholder: "title" });
stat(s, "uc1 p", 0.6, 1.6, 2.9, "0.244", "UC1 precision vs P picks", C.accent1);
stat(s, "uc1 r", 3.6, 1.6, 2.9, "0.474", "UC1 recall; median trigger − pick 120 ms", C.accent1);
stat(s, "uc2 matched", 6.6, 1.6, 2.9, "0.372", "UC2 matched rate: 14 886 of 39 983 candidates (DISCARDED excluded)", C.accent2);
stat(s, "uc2 recall", 9.6, 1.6, 3.1, "0.815", "catalog recall, M ≥ 2.5 within 100 km", C.accent2);
s.addText(bullets([
  "Course scorer; live f6-live14b-v1 and bounded f6-bounded14-p2 score identically",
  "Reference methods give modest numbers: ~30 000 triggers a day form 1 793 candidates a day of ≥ 4 stations that match no catalog event, most of them during the aftershock sequence",
  "Hive: REVISED example 002a13753cf00ef3, late UNMATCHED → MATCHED 00380368f50805ca, busiest hour (07-06 05:00, not counting DISCARDED): 240 candidates, 0 live ↔ bounded differences",
]), { objectName: "uc12 bullets", isTextBox: true, x: 0.6, y: 3.3, w: 12.1, h: 3.0, fontSize: 16, color: C.text1, paraSpaceAfter: 8 });
s.addNotes("Dev-tier baseline (5 stations, 07-06): UC1 0.401/0.384, UC2 matched 0.902. The matched rate leaves out the 10 592 DISCARDED candidates (3 stations); every counted one has at least 4 stations. Unmatched candidates per hour: 16.9 in the 17 quiet hours before the M6.4, 74.7 over the 14 days (results/review-2026-12-27).");

// ---------------------------------------------------------------- 6 UC3
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Results" });
s.addText("UC3: forecasts beat the base rate", { placeholder: "title" });
s.addImage({ objectName: "ridgecrest plot", path: img("results/fixes-2026-12-05/uc3_ridgecrest_cell.png"), x: 0.6, y: 1.45, w: 7.4, h: 4.52, altText: "Ridgecrest cell forecast and n_7d, 4-17 July 2019" });
s.addTable([
  [{ text: "period", options: { bold: true } }, { text: "Brier skill", options: { bold: true } }],
  ["2018 validation", "0.287"],
  ["2019 test", "0.281"],
  ["live 07-04 → 12-31", "0.331"],
  ["v2 (log features), live", "0.411"],
], { objectName: "uc3 skill table", x: 8.4, y: 1.6, w: 4.3, colW: [2.7, 1.6], fontSize: 14, color: C.text1, border: { type: "solid", pt: 0.5, color: HEX.lt2 }, fill: { color: C.background1 } });
s.addText("v1 collapses to ~0 when n_7d passes 5 000 (raw rate_ratio_7d ≈ 2 700); v2 uses log features. v2's design saw 2019 — not a blind test.", {
  objectName: "uc3 note", isTextBox: true, x: 8.4, y: 4.4, w: 4.3, h: 1.7, fontSize: 14, color: C.text1, valign: "top", margin: 0,
});
s.addNotes("v1 skills from the course scorer (v2 0.411 from Hive on the same slots, f6-live14b-v2; course scorer 0.4105, f7-bounded14-v2); mature labels only, PENDING_LABEL never counted as 0. n_30d of three cells matches an independent Hive query.");

// ---------------------------------------------------------------- 7 UC4 latency + lead time
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Results" });
s.addText("UC4: alerts arrive before the S wave in 6 of 8 cities", { placeholder: "title" });
const cities = ["Ridgecrest", "Trona", "Barstow", "Bakersfield", "Lancaster", "San Bernardino", "Los Angeles", "Las Vegas"];
s.addChart(pres.charts.BAR, [
  { name: "M7.1 (L = 1 s)", labels: cities, values: [-2.66, -1.92, 23.49, 30.67, 29.19, 45.26, 48.95, 56.34] },
  { name: "M6.4 (L = 1 s)", labels: cities, values: [-7.25, -8.24, 15.68, 27.54, 23.49, 38.0, 42.9, 49.53] },
], {
  objectName: "lead time chart", x: 0.6, y: 1.4, w: 7.8, h: 5.3, barDir: "col", barGrouping: "clustered",
  chartColors: [HEX.accent1, HEX.accent4], showLegend: true, legendPos: "b", legendFontSize: 12, legendFontFace: "+mn-lt",
  showTitle: true, title: "Lead time per city (s), S at 3.5 km/s", titleFontSize: 14, titleFontFace: "+mn-lt", titleColor: HEX.dk2,
  catAxisLabelFontSize: 11, catAxisLabelFontFace: "+mn-lt", catAxisLabelColor: HEX.accent4, valAxisLabelFontSize: 11, valAxisLabelFontFace: "+mn-lt", valAxisLabelColor: HEX.accent4,
  valGridLine: { color: HEX.lt2, size: 0.5 }, catGridLine: { style: "none" },
});
stat(s, "uc4 e2e", 8.8, 1.6, 3.9, "1.16 s", "end-to-end latency p50 (p95 2.14 s), L = 1 s", C.accent1);
stat(s, "uc4 origin", 8.8, 3.2, 3.9, "8.2 s", "origin → alert for the M7.1; L = 5 s adds ~4 s to every city", C.accent1);
s.addText("Blind zone: Ridgecrest and Trona. M̂ saturates (M7.1 → 4.72): 3 s of P wave cannot size a large event. Same with the catalog in step (split UC2).", {
  objectName: "uc4 note", isTextBox: true, x: 8.8, y: 4.9, w: 3.9, h: 1.8, fontSize: 14, color: C.text1, valign: "top", margin: 0,
});
s.addNotes("Run f6-lat-m71-L1000 (M7.1) and f6-lat-m64-L1000 (M6.4). Two --speed 1 windows, L = 1 s and 5 s. MAE 0.253 on 2018, 0.941 over the 14 live days; 29 hits, 78 misses, 155 false alarms against catalog M >= 4 within 100 km. Why 78 misses: 50 matched but the model said below 4 (37 of them M 4.0-4.5), 27 with no matching candidate among overlapping aftershocks, 1 without a prediction. All three events of M >= 5.5 were alerted. Breakdown: report section 5.4, results/review-2026-12-27/uc4_misses.txt.");

// ---------------------------------------------------------------- 8 Kappa
pres.addSection({ title: "Experiments" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Experiments" });
s.addText("Kappa: replay agrees, and v2 runs beside v1", { placeholder: "title" });
card(s, "exp1 card", 0.6, 1.6, 5.9, 3.2, "Exp 1 · Reconciliation, 14 days",
  bullets([
    "f6-live14b-v1 ↔ f6-bounded14-p2 compared by deterministic keys in Hive",
    "0 unexplained differences: all of them are the live run's unfinished tail after its savepoint",
    "Course scorer: every metric equal except those touched by the tail",
  ]), C.accent2);
card(s, "exp3 card", 6.8, 1.6, 5.9, 3.2, "Exp 3 · v2 rule and model",
  bullets([
    "Rule: TRIGGER_ON at 3.5 instead of 4.0 → +13.8 % triggers; UC1 recall 0.474 → 0.496, precision 0.244 → 0.225",
    "Forecast v2 (log features, 7-day purge, new field lift): skill 0.331 → 0.411 (Hive and course scorer)",
    "Avro schema evolution: old files readable through the v2 table; roll back by pointing queries at v1",
  ]), C.accent5);
s.addNotes("Exp 3 ran as a parallel live job from offset 0 with its own consumer group, started 18 s after v1; that 14-day v2 run is compared in Hive. The course scorer scored v2 on the same 14 days with a bounded run, f7-bounded14-v2 (same trigger and candidate counts): UC2 catalog recall 0.815 → 0.831, matched rate 0.372 → 0.337; UC4 hits 29 → 32, false alarms 155 → 190; forecast skill 0.4105. A late v2 caught up one full-tier day in 49 s (exp3cu-v2).");

// ---------------------------------------------------------------- 9 robustness
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Experiments" });
s.addText("Robustness: late data, a killed worker, throughput", { placeholder: "title" });
stat(s, "exp2 stat", 0.6, 1.6, 3.8, "−96 %", "TRIGGER_ON when jitter 5 s > L 1 s, 31.5 % of chunks too late: −71 % at 5 stations with whole chunks, −99.99 % at the other 35", C.accent1);
stat(s, "exp4 stat", 0.6, 3.5, 3.8, "0 / 0", "lost / duplicated rows in HDFS after a TaskManager SIGKILL in the M7.1 hour; first output 27.7 s after the kill", C.accent5);
s.addChart(pres.charts.BAR, [{ name: "messages/s", labels: ["p = 1", "p = 2", "p = 4"], values: [186, 273, 315] }], {
  objectName: "throughput chart", x: 4.8, y: 1.5, w: 4.2, h: 4.6, barDir: "col", chartColors: [HEX.accent2], showLegend: false,
  showValue: true, dataLabelPosition: "outEnd", dataLabelFontSize: 11, dataLabelFontFace: "+mn-lt", dataLabelColor: HEX.dk2, dataLabelFormatCode: "0\"k\"",
  showTitle: true, title: "Bounded throughput, 14 days (messages/s)", titleFontSize: 14, titleFontFace: "+mn-lt", titleColor: HEX.dk2,
  catAxisLabelFontSize: 11, catAxisLabelFontFace: "+mn-lt", catAxisLabelColor: HEX.accent4, valAxisHidden: true,
  valGridLine: { style: "none" }, catGridLine: { style: "none" },
});
stat(s, "exp5 stat", 9.4, 1.6, 3.3, "7.2×", "smaller station health in Parquet than Avro", C.accent2);
stat(s, "exp5 query", 9.4, 3.5, 3.3, "4.9×", "faster Hive query (1.9× at equal file count: small files cost the rest)", C.accent2);
s.addNotes("Late data: the split follows the course chunker (30 whole chunks a minute at 5 stations, 60 pieces of 199 + 1 samples at 35); an association, not isolated in a controlled run. Recall over all picks 0.011 (the scorer prints 0.060 because it counts only stations with triggers). Runs exp2-j5-L1000 (late data), f6-exp4d (kill), f6-bounded14-p1/p2/p4 (throughput: 186 483 / 273 279 / 315 433 messages/s). Identical output at p = 1/2/4. Sub-linear scaling: UC2-UC4 are single-key operators, and Kafka, HDFS and Hive share the laptop.");

// ---------------------------------------------------------------- 10 honest limits
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Experiments" });
s.addText("What we would tell the next group", { placeholder: "title" });
card(s, "limit 1", 0.6, 1.6, 3.9, 2.4, "Catalog in step: fixed, measured", "One UC2 operator waited for the catalog watermark: in step, alerts were delayed up to 44 s. Split UC2: same decisions and latency.", C.accent1);
card(s, "limit 2", 4.7, 1.6, 3.9, 2.4, "Modest reference models", "UC1 recall 0.47, UC4 underestimates large events by 2–2.4 units, UC3 v1 collapses outside its range.", C.accent3);
card(s, "limit 3", 8.8, 1.6, 3.9, 2.4, "Course chunker", "199 + 1-sample chunks at 35 of 40 stations: 59.3 M messages instead of ~24 M; we treat the pieces as contiguous.", C.accent4);
card(s, "limit 4", 0.6, 4.3, 3.9, 2.4, "v2: parallel, catch-up at 1 day", "14 days ran side by side; a late v2 caught up one full-tier day in 49 s; the scorer's 14-day v2 run is bounded, not live.", C.accent2);
card(s, "limit 5", 4.7, 4.3, 3.9, 2.4, "Small files", "One file per checkpoint and partition: 12 321 files from the 14-day live run, 786 of station health; no compaction.", C.accent5);
card(s, "limit 6", 8.8, 4.3, 3.9, 2.4, "One laptop", "Latency only at --speed 1 in two windows; Kafka, HDFS, Hive and Flink share 20 cores.", C.accent6);
s.addNotes("Report section 10 lists all limits with evidence; docs/report_notes.md has the design rationale.");

// ---------------------------------------------------------------- 11 demo
pres.addSection({ title: "Demo" });
s = pres.addSlide({ masterName: "SECTION_DARK", sectionTitle: "Demo" });
s.addText("Live demo: six minutes around the M7.1", { placeholder: "title" });
const steps = [
  ["1", "Replay", "course producer writes 03:17–03:23 UTC, 40 stations, --speed 4, into a fresh topic"],
  ["2", "Stream", "live job UC1 + UC2 + UC4; triggers, candidate states and alerts arrive on Kafka"],
  ["3", "Stop", "producer ends → job stops with a savepoint, Hive partitions repaired"],
  ["4", "Query", "three Hive queries show the same run's rows from the Avro tables"],
];
steps.forEach(([n, h, b], i) => {
  const y = 1.6 + i * 1.15;
  s.addShape(pres.shapes.OVAL, { objectName: `step ${n} circle`, x: 0.8, y, w: 0.8, h: 0.8, fill: { color: C.accent1 }, line: { color: C.accent1 } });
  s.addText(n, { objectName: `step ${n} number`, isTextBox: true, x: 0.8, y, w: 0.8, h: 0.8, fontSize: 24, bold: true, color: C.background1, align: "center", valign: "middle", margin: 0 });
  s.addText(h, { objectName: `step ${n} head`, isTextBox: true, x: 1.9, y: y + 0.02, w: 4.5, h: 0.4, fontSize: 18, bold: true, color: C.background1, margin: 0 });
  s.addText(b, { objectName: `step ${n} body`, isTextBox: true, x: 1.9, y: y + 0.42, w: 4.8, h: 0.6, fontSize: 13, color: C.background2, valign: "top", margin: 0 });
});
s.addImage({ objectName: "demo screenshot", path: img("docs/report/img/demo_hive.png"), x: 7.6, y: 1.5, w: 4.37, h: 5.27, altText: "Hive output of the rehearsal demo run" });
s.addText("bash scripts/demo.sh <new_run_id>", { objectName: "demo command", isTextBox: true, x: 0.8, y: 6.3, w: 6.0, h: 0.5, fontSize: 16, fontFace: "Courier New", color: C.accent3, margin: 0 });
s.addNotes("Fallback if the cluster misbehaves: results/demo-demo-prova2 has the rehearsal console, stream and Hive output. Pre-demo checklist is in the header of scripts/demo.sh.");

(async () => {
  await pres.writeFile({ fileName: OUT });
  await applyTheme(OUT, THEME);
  console.log("written", OUT);
})();
