"""Seismic Pulse rapor denetimi (çevrimdışı).

Çalıştırma:
    /home/user/seismic-pulse/.venv/bin/python -m pytest tests/report -q
    python -m unittest discover -s tests/report -v        (pytest yoksa)

Başarısız bir test bir BULGUDUR (rapor ile kanıt/spec arasında fark); testleri geçirmek için rapor ya da kanıtlar
değiştirilmemelidir. Kullanıcıya kalan işler (isim/öğrenci no, zip) `skip` ile görünür: `pytest -rs`.
Gereksinim belgesi: docs/audit/report_audit_requirements.md.
"""
import glob
import re
import shutil
import subprocess
import unittest
from pathlib import Path

from audit_common import (
    DEN4, F6, FIX, RESULTS, NUM, NUMB, ROOT, REPORT_PATH, find_section, hive_find, hive_first_col, hive_tables,
    J, jv, line_of, num, read, repo_files, report_text, rules, run_row, run_seconds, experiment_runs,
    tol_for,
)

R = report_text()

# ------------------------------------------------------------------------------------------------ kaynak yolları
EXP1 = "results/faz6-full-2026-12-05/exp1/"
A_UC1 = EXP1 + "scorer_f6-live14b-v1_uc1.json"
A_234 = EXP1 + "scorer_f6-live14b-v1_uc234.json"
A_B = EXP1 + "scorer_f6-bounded14-p2.json"
DEV_U1 = "results/faz2-dev-2026-12-04/dev-uc1-bounded-2/scorer.json"
DEV_U2L = "results/faz3-dev-2026-12-04/dev-uc2-live-2/scorer.json"
DEV_U2B = "results/faz3-dev-2026-12-04/dev-uc2-bounded-2/scorer.json"
UC3S = "results/fixes-2026-12-05/uc3-score-v1c/scorer.json"
UC3LIVE = "results/fixes-2026-12-05/uc3-live-3/scorer.json"
UC3W18 = "results/fixes-2026-12-05/uc3-bounded-w18/scorer.json"
UC4EVAL = "results/fixes-2026-12-05/uc4-eval-2018/scorer.json"
BUDGET = "results/faz6-full-2026-12-05/latency/budget.json"
REG = "results/fixes-2026-12-05/uc4_train_v1_register.json"
PLOTS = "results/fixes-2026-12-05/uc3_plots.json"
E1H = EXP1 + "hive_exp1_reconcile.txt"
E2H = "results/faz6-full-2026-12-05/exp2/hive_exp2.txt"
E3H = "results/faz6-full-2026-12-05/exp3_v2/hive_exp3.txt"
E3S = "results/faz6-full-2026-12-05/exp3_v2/hive_exp3_states.txt"
E4H = "results/faz6-full-2026-12-05/exp4/f6-exp4d/hive_exp4.txt"
E4KILL = "results/faz6-full-2026-12-05/exp4/%s/kill.log"
E5 = "results/faz6-full-2026-12-05/exp5/"


def lat(run):
    return "results/faz6-full-2026-12-05/latency/%s/scorer.json" % run


def e2(run):
    return "results/denetim4-2026-12-06/exp2_scorer/scorer_%s.json" % run


def S(rel, *path):
    return lambda: jv(rel, *path)


def cell(rows, run, col):
    def g():
        for t in hive_tables(rows):
            for r in t:
                if r.get("run_id") == run and col in r:
                    return float(r[col])
        raise KeyError("%s: %s has no column %s" % (rows, run, col))
    return g


# ------------------------------------------------------------------------------------------------ hesaplanan kaynak değerleri
def _kill(run, key):
    txt = read(E4KILL % run)
    if key == "first_out":
        return int(re.search(r"kill → ilk çıktı (\d+) ms", txt).group(1)) / 1000.0
    kill = int(re.search(r"kill \(VM saati\): (\d+) ms", txt).group(1))
    if key == "tm_back":
        return (int(re.search(r"yeniden başladı \(VM saati\): (\d+) ms", txt).group(1)) - kill) / 1000.0
    st = eval(re.search(r"REST durum zamanları: (\{.*\})", txt).group(1))  # noqa: S307 (kendi kanıt dosyamız)
    if key == "restarting":
        return (st["RESTARTING"] - kill) / 1000.0
    if key == "running":
        return (st["RUNNING"] - kill) / 1000.0
    if key == "dups":
        return int(re.search(r"sonrası \d+ kayıt, (\d+) tekrar", txt).group(1))
    if key == "after":
        return int(re.search(r"sonrası (\d+) kayıt", txt).group(1))
    raise KeyError(key)


def _runbytes(name, field):
    for ln in read(E5 + "run_bytes.txt").splitlines():
        if ln.startswith(name + " "):
            return float(re.search(field + r"=(\d+)", ln).group(1))
    raise KeyError(name)


def _qtime(label):
    txt = read(E5 + "isolated/query_times.txt")
    vals = [int(x) for x in re.findall(r"^%s deneme=\d+ süre_ms=(\d+)" % label, txt, re.M)]
    base = [int(x) for x in re.findall(r"^taban deneme=\d+ süre_ms=(\d+)", txt, re.M)]
    return (sum(vals) / len(vals) - sum(base) / len(base)) / 1000.0


def _nfiles(name):
    return len([l for l in read(E5 + name).splitlines() if l.strip()])


def _merged_bytes():
    return float(re.search(r"^\s*1\s+97\s+(\d+)\s", read(E5 + "isolated/copy.txt"), re.M).group(1))


def _total_msgs():
    return float(re.search(r": (\d+) =", read(EXP1 + "canonical_topic_offsets.txt")).group(1))


def _secs(run):
    return float(round(run_seconds(run)))


def _toolate_pct():
    tl, ch = cell(E2H, "exp2-j5-L1000", "too_late")(), cell(E2H, "exp2-j5-L1000", "chunks")()
    return 100.0 * tl / (tl + ch)


def _trigger_drop_pct():
    on_j0 = cell(E2H, "exp2-j0-L1000", "trigger_on")()
    on_j5 = cell(E2H, "exp2-j5-L1000", "trigger_on")()
    return 100.0 * (on_j5 - on_j0) / on_j0


def _v2_trigger_pct():
    a = float(hive_find(E3H, run_id="f6-live14b-v1", rule_version="v1")["on_n"])
    b = float(hive_find(E3H, run_id="f6-live14b-v2", rule_version="v2")["on_n"])
    return 100.0 * (b - a) / a


def _state(rule_run, state):
    for t in hive_tables(E3S):
        for r in t:
            if r.get("run_id") == rule_run and r.get("state") == state:
                return float(r["n"])
    raise KeyError((rule_run, state))


def _mae_n(run):
    """Scorer'ın UC4 MAE'sinin paydası: katalogla eşleşen tahminler (results/final-check-2026-12-26/)."""
    return lambda: int(re.search(run + r": predictions \d+, matched \(MAE denominator\) (\d+)",
                                 read("results/final-check-2026-12-26/denominators.txt")).group(1))


def _lift(model, ver, col):
    r = hive_find(E3H, model_name=model, model_version=ver)
    v = r[col]
    return float(v)


def _lead(run, event_key, city, scale=1.0):
    return lambda: jv(lat(run), "uc4", "v1", "lead_time_s", event_key, city)


def _lead_diff(l1, l5, key, city):
    return lambda: jv(lat(l1), "uc4", "v1", "lead_time_s", key, city) - jv(lat(l5), "uc4", "v1", "lead_time_s", key, city)


def _budget(run, key):
    return lambda: jv(BUDGET, run)[0]["s"][key]


def _pred(run):
    return lambda: jv(BUDGET, run)[0]["prediction"]


def _cal2019_min():
    return None


def _reg_out(mag, key):
    def g():
        o = jv(REG, "events_by_magnitude_and_outcome", mag)
        return float(o.get(key, 0))
    return g


def _reg_without(mag, idx):
    def g():
        a, b = jv(REG, "events_without_training_row_by_magnitude", mag).split("/")
        return float((a, b)[idx])
    return g


def _calc_ratio(num_fn, den_fn):
    return lambda: num_fn() / den_fn()


def _plot_slot(slot, key):
    def g():
        for r in jv(PLOTS, "ridgecrest"):
            if r["slot"].startswith(slot):
                return r[key]
        raise KeyError(slot)
    return g


# ------------------------------------------------------------------------------------------------ iddia tablosu


class Claim:
    """Rapordaki bir ifade (regex) -> kaynak dosya değeri.

    checks: (grup no, etiket, kaynak_fn, ölçek, mod). mod: 'round' (raporun yuvarlaması kadar tolerans) | 'exact'.
    """

    def __init__(self, cid, desc, pattern, checks):
        self.cid, self.desc, self.pattern, self.checks = cid, desc, pattern, checks


def ck(g, label, fn, scale=1.0, mode="round"):
    return (g, label, fn, scale, mode)


def _row(label_re, n, extra_tail=""):
    return r"\| " + label_re + r"\s*\| " + r" \| ".join([NUMB] * n) + extra_tail


CLAIMS = []


def add(cid, desc, pattern, *checks):
    CLAIMS.append(Claim(cid, desc, pattern, list(checks)))


# --- UC1 ---
add("C01_uc1_summary", "Özet satırı: UC1 precision/recall/medyan (tam tier ve Dev)",
    r"precision " + NUM + r", recall " + NUM + r", trigger . pick median " + NUM + r" ms \(" + NUM + r" / " + NUM + r" / " + NUM + r" ms\)",
    ck(1, "full precision", S(A_UC1, "uc1", "precision")), ck(2, "full recall", S(A_UC1, "uc1", "recall")),
    ck(3, "full median ms", S(A_UC1, "uc1", "trigger_minus_pick_ms", "median")),
    ck(4, "dev precision", S(DEV_U1, "uc1", "precision")), ck(5, "dev recall", S(DEV_U1, "uc1", "recall")),
    ck(6, "dev median ms", S(DEV_U1, "uc1", "trigger_minus_pick_ms", "median")))
add("C02_uc1_full_table", "§5.1 tablosu: f6-live14b-v1 satırı (TRIGGER_ON, picks, matched, P, R, medyan, p95)",
    r"\| \*\*f6-live14b-v1\*\* \(= f6-bounded14-p2\), 40 stations, 14 days \| " + NUM + r" \| " + NUM + r" \| " + NUM
    + r" \| \*\*" + NUM + r"\*\* \| \*\*" + NUM + r"\*\* \| " + NUM + r" ms / " + NUM + r" ms \|",
    ck(1, "TRIGGER_ON", S(A_UC1, "uc1", "triggers")), ck(2, "picks", S(A_UC1, "uc1", "picks")),
    ck(3, "matched", S(A_UC1, "uc1", "matched")), ck(4, "precision", S(A_UC1, "uc1", "precision")),
    ck(5, "recall", S(A_UC1, "uc1", "recall")), ck(6, "median ms", S(A_UC1, "uc1", "trigger_minus_pick_ms", "median")),
    ck(7, "p95 ms", S(A_UC1, "uc1", "trigger_minus_pick_ms", "p95")))
add("C03_uc1_dev_table", "§5.1 tablosu: dev-uc1-bounded-2 satırı",
    r"\| dev-uc1-bounded-2 \(Dev baseline\), 5 stations, 07-06 \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM
    + r" \| " + NUM + r" \| " + NUM + r" ms / " + NUM + r" ms \|",
    ck(1, "TRIGGER_ON", S(DEV_U1, "uc1", "triggers")), ck(2, "picks", S(DEV_U1, "uc1", "picks")),
    ck(3, "matched", S(DEV_U1, "uc1", "matched")), ck(4, "precision", S(DEV_U1, "uc1", "precision")),
    ck(5, "recall", S(DEV_U1, "uc1", "recall")), ck(6, "median", S(DEV_U1, "uc1", "trigger_minus_pick_ms", "median")),
    ck(7, "p95", S(DEV_U1, "uc1", "trigger_minus_pick_ms", "p95")))
add("C04_uc1_health", "§5 tablosu: station_health satırı/duplicates/too-late/gap saniye (live ve bounded)",
    r"\| UC1 \| station health rows / duplicates / too-late / gap seconds \| " + NUM + r" \(bounded " + NUM + r"\) / " + NUM
    + r" / " + NUM + r" / " + NUM + r" \|",
    ck(1, "live rows", S(A_UC1, "station_health", "rows")), ck(2, "bounded rows", S(A_B, "station_health", "rows")),
    ck(3, "duplicates", S(A_UC1, "station_health", "duplicates")), ck(4, "too late", S(A_UC1, "station_health", "chunks_too_late")),
    ck(5, "gap seconds", S(A_UC1, "station_health", "gap_seconds")))

# --- UC2 ---
add("C05_uc2_summary", "Özet satırı: UC2 matched/false per day/DISCARDED/time-to-match (tam tier ve Dev)",
    r"\| " + NUM + r" / " + NUM + r" / " + NUM + r" / " + NUM + r" s \(" + NUM + r" / " + NUM + r" / " + NUM + r" / " + NUM + r" s\) \|",
    ck(1, "full matched", S(A_234, "uc2", "matched_rate")), ck(2, "full false/day", S(A_234, "uc2", "false_candidates_per_day")),
    ck(3, "full DISCARDED", S(A_234, "uc2", "discarded_share")), ck(4, "full ttm median", S(A_234, "uc2", "time_to_match_s", "median")),
    ck(5, "dev matched", S(DEV_U2B, "uc2", "matched_rate")), ck(6, "dev false/day", S(DEV_U2B, "uc2", "false_candidates_per_day")),
    ck(7, "dev DISCARDED", S(DEV_U2B, "uc2", "discarded_share")), ck(8, "dev ttm median", S(DEV_U2B, "uc2", "time_to_match_s", "median")))
add("C06_uc2_full_live", "§5.2 tablosu: f6-live14b-v1 (aday, DISCARDED, matched, false/gün, ttm)",
    r"\| \*\*f6-live14b-v1\*\*, 40 stations, 14 days \| " + NUM + r" \| " + NUM + r" \| \*\*" + NUM + r"\*\* \| \*\*" + NUM
    + r"\*\* \| " + NUM + r" s / " + NUM + r" s \|",
    ck(1, "candidates", S(A_234, "uc2", "candidates")), ck(2, "DISCARDED", S(A_234, "uc2", "discarded_share")),
    ck(3, "matched", S(A_234, "uc2", "matched_rate")), ck(4, "false/day", S(A_234, "uc2", "false_candidates_per_day")),
    ck(5, "ttm median", S(A_234, "uc2", "time_to_match_s", "median")), ck(6, "ttm p95", S(A_234, "uc2", "time_to_match_s", "p95")))
add("C07_uc2_full_bounded", "§5.2 tablosu: f6-bounded14-p2",
    r"\| f6-bounded14-p2 \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" s / " + NUM + r" s \|",
    ck(1, "candidates", S(A_B, "uc2", "candidates")), ck(2, "DISCARDED", S(A_B, "uc2", "discarded_share")),
    ck(3, "matched", S(A_B, "uc2", "matched_rate")), ck(4, "false/day", S(A_B, "uc2", "false_candidates_per_day")),
    ck(5, "ttm median", S(A_B, "uc2", "time_to_match_s", "median")), ck(6, "ttm p95", S(A_B, "uc2", "time_to_match_s", "p95")))
add("C08_uc2_dev_live", "§5.2 tablosu: dev-uc2-live-2",
    r"\| dev-uc2-live-2 \(Dev baseline\), 5 stations, 07-06 \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" s / " + NUM + r" s \|",
    ck(1, "candidates", S(DEV_U2L, "uc2", "candidates")), ck(2, "DISCARDED", S(DEV_U2L, "uc2", "discarded_share")),
    ck(3, "matched", S(DEV_U2L, "uc2", "matched_rate")), ck(4, "false/day", S(DEV_U2L, "uc2", "false_candidates_per_day")),
    ck(5, "ttm median", S(DEV_U2L, "uc2", "time_to_match_s", "median")), ck(6, "ttm p95", S(DEV_U2L, "uc2", "time_to_match_s", "p95")))
add("C09_uc2_dev_bounded", "§5.2 tablosu: dev-uc2-bounded-2",
    r"\| dev-uc2-bounded-2 \(Dev baseline\) \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" s / " + NUM + r" s \|",
    ck(1, "candidates", S(DEV_U2B, "uc2", "candidates")), ck(2, "DISCARDED", S(DEV_U2B, "uc2", "discarded_share")),
    ck(3, "matched", S(DEV_U2B, "uc2", "matched_rate")), ck(4, "false/day", S(DEV_U2B, "uc2", "false_candidates_per_day")),
    ck(5, "ttm median", S(DEV_U2B, "uc2", "time_to_match_s", "median")), ck(6, "ttm p95", S(DEV_U2B, "uc2", "time_to_match_s", "p95")))
add("C10_uc2_recall_ttm_table", "§5 tablosu: katalog recall + time-to-match (live ve bounded)",
    r"catalog recall \(M ≥ 2\.5 within 100 km\) / time-to-match median, p95 \| " + NUM + r" / " + NUM + r" s, " + NUM + r" s \(bounded " + NUM + r" s, " + NUM + r" s\)",
    ck(1, "recall", S(A_234, "uc2", "catalog_recall_m2_5_within_100km")), ck(2, "live median", S(A_234, "uc2", "time_to_match_s", "median")),
    ck(3, "live p95", S(A_234, "uc2", "time_to_match_s", "p95")), ck(4, "bounded median", S(A_B, "uc2", "time_to_match_s", "median")),
    ck(5, "bounded p95", S(A_B, "uc2", "time_to_match_s", "p95")))
add("C11_uc2_group_agreement", "§6.1: grup eşleşmesi scorer ile uyum (live/bounded)",
    r"\(" + NUM + r" live, " + NUM + r" bounded\)",
    ck(1, "live agreement", S(A_234, "uc2", "group_matches_agreeing_with_official")),
    ck(2, "bounded agreement", S(A_B, "uc2", "group_matches_agreeing_with_official")))

# --- UC3 ---
add("C12_uc3_summary", "Özet satırı: Brier skill 2018 / 2019 / live pencere",
    r"\| " + NUM + r" / " + NUM + r" \(live window: " + NUM + r", uc3-live-3\)",
    ck(1, "skill 2018", S(UC3S, "uc3", "v1/2018", "brier_skill")), ck(2, "skill 2019", S(UC3S, "uc3", "v1/2019", "brier_skill")),
    ck(3, "skill live", S(UC3LIVE, "uc3", "v1/2019", "brier_skill")))
add("C13_uc3_2018", "§5.3 tablosu: uc3-score-v1c 2018 (n, Brier, base, skill)",
    r"\| uc3-score-v1c \| 2018 \(validation year\) \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| \*\*" + NUM + r"\*\* \|",
    ck(1, "n", S(UC3S, "uc3", "v1/2018", "n")), ck(2, "Brier", S(UC3S, "uc3", "v1/2018", "brier")),
    ck(3, "base-rate Brier", S(UC3S, "uc3", "v1/2018", "brier_base_rate")), ck(4, "skill", S(UC3S, "uc3", "v1/2018", "brier_skill")))
add("C14_uc3_2019", "§5.3 tablosu: uc3-score-v1c 2019",
    r"\| uc3-score-v1c \| 2019 \(test year\) \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| \*\*" + NUM + r"\*\* \|",
    ck(1, "n", S(UC3S, "uc3", "v1/2019", "n")), ck(2, "Brier", S(UC3S, "uc3", "v1/2019", "brier")),
    ck(3, "base-rate Brier", S(UC3S, "uc3", "v1/2019", "brier_base_rate")), ck(4, "skill", S(UC3S, "uc3", "v1/2019", "brier_skill")))
add("C15_uc3_live", "§5.3 tablosu: uc3-live-3",
    r"\| uc3-live-3 \(official live run, warm-up from 2019-06-04\) \| 2019-07-04 → 12-31 \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \|",
    ck(1, "n", S(UC3LIVE, "uc3", "v1/2019", "n")), ck(2, "Brier", S(UC3LIVE, "uc3", "v1/2019", "brier")),
    ck(3, "base-rate Brier", S(UC3LIVE, "uc3", "v1/2019", "brier_base_rate")), ck(4, "skill", S(UC3LIVE, "uc3", "v1/2019", "brier_skill")))
add("C16_uc3_w18", "§5.3 tablosu: uc3-bounded-w18",
    r"\| uc3-bounded-w18 \(variant: catalog state from 2018-07-04\) \| 2019-07-04 → 12-31 \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \|",
    ck(1, "n", S(UC3W18, "uc3", "v1/2019", "n")), ck(2, "Brier", S(UC3W18, "uc3", "v1/2019", "brier")),
    ck(3, "base-rate Brier", S(UC3W18, "uc3", "v1/2019", "brier_base_rate")), ck(4, "skill", S(UC3W18, "uc3", "v1/2019", "brier_skill")))
add("C17_uc3_scorer_table", "§5 tablosu: UC3 live tahminleri n / Brier / base / skill",
    r"\| UC3 \| forecast_m3_7d v1, live forecasts[^|]*\| " + NUM + r" / " + NUM + r" / " + NUM + r" / " + NUM + r" \|",
    ck(1, "n", S(A_234, "uc3", "v1/2019", "n")), ck(2, "Brier", S(A_234, "uc3", "v1/2019", "brier")),
    ck(3, "base", S(A_234, "uc3", "v1/2019", "brier_base_rate")), ck(4, "skill", S(A_234, "uc3", "v1/2019", "brier_skill")))
add("C18_uc3_n30d", "§5.3: üç hücrenin n_30d'si = bağımsız Hive sorgusu (Flink değeri ve Hive değeri)",
    r"34\.0_-117\.0: " + NUM + r" = " + NUM + r"; 35\.5_-118\.0: " + NUM + r" = " + NUM + r"; 35\.5_-117\.5: " + NUM + r" = " + NUM,
    ck(1, "34.0_-117.0 flink", lambda: float(hive_find("results/faz6-full-2026-12-05/acceptance/hive_uc3_n30d_full.txt", **{"p.region_cell": "34.0_-117.0"})["n_30d_flink"])),
    ck(2, "34.0_-117.0 hive", lambda: float(hive_find("results/faz6-full-2026-12-05/acceptance/hive_uc3_n30d_full.txt", **{"p.region_cell": "34.0_-117.0"})["n_30d_hive"])),
    ck(3, "35.5_-118.0 flink", lambda: float(hive_find("results/faz6-full-2026-12-05/acceptance/hive_uc3_n30d_full.txt", **{"p.region_cell": "35.5_-118.0"})["n_30d_flink"])),
    ck(4, "35.5_-118.0 hive", lambda: float(hive_find("results/faz6-full-2026-12-05/acceptance/hive_uc3_n30d_full.txt", **{"p.region_cell": "35.5_-118.0"})["n_30d_hive"])),
    ck(5, "35.5_-117.5 flink", lambda: float(hive_find("results/faz6-full-2026-12-05/acceptance/hive_uc3_n30d_full.txt", **{"p.region_cell": "35.5_-117.5"})["n_30d_flink"])),
    ck(6, "35.5_-117.5 hive", lambda: float(hive_find("results/faz6-full-2026-12-05/acceptance/hive_uc3_n30d_full.txt", **{"p.region_cell": "35.5_-117.5"})["n_30d_hive"])))
add("C19_uc3_ridgecrest_before_m64", "§5.3 Ridgecrest paragrafı: M6.4 öncesi slot (2019-07-04 12:00): tahmin 0.011, base 0.050, n_7d=1",
    r"one event in 7 days,\s+three in 30[\s\S]{0,400}?forecast " + NUM + r", below the base rate " + NUM,
    ck(1, "forecast", _plot_slot("2019-07-04T12", "prediction")), ck(2, "base rate", _plot_slot("2019-07-04T12", "baseline")))
add("C20_uc3_ridgecrest_n7d", "§5.3 Ridgecrest paragrafı: M6.4–M7.1 arası n_7d 54 -> 1 149 (slot 07-04 18:00 ve 07-06 00:00)",
    r"n_7d rose from " + NUM + r" to " + NUM,
    ck(1, "n_7d 07-04 18:00", _plot_slot("2019-07-04T18", "n_7d")), ck(2, "n_7d 07-06 00:00", _plot_slot("2019-07-06T00", "n_7d")))

# --- UC4 ---
add("C21_uc4_summary_mae", "Özet satırı: MAE 2018 / 2019 live; M6.4 ve M7.1 saatleri",
    r"\| " + NUM + r" / " + NUM + r" \(M6\.4, M7\.1 hours: " + NUM + r", " + NUM + r"\) \|",
    ck(1, "MAE 2018", S(UC4EVAL, "uc4", "v1", "mae_magnitude")), ck(2, "MAE 14 gün", S(A_234, "uc4", "v1", "mae_magnitude")),
    ck(3, "MAE M6.4 saati", S(lat("f6-lat-m64-L1000"), "uc4", "v1", "mae_magnitude")),
    ck(4, "MAE M7.1 saati", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "mae_magnitude")))
add("C22_uc4_summary_latency", "Özet satırı: uçtan uca p50/p95 (M7.1, L=1 s) ve origin -> alert",
    r"\| " + NUM + r" s / " + NUM + r" s; origin → alert " + NUM + r" s \(M7\.1\)",
    ck(1, "p50 s", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "end_to_end_latency_ms", "median"), 0.001),
    ck(2, "p95 s", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "end_to_end_latency_ms", "p95"), 0.001),
    ck(3, "origin->alert s", _budget("f6-lat-m71-L1000", "toplam_origin_to_alert")))
add("C23_uc4_hits_summary", "Özet satırı: UC4 hits/misses/false alarms (14 gün)",
    r"UC4 hits / misses / false alarms, full tier 14 days \| [^|]*\| " + NUM + r" / " + NUM + r" / " + NUM + r" \|",
    ck(1, "hits", S(A_234, "uc4", "v1", "hits")), ck(2, "misses", S(A_234, "uc4", "v1", "misses")),
    ck(3, "false alarms", S(A_234, "uc4", "v1", "false_alarms")))
add("C24_uc4_table_scorer", "§5 tablosu: UC4 predictions / MAE / hits / misses / FA",
    r"\| UC4 \| eew_magnitude v1: predictions / MAE / hits / misses / false alarms \| " + NUM + r" / " + NUM + r" / " + NUM + r" / " + NUM + r" / " + NUM + r" \|",
    ck(1, "predictions", S(A_234, "uc4", "v1", "predictions")), ck(2, "MAE", S(A_234, "uc4", "v1", "mae_magnitude")),
    ck(3, "hits", S(A_234, "uc4", "v1", "hits")), ck(4, "misses", S(A_234, "uc4", "v1", "misses")),
    ck(5, "false alarms", S(A_234, "uc4", "v1", "false_alarms")))
add("C25_uc4_mae2018", "§5.4: MAE 2018 ve tahmin sayısı (uc4-eval-2018)",
    r"\| MAE 2018 [^|]*\| uc4-eval-2018 \| \*\*" + NUM + r"\*\* \(over the " + NUM + r" of " + NUM + r" predictions matched",
    ck(1, "MAE 2018", S(UC4EVAL, "uc4", "v1", "mae_magnitude")), ck(2, "matched", _mae_n("v-uc4eval")),
    ck(3, "predictions", S(UC4EVAL, "uc4", "v1", "predictions")))
add("C26_uc4_mae14d", "§5.4: MAE 2019 live penceresi (14 gün) ve tahmin sayısı",
    r"\| MAE 2019 live window \(14 days\) \| [^|]*\| \*\*" + NUM + r"\*\* \(over the " + NUM + r" of " + NUM + r" predictions matched",
    ck(1, "MAE", S(A_234, "uc4", "v1", "mae_magnitude")), ck(2, "matched", _mae_n("v-14")), ck(3, "predictions", S(A_234, "uc4", "v1", "predictions")))
add("C27_uc4_mae_windows", "§5.4: M6.4 / M7.1 saatlerinde MAE",
    r"\| … in the M6\.4 / M7\.1 hours \| f6-lat-m64-L1000 / f6-lat-m71-L1000 \| " + NUM + r" / " + NUM + r" \|",
    ck(1, "M6.4", S(lat("f6-lat-m64-L1000"), "uc4", "v1", "mae_magnitude")), ck(2, "M7.1", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "mae_magnitude")))
add("C28_uc4_hits_windows", "§5.4: M6.4 ve M7.1 saatlerinde hits/misses/FA",
    r"\| … in the M6\.4 / M7\.1 hours \| f6-lat-m64-L1000 / f6-lat-m71-L1000 \| " + NUM + r" / " + NUM + r" / " + NUM + r" and " + NUM + r" / " + NUM + r" / " + NUM + r" \|",
    ck(1, "M6.4 hits", S(lat("f6-lat-m64-L1000"), "uc4", "v1", "hits")), ck(2, "M6.4 misses", S(lat("f6-lat-m64-L1000"), "uc4", "v1", "misses")),
    ck(3, "M6.4 FA", S(lat("f6-lat-m64-L1000"), "uc4", "v1", "false_alarms")),
    ck(4, "M7.1 hits", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "hits")), ck(5, "M7.1 misses", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "misses")),
    ck(6, "M7.1 FA", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "false_alarms")))
add("C29_uc4_scoring_latency", "§5.4: scoring latency p50/p95 (M7.1 / M6.4 penceresi, L=1 s)",
    r"\| Scoring latency \(emitted − ready\)[^|]*\| [^|]*\| " + NUM + r" / " + NUM + r" ms; " + NUM + r" / " + NUM + r" ms \|",
    ck(1, "M7.1 p50", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "scoring_latency_ms", "median")),
    ck(2, "M7.1 p95", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "scoring_latency_ms", "p95")),
    ck(3, "M6.4 p50", S(lat("f6-lat-m64-L1000"), "uc4", "v1", "scoring_latency_ms", "median")),
    ck(4, "M6.4 p95", S(lat("f6-lat-m64-L1000"), "uc4", "v1", "scoring_latency_ms", "p95")))
add("C30_uc4_e2e_m71", "§5.4: uçtan uca gecikme M7.1 penceresi L=1 s / 5 s (p50/p95, ms)",
    r"M7\.1 window, L = 1 s / 5 s \| f6-lat-m71-L1000 / -L5000 \| " + NUM + r" / " + NUM + r" ms; " + NUM + r" / " + NUM + r" ms \|",
    ck(1, "L1 p50", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "end_to_end_latency_ms", "median")),
    ck(2, "L1 p95", S(lat("f6-lat-m71-L1000"), "uc4", "v1", "end_to_end_latency_ms", "p95")),
    ck(3, "L5 p50", S(lat("f6-lat-m71-L5000"), "uc4", "v1", "end_to_end_latency_ms", "median")),
    ck(4, "L5 p95", S(lat("f6-lat-m71-L5000"), "uc4", "v1", "end_to_end_latency_ms", "p95")))
add("C31_uc4_e2e_m64", "§5.4: uçtan uca gecikme M6.4 penceresi L=1 s / 5 s",
    r"M6\.4 window, L = 1 s / 5 s \| f6-lat-m64-L1000 / -L5000 \| " + NUM + r" / " + NUM + r" ms; " + NUM + r" / " + NUM + r" ms \|",
    ck(1, "L1 p50", S(lat("f6-lat-m64-L1000"), "uc4", "v1", "end_to_end_latency_ms", "median")),
    ck(2, "L1 p95", S(lat("f6-lat-m64-L1000"), "uc4", "v1", "end_to_end_latency_ms", "p95")),
    ck(3, "L5 p50", S(lat("f6-lat-m64-L5000"), "uc4", "v1", "end_to_end_latency_ms", "median")),
    ck(4, "L5 p95", S(lat("f6-lat-m64-L5000"), "uc4", "v1", "end_to_end_latency_ms", "p95")))

CITIES = ["Ridgecrest", "Trona", "Barstow", "Bakersfield", "Lancaster", "San Bernardino", "Los Angeles", "Las Vegas"]
for _lbl, _run, _key in (("M6.4", "f6-lat-m64-L1000", "M6.4 38443183"), ("M7.1", "f6-lat-m71-L1000", "M7.1 38457511")):
    add("C32_lead_" + _lbl.replace(".", ""), "§5.4 lead time tablosu: %s (%s), 8 şehir (s)" % (_lbl, _run),
        r"\| " + _lbl.replace(".", r"\.") + r" \(" + _run + r"\) \|" + r"".join([r" " + NUMB + r" \|"] * 8),
        *[ck(i + 1, c, _lead(_run, _key, c), 1.0, "exact" if False else "round") for i, c in enumerate(CITIES)])
add("C33_lead_L5_shortening", "§5.4: L=5 s ile lead time kısalması (M6.4 4.11 s, M7.1 3.99 s; 4.0–4.1 s)",
    r"\(M6\.4 " + NUM + r" s, M7\.1 " + NUM + r" s\)",
    ck(1, "M6.4 Ridgecrest L1-L5", _lead_diff("f6-lat-m64-L1000", "f6-lat-m64-L5000", "M6.4 38443183", "Ridgecrest")),
    ck(2, "M7.1 Ridgecrest L1-L5", _lead_diff("f6-lat-m71-L1000", "f6-lat-m71-L5000", "M7.1 38457511", "Ridgecrest")))

BROWS = [("origin → first trigger", "fizik_origin_to_first_trigger"), ("P walk-out: first → third station trigger", "yurume_first_to_3rd_trigger"),
         ("3 s P window", "pencere_3s"), ("chunking: window end", "chunk_window_end_to_arrival"),
         ("waiting: arrival → features ready", "waiting_placeholder"), ("scoring: ready → emitted", "skor_ready_to_emit")]
BRUNS = ["f6-lat-m64-L1000", "f6-lat-m64-L5000", "f6-lat-m71-L1000", "f6-lat-m71-L5000"]
_bk = {"origin → first trigger": "fizik_origin_to_first_trigger", "P walk-out: first → third station trigger": "yurume_first_to_3rd_trigger",
       "3 s P window": "pencere_3s", "chunking: window end": "chunk_window_end_to_arrival",
       "waiting: arrival → features ready": "bekleme_arrival_to_ready", "scoring: ready → emitted": "skor_ready_to_emit"}
for _i, (_lab, _k) in enumerate(_bk.items()):
    add("C34_budget_%d_%s" % (_i, _k), "§5.4 gecikme bütçesi tablosu, satır '%s' (4 sütun)" % _lab,
        r"\| " + re.escape(_lab) + r"[^|]*\|" + r"".join([r" " + NUMB + r" \|"] * 4),
        *[ck(j + 1, BRUNS[j], _budget(BRUNS[j], _k), 1.0, "round") for j in range(4)])
add("C35_budget_total", "§5.4 gecikme bütçesi: toplam origin -> alert (4 sütun)",
    r"\| \*\*origin → alert\*\* \|" + r"".join([r" " + NUMB + r" \|"] * 4),
    *[ck(j + 1, BRUNS[j], _budget(BRUNS[j], "toplam_origin_to_alert"), 1.0, "round") for j in range(4)])
add("C36_mhat_alerts", "§5.4: M̂ M6.4=4.32, M7.1=4.72 (ikisi de alarm verdi)",
    r"M̂ was " + NUM + r" for the M6\.4 and " + NUM + r" for the M7\.1",
    ck(1, "M6.4 M̂", _pred("f6-lat-m64-L1000")), ck(2, "M7.1 M̂", _pred("f6-lat-m71-L1000")))
add("C37_uc4_model_equation", "§5.4: eew_magnitude v1 denklemi = models/eew_magnitude/v1.json",
    r"\*\*M̂ = " + NUM + r" \+ " + NUM + r"·mean_log_pd \+ " + NUM + r"·mean_tauc \+ " + NUM + r"·mean_log_dist\*\*",
    ck(1, "intercept", S("models/eew_magnitude/v1.json", "coefficients", "intercept")),
    ck(2, "mean_log_pd", S("models/eew_magnitude/v1.json", "coefficients", "mean_log_pd")),
    ck(3, "mean_tauc", S("models/eew_magnitude/v1.json", "coefficients", "mean_tauc")),
    ck(4, "mean_log_dist", S("models/eew_magnitude/v1.json", "coefficients", "mean_log_dist")))
for _mag, _lab in (("M2.5", r"2\.5–3\.0"), ("M3.0", r"3\.0–3\.5"), ("M3.5", r"3\.5–4\.0"), ("M4.0", r"≥ 4\.0")):
    add("C38_excluded_" + _mag, "§5.4 dışlanan olaylar tablosu, satır %s" % _mag,
        r"\| " + _lab + r" \| " + NUM + r" / " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \|",
        ck(1, "excluded", _reg_without(_mag, 0)), ck(2, "events", _reg_without(_mag, 1)),
        ck(3, "P not confirmed", _reg_out(_mag, "p_not_confirmed_1s")), ck(4, "no PRELIMINARY", _reg_out(_mag, "no_preliminary_candidate")),
        ck(5, "INCOMPLETE", _reg_out(_mag, "status_INCOMPLETE")), ck(6, "P not conf. + INCOMPLETE", _reg_out(_mag, "p_not_confirmed_1s+status_INCOMPLETE")))
_MAGS = ("M2.5", "M3.0", "M3.5", "M4.0")
add("C39_pick_mismatch", "§5.4: 152 istasyon-olay uyuşmazlığı, 32 istasyon; 123 aday satırı elenir, 64 olayın 45'i bu yüzden satırsız",
    r"\(" + NUM + r" station-event mismatches at " + NUM + r" stations; they reject " + NUM + r" candidate rows and leave " + NUM
    + r" of the " + NUM + r"\s+events above without a training row\)",
    ck(1, "mismatch total", lambda: float(sum(jv(REG, "p_mismatch_by_station").values()))),
    ck(2, "stations", lambda: float(len(jv(REG, "p_mismatch_by_station")))),
    ck(3, "candidate rows rejected", S(REG, "excluded", "p_not_confirmed_1s")),
    ck(4, "events", lambda: sum(_reg_out(m, k)() for m in _MAGS for k in ("p_not_confirmed_1s", "p_not_confirmed_1s+status_INCOMPLETE"))),
    ck(5, "events without a row", lambda: sum(_reg_without(m, 0)() for m in _MAGS)))
add("C40_train_rows", "§5.4: 491 eğitim olayı, 427 eğitim satırı",
    r"\(`results/fixes-2026-12-05/uc4_train_v1_register\.json`;\s+" + NUM + r"\s+training events, " + NUM + r" training rows\)",
    ck(1, "events", S(REG, "events")), ck(2, "rows", S(REG, "training_rows")))
add("C41_alarm_breakdown_m71", "§5.4: M7.1 saatinde 47 yanlış alarm = 23 + 24 (16 DISCARDED, 8 PENDING_VALIDATION)",
    r"Of the " + NUM + r" false alarms in the M7\.1 window, " + NUM + r" are candidates matched to M3\.2–4\.0 aftershocks and " + NUM
    + r" are\s+candidates that match no catalog event \(" + NUM + r" DISCARDED, " + NUM + r" still PENDING_VALIDATION\)",
    ck(1, "FA", S("results/faz6-full-2026-12-05/latency/alarm_breakdown_f6-lat-m71-L1000.json", "v1", "false_alarms")),
    ck(2, "matched <M4", S("results/faz6-full-2026-12-05/latency/alarm_breakdown_f6-lat-m71-L1000.json", "v1", "breakdown", "matched_event_below_m4")),
    ck(3, "unmatched", S("results/faz6-full-2026-12-05/latency/alarm_breakdown_f6-lat-m71-L1000.json", "v1", "breakdown", "unmatched_candidate")),
    ck(4, "DISCARDED", S("results/faz6-full-2026-12-05/latency/alarm_breakdown_f6-lat-m71-L1000.json", "v1", "breakdown", "unmatched_candidate_state_DISCARDED")),
    ck(5, "PENDING_VALIDATION", S("results/faz6-full-2026-12-05/latency/alarm_breakdown_f6-lat-m71-L1000.json", "v1", "breakdown", "unmatched_candidate_state_PENDING_VALIDATION")))
add("C42_alarm_breakdown_m64", "§5.4: M6.4 saatinde 12 yanlış alarmın 7'si M2.4–3.8 olaylarına eşleşmiş",
    r"in the M6\.4 hour " + NUM + r" of " + NUM + r" are matched to M2\.4–3\.8 events",
    ck(1, "matched", S("results/faz6-full-2026-12-05/latency/alarm_breakdown_f6-lat-m64-L1000.json", "v1", "breakdown", "matched_event_below_m4")),
    ck(2, "FA", S("results/faz6-full-2026-12-05/latency/alarm_breakdown_f6-lat-m64-L1000.json", "v1", "false_alarms")))

# --- Deney 1 ---
def _e1_claim(cid, label_re, hive_name, mapper, desc):
    add(cid, desc, r"\| " + label_re + r"[^|]*\| " + r" \| ".join([NUMB] * 6) + r" \|",
        *[ck(i + 1, "kolon %d" % (i + 1), (lambda i=i: mapper(hive_first_col(E1H, hive_name))[i])) for i in range(6)])


_e1_claim("C43_exp1_triggers", "triggers ", "triggers", lambda v: v[:6], "Deney 1: triggers satırı")
_e1_claim("C44_exp1_health", "station health rows ", "station_health (rows)", lambda v: v[:6], "Deney 1: station health satırı")
_e1_claim("C45_exp1_cand_rows", "candidate state rows ", "candidate_states", lambda v: v[:6], "Deney 1: aday durum satırları")
_e1_claim("C46_exp1_final", "final candidate states up to the horizon ", "final_candidates_to_live_horizon",
          lambda v: [v[0], v[0], v[1], v[2], 0.0, 0.0], "Deney 1: ufka kadar son durumlar")
_e1_claim("C47_exp1_uc4feat", "UC4 features ", "uc4_features", lambda v: v[:6], "Deney 1: UC4 özellikleri")
_e1_claim("C48_exp1_slots", "slot features ", "region_profiles", lambda v: v[:6], "Deney 1: slot özellikleri")
_e1_claim("C49_exp1_forecasts", "forecasts ", "predictions_forecast_m3_7d", lambda v: v[:6], "Deney 1: forecast'lar")
_e1_claim("C50_exp1_uc4pred", "UC4 predictions ", "predictions_eew_magnitude", lambda v: v[:6], "Deney 1: UC4 tahminleri")
add("C51_exp1_matches", "Deney 1: ufka kadar eşleşme sayısı (live = bounded = 14 846)",
    r"\| … of which matches \| " + NUM + r" \| " + NUM + r" \|",
    ck(1, "bounded matches", lambda: hive_first_col(E1H, "final_candidates_to_live_horizon")[3]),
    ck(2, "live matches", lambda: hive_first_col(E1H, "final_candidates_to_live_horizon")[4]))
add("C51b_exp1_partnerless", "Deney 1: MATCHED + REVISED = 14 883; eşsiz REVISED 37",
    NUM + r" MATCHED\s+and " + NUM + r" REVISED candidates, " + NUM + r" in all \([^)]*\); the other " + NUM + r" are",
    ck(1, "MATCHED", lambda: _state("f6-live14b-v1", "MATCHED")), ck(2, "REVISED", lambda: _state("f6-live14b-v1", "REVISED")),
    ck(3, "toplam", lambda: _state("f6-live14b-v1", "MATCHED") + _state("f6-live14b-v1", "REVISED")),
    ck(4, "eşsiz", lambda: _state("f6-live14b-v1", "MATCHED") + _state("f6-live14b-v1", "REVISED")
       - float(hive_first_col(E1H, "final_candidates_to_live_horizon")[4])))
add("C52_exp1_labels", "Deney 1: UC3 / UC4 etiket sayıları ve ufuk sonrası 872",
    r"\| UC3 labels / UC4 labels [^|]*\| " + NUM + r" / " + NUM + r" \| " + NUM + r" / " + NUM + r" \| " + NUM + r" / " + NUM + r" \| 0 \| 0 \| 0 / " + NUM + r" \|",
    ck(1, "UC3 live", lambda: hive_first_col(E1H, "labels_forecast_m3_7d")[0]), ck(2, "UC4 live", lambda: hive_first_col(E1H, "labels_eew_magnitude")[0]),
    ck(3, "UC3 bounded", lambda: hive_first_col(E1H, "labels_forecast_m3_7d")[1]), ck(4, "UC4 bounded", lambda: hive_first_col(E1H, "labels_eew_magnitude")[1]),
    ck(5, "UC3 same", lambda: hive_first_col(E1H, "labels_forecast_m3_7d")[2]), ck(6, "UC4 same", lambda: hive_first_col(E1H, "labels_eew_magnitude")[2]),
    ck(7, "UC4 only bounded", lambda: hive_first_col(E1H, "labels_eew_magnitude")[5]))


def _cal(year, b, field):
    return lambda: float(J(UC3S)["uc3"]["v1/%s" % year]["calibration"][b][field])


add("C52b_uc3_calibration", "§5.3: kalibrasyon paragrafı 2019 (uc3-score-v1c)",
    r"mean forecast " + NUM + r", observed " + NUM + r"\)\. Between 0\.1 and 0\.4 it is under-confident: mean forecasts of\s+"
    + NUM + r", " + NUM + r" and " + NUM + r" verify at " + NUM + r", " + NUM + r" and " + NUM,
    ck(1, "bin0 f", _cal(2019, 0, "mean_forecast")), ck(2, "bin0 o", _cal(2019, 0, "observed")),
    *[ck(2 + i, "bin%d f" % i, _cal(2019, i, "mean_forecast")) for i in (1, 2, 3)],
    *[ck(5 + i, "bin%d o" % i, _cal(2019, i, "observed")) for i in (1, 2, 3)])
add("C52c_uc3_calibration_top", "§5.3: en üst kalibrasyon dilimi 2019",
    NUM + r" slots with a mean forecast of " + NUM + r" verify at " + NUM + r"\. In 2018",
    ck(1, "n", _cal(2019, 9, "n")), ck(2, "f", _cal(2019, 9, "mean_forecast")), ck(3, "o", _cal(2019, 9, "observed")))
add("C52d_uc3_calibration_2018", "§5.3: 2018 kalibrasyonu 0.1–0.4",
    r"opposite sign \(" + NUM + r", " + NUM + r" and " + NUM + r" verify at " + NUM + r", " + NUM + r" and\s+" + NUM + r"\)",
    *[ck(i, "bin%d f" % i, _cal(2018, i, "mean_forecast")) for i in (1, 2, 3)],
    *[ck(3 + i, "bin%d o" % i, _cal(2018, i, "observed")) for i in (1, 2, 3)])

# --- Deney 2 ---
for _run, _lab, _pat in (
        ("exp2-j0-L1000", "0 \\| 1 s", None), ("exp2-j0-L5000", "0 \\| 5 s", None), ("exp2-j5-L1000", "5 s \\| 1 s", "j5"),
        ("exp2-j5-L5000", "5 s \\| 5 s", None)):
    if _pat is None:
        pat = r"\| " + _run + r" \| " + _lab + r" \|" + r"".join([r" " + NUM + r" \|"] * 8)
        add("C53_exp2_" + _run, "Deney 2 tablosu: %s (chunks, too-late, TRIGGER_ON, aday, MATCHED, DISCARDED)" % _run, pat,
            ck(1, "chunks accepted", cell(E2H, _run, "chunks")), ck(2, "too-late", cell(E2H, _run, "too_late")),
            ck(3, "TRIGGER_ON", cell(E2H, _run, "trigger_on")))
        # aday/matched/discarded ikinci Hive tablosunda; run_id ile
        CLAIMS[-1].checks += [ck(4, "candidates", lambda r=_run: float([x for t in hive_tables(E2H) for x in t if x.get("run_id") == r and "candidates" in x][0]["candidates"])),
                              ck(5, "MATCHED", lambda r=_run: float([x for t in hive_tables(E2H) for x in t if x.get("run_id") == r and "candidates" in x][0]["matched"])),
                              *[ck(g, k.upper(), lambda r=_run, k=k: float([x for t in hive_tables(E2H) for x in t if x.get("run_id") == r and "candidates" in x][0][k]))
                                for g, k in ((6, "revised"), (7, "unmatched"), (8, "discarded"))]]
    else:
        pat = (r"\| exp2-j5-L1000 \| 5 s \| 1 s \| " + NUM + r" \| \*\*" + NUM + r" \(" + NUM + r" %\)\*\* \| \*\*" + NUM + r"\*\* \| \*\*" + NUM
               + r"\*\* \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \|")
        add("C53_exp2_" + _run, "Deney 2 tablosu: %s (31.5 %% too-late)" % _run, pat,
            ck(1, "chunks accepted", cell(E2H, _run, "chunks")), ck(2, "too-late", cell(E2H, _run, "too_late")),
            ck(3, "too-late %", _toolate_pct), ck(4, "TRIGGER_ON", cell(E2H, _run, "trigger_on")),
            ck(5, "candidates", lambda: float([x for t in hive_tables(E2H) for x in t if x.get("run_id") == "exp2-j5-L1000" and "candidates" in x][0]["candidates"])),
            ck(6, "MATCHED", lambda: float([x for t in hive_tables(E2H) for x in t if x.get("run_id") == "exp2-j5-L1000" and "candidates" in x][0]["matched"])),
            *[ck(g, k.upper(), lambda k=k: float([x for t in hive_tables(E2H) for x in t if x.get("run_id") == "exp2-j5-L1000" and "candidates" in x][0][k]))
              for g, k in ((7, "revised"), (8, "unmatched"), (9, "discarded"))])
for _run in ("exp2-j0-L1000", "exp2-j0-L5000", "exp2-j5-L5000"):
    add("C54_exp2_scorer_" + _run, "Deney 2 scorer tablosu: %s (P, R, matched rate, false/gün, katalog recall, grup uyumu)" % _run,
        r"\| " + _run + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \|",
        ck(1, "precision", S(e2(_run), "uc1", "precision")), ck(2, "recall", S(e2(_run), "uc1", "recall")),
        ck(3, "matched rate", S(e2(_run), "uc2", "matched_rate")), ck(4, "false/day", S(e2(_run), "uc2", "false_candidates_per_day")),
        ck(5, "catalog recall", S(e2(_run), "uc2", "catalog_recall_m2_5_within_100km")),
        ck(6, "group agreement", S(e2(_run), "uc2", "group_matches_agreeing_with_official")))
add("C55_exp2_scorer_j5L1", "Deney 2 scorer tablosu: exp2-j5-L1000",
    r"\| exp2-j5-L1000 \| " + NUM + r" \| \*\*" + NUM + r"\*\* \| " + NUM + r" \(1 of 1 not discarded\) \| " + NUM + r" \| \*\*" + NUM + r"\*\* \| " + NUM + r" \|",
    ck(1, "precision", S(e2("exp2-j5-L1000"), "uc1", "precision")), ck(2, "recall", S(e2("exp2-j5-L1000"), "uc1", "recall")),
    ck(3, "matched rate", S(e2("exp2-j5-L1000"), "uc2", "matched_rate")), ck(4, "false/day", S(e2("exp2-j5-L1000"), "uc2", "false_candidates_per_day")),
    ck(5, "catalog recall", S(e2("exp2-j5-L1000"), "uc2", "catalog_recall_m2_5_within_100km")),
    ck(6, "group agreement", S(e2("exp2-j5-L1000"), "uc2", "group_matches_agreeing_with_official")))
add("C56_exp2_mean_delay", "Deney 2: ortalama reorder gecikmesi 0 / 1 381 / 1 999 ms",
    r"Mean reorder delay per chunk: " + NUM + r" ms \(jitter 0\), " + NUM + r" ms \(j5-L1\), " + NUM + r" ms \(j5-L5\)",
    ck(1, "j0", cell(E2H, "exp2-j0-L1000", "mean_delay_ms")), ck(2, "j5-L1", cell(E2H, "exp2-j5-L1000", "mean_delay_ms")),
    ck(3, "j5-L5", cell(E2H, "exp2-j5-L5000", "mean_delay_ms")))

# --- Deney 3 ---
add("C57_exp3_rule", "Deney 3: TRIGGER_ON 420 616 -> 478 679 (+13.8 %)",
    r"raises TRIGGER_ON from " + NUM + r" to " + NUM + r" \(\+" + NUM + r" %\)",
    ck(1, "v1 ON", lambda: float(hive_find(E3H, run_id="f6-live14b-v1", rule_version="v1")["on_n"])),
    ck(2, "v2 ON", lambda: float(hive_find(E3H, run_id="f6-live14b-v2", rule_version="v2")["on_n"])), ck(3, "pct", _v2_trigger_pct))
add("C58_exp3_states", "Deney 3: MATCHED / UNMATCHED / DISCARDED v1 -> v2",
    r"MATCHED " + NUM + r" → " + NUM + r" \(\+" + NUM + r"\), UNMATCHED " + NUM + r" → " + NUM + r" \(\+" + NUM + r"\), DISCARDED " + NUM + r" → " + NUM,
    ck(1, "MATCHED v1", lambda: _state("f6-live14b-v1", "MATCHED")), ck(2, "MATCHED v2", lambda: _state("f6-live14b-v2", "MATCHED")),
    ck(3, "MATCHED diff", lambda: _state("f6-live14b-v2", "MATCHED") - _state("f6-live14b-v1", "MATCHED")),
    ck(4, "UNMATCHED v1", lambda: _state("f6-live14b-v1", "UNMATCHED")), ck(5, "UNMATCHED v2", lambda: _state("f6-live14b-v2", "UNMATCHED")),
    ck(6, "UNMATCHED diff", lambda: _state("f6-live14b-v2", "UNMATCHED") - _state("f6-live14b-v1", "UNMATCHED")),
    ck(7, "DISCARDED v1", lambda: _state("f6-live14b-v1", "DISCARDED")), ck(8, "DISCARDED v2", lambda: _state("f6-live14b-v2", "DISCARDED")))
add("C59_exp3_skill", "Deney 3: aynı slotlarda Brier 0.01943 -> 0.01712, skill 0.331 -> 0.411",
    r"Brier " + NUM + r" → " + NUM + r", \*\*skill " + NUM + r" → " + NUM + r"\*\* \(base-rate Brier " + NUM,
    ck(1, "v1 Brier", cell(E3H, "f6-live14b-v1", "brier") if False else (lambda: float(hive_find(E3H, model_version="v1", run_id="f6-live14b-v1", n="101360")["brier"]))),
    ck(2, "v2 Brier", lambda: float(hive_find(E3H, model_version="v2", run_id="f6-live14b-v2", n="101360")["brier"])),
    ck(3, "v1 skill", lambda: float(hive_find(E3H, model_version="v1", run_id="f6-live14b-v1", n="101360")["skill"])),
    ck(4, "v2 skill", lambda: float(hive_find(E3H, model_version="v2", run_id="f6-live14b-v2", n="101360")["skill"])),
    ck(5, "base-rate Brier", lambda: float(hive_find(E3H, model_version="v2", run_id="f6-live14b-v2", n="101360")["brier_base"])))
add("C60_exp3_lift_table", "Deney 3 tablosu: forecast v2 satırı (126 000 / 93 600 / 1.56)",
    r"\| forecast_m3_7d \| v2 \| f6-live14b-v2 \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" \|",
    ck(1, "rows", lambda: float(hive_find(E3H, model_name="forecast_m3_7d", model_version="v2")["n"])),
    ck(2, "lift not null", lambda: float(hive_find(E3H, model_name="forecast_m3_7d", model_version="v2")["lift_dolu"])),
    ck(3, "mean lift", lambda: float(hive_find(E3H, model_name="forecast_m3_7d", model_version="v2")["ort_lift"])))
add("C61_exp3_eew_v2run", "Deney 3 tablosu: eew_magnitude v1 / f6-live14b-v2 satır sayısı 58 040",
    r"\| eew_magnitude \| v1 \| f6-live14b-v2 \| " + NUM + r" \|",
    ck(1, "rows", lambda: float(hive_find(E3H, model_name="eew_magnitude", run_id="f6-live14b-v2")["n"])))
add("C62_exp3_selection", "Deney 3: seçim ölçütü 2018 skill v2 0.293, v1 0.287",
    r"\(" + NUM + r" for v2 against " + NUM + r" for v1",
    ck(1, "v2 2018 skill", S("results/faz6-full-2026-12-05/exp3_v2/uc3_train_v2.json", "splits", "val_2018", "brier_skill")),
    ck(2, "v1 2018 skill", S(UC3S, "uc3", "v1/2018", "brier_skill")))

# --- Deney 4 ---
for _t, _lab in (("triggers", "triggers"), ("candidates", "candidate state rows"), ("station_health", "station health"),
                 ("predictions_forecast_m3_7d", "UC3 forecasts")):
    add("C63_exp4_" + _t, "Deney 4 tablosu: %s (satır = farklı anahtar, kayıp/fazlalık 0)" % _t,
        r"\| " + re.escape(_lab) + r" \| " + NUM + r" \| " + NUM + r" \|",
        ck(1, "rows", (lambda t=_t: float(hive_find(E4H, t=t)["rows_n"]))),
        ck(2, "distinct keys", (lambda t=_t: float(hive_find(E4H, t=t)["keys_n"]))))
add("C64_exp4_uc4", "Deney 4 tablosu: UC4 predictions / alerts = 274 / 78",
    r"\| UC4 predictions / alerts \(alerts up to the horizon: " + NUM + r" = " + NUM + r"\) \| " + NUM + r" / " + NUM + r" \| " + NUM + r" / " + NUM + r" \|",
    ck(1, "alerts live to horizon", lambda: float(hive_find(E4H.replace("hive_exp4.txt", "hive_exp4_alerts.txt"), _c0="alerts_live_ref")["_c1"])),
    ck(2, "alerts ref to horizon", lambda: float(hive_find(E4H.replace("hive_exp4.txt", "hive_exp4_alerts.txt"), _c0="alerts_live_ref")["_c2"])),
    ck(3, "predictions rows", lambda: float(hive_find(E4H, t="predictions_eew_magnitude")["rows_n"])),
    ck(4, "alerts rows", lambda: float(hive_find(E4H, t="alerts")["rows_n"])),
    ck(5, "predictions keys", lambda: float(hive_find(E4H, t="predictions_eew_magnitude")["keys_n"])),
    ck(6, "alerts keys", lambda: float(hive_find(E4H, t="alerts")["keys_n"])))
add("C65_exp4_recovery_d", "Deney 4 kurtarma süreleri (f6-exp4d): TM geri 16.5, RESTARTING 24.3, RUNNING 25.4, ilk çıktı 27.7 s",
    r"\| TaskManager container back [^|]*\| " + NUM + r" s \| " + NUM + r" s \|\s*\n\| job RESTARTING [^|]*\| " + NUM + r" s \| " + NUM
    + r" s \|\s*\n\| job RUNNING, restored from checkpoint 32 \| " + NUM + r" s \| " + NUM + r" s \|\s*\n\| \*\*first new output on `seis.triggers`\*\* \| \*\*" + NUM + r" s\*\* \| \*\*" + NUM + r" s\*\* \|",
    ck(1, "d TM", lambda: _kill("f6-exp4d", "tm_back")), ck(2, "c TM", lambda: _kill("f6-exp4c", "tm_back")),
    ck(3, "d RESTARTING", lambda: _kill("f6-exp4d", "restarting")), ck(4, "c RESTARTING", lambda: _kill("f6-exp4c", "restarting")),
    ck(5, "d RUNNING", lambda: _kill("f6-exp4d", "running")), ck(6, "c RUNNING", lambda: _kill("f6-exp4c", "running")),
    ck(7, "d first output", lambda: _kill("f6-exp4d", "first_out")), ck(8, "c first output", lambda: _kill("f6-exp4c", "first_out")))
add("C66_exp4_kafka_dups", "Deney 4: Kafka at-least-once, kurtarma sonrası 3 542 kayıttan 32 tekrar",
    r"\*\*at-least-once\*\*: " + NUM + r" of the " + NUM + r" trigger records",
    ck(1, "duplicates", lambda: _kill("f6-exp4d", "dups")), ck(2, "records after", lambda: _kill("f6-exp4d", "after")))
add("C67_exp4_summary_dups", "§10: Kafka tekrarları 32 ve 49 (f6-exp4d, f6-exp4c)",
    r"\(" + NUM + r" and " + NUM + r" duplicates per\s+recovery in experiment 4",
    ck(1, "exp4d", lambda: _kill("f6-exp4d", "dups")), ck(2, "exp4c", lambda: _kill("f6-exp4c", "dups")))

# --- Deney 5 ---
for _p in (1, 2, 4):
    _run = "f6-bounded14-p%d" % _p
    add("C68_exp5_throughput_p%d" % _p, "Deney 5 tablosu: %s (süre, mesaj/s, gerçek zamanın katı)" % _run,
        r"\| " + _run + r" \| " + str(_p) + r" \| " + NUM + r" s \| " + NUM + r" \| " + NUM + r" \|",
        ck(1, "duration s", lambda r=_run: _secs(r)),
        ck(2, "messages/s", lambda r=_run: _total_msgs() / _secs(r)),
        ck(3, "x real time", lambda r=_run: 1209600.0 / _secs(r)))
add("C69_exp5_scaling", "Deney 5: ölçekleme 1.47x (p1->p2) ve 1.15x (p2->p4)",
    r"Scaling is sub-linear \(" + NUM + r"× from 1 to 2, " + NUM + r"× from 2 to 4\)",
    ck(1, "p1->p2", lambda: _secs("f6-bounded14-p1") / _secs("f6-bounded14-p2")),
    ck(2, "p2->p4", lambda: _secs("f6-bounded14-p2") / _secs("f6-bounded14-p4")))
add("C70_exp5_summary_rates", "Özet satırı: 186 k / 273 k / 315 k mesaj/s",
    r"\| " + NUM + r" k / " + NUM + r" k / " + NUM + r" k messages/s",
    ck(1, "p1", lambda: _total_msgs() / _secs("f6-bounded14-p1"), 1e-3), ck(2, "p2", lambda: _total_msgs() / _secs("f6-bounded14-p2"), 1e-3),
    ck(3, "p4", lambda: _total_msgs() / _secs("f6-bounded14-p4"), 1e-3))
add("C71_exp5_avro_live", "Deney 5 tablosu: Avro (live) dosya, bayt, sorgu süresi",
    r"\| Avro, live run's files \(f6-live14b-v1\) \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" s \|",
    ck(1, "files", lambda: float(_nfiles("files_station_health_avro.txt"))), ck(2, "bytes", lambda: _runbytes("station_health_avro", "bytes")),
    ck(3, "query s", lambda: _qtime("exp5_sh_avro")))
add("C72_exp5_avro_merged", "Deney 5 tablosu: aynı satırlar 97 dosyada (Avro)",
    r"\| Avro, same rows in 97 files \| " + NUM + r" \| " + NUM + r" \| " + NUM + r" s \|",
    ck(1, "files", lambda: 97.0), ck(2, "bytes", _merged_bytes), ck(3, "query s", lambda: _qtime("exp5_sh_avro_merged")))
add("C73_exp5_parquet", "Deney 5 tablosu: Parquet (bounded) dosya, bayt, 7.2x, sorgu 1.53 s, 4.9x, 1.9x",
    r"\| Parquet, bounded run's files \(f6-bounded14-p2\) \| " + NUM + r" \| " + NUM + r" — \*\*" + NUM + r"× smaller\*\* \| \*\*" + NUM + r" s — " + NUM
    + r"× faster\*\* \(" + NUM + r"× vs Avro in 97 files\) \|",
    ck(1, "files", lambda: float(_nfiles("files_station_health_bounded.txt"))), ck(2, "bytes", lambda: _runbytes("station_health_bounded", "bytes")),
    ck(3, "size ratio", lambda: _runbytes("station_health_avro", "bytes") / _runbytes("station_health_bounded", "bytes")),
    ck(4, "query s", lambda: _qtime("exp5_sh_pq")), ck(5, "query ratio", lambda: _qtime("exp5_sh_avro") / _qtime("exp5_sh_pq")),
    ck(6, "query ratio merged", lambda: _qtime("exp5_sh_avro_merged") / _qtime("exp5_sh_pq")))
add("C74_exp5_triggers_bytes", "Deney 5: triggers Parquet 1.46x küçük (63 237 442 B / 764 dosya vs 43 357 620 B / 96 dosya)",
    r"Parquet is " + NUM + r"× smaller \(" + NUM + r" B in " + NUM + r" Avro files vs " + NUM + r" B in " + NUM + r" Parquet\s+files\)",
    ck(1, "ratio", lambda: _runbytes("triggers_avro", "bytes") / _runbytes("triggers_bounded", "bytes")),
    ck(2, "avro bytes", lambda: _runbytes("triggers_avro", "bytes")), ck(3, "avro files", lambda: float(_nfiles("files_triggers_avro.txt"))),
    ck(4, "pq bytes", lambda: _runbytes("triggers_bounded", "bytes")), ck(5, "pq files", lambda: float(_nfiles("files_triggers_bounded.txt"))))
add("C75_exp5_summary_ratio", "Özet satırı: station health Parquet 7.2x küçük (triggers 1.46x), sorgu 4.9x (1.9x)",
    r"station health in Parquet " + NUM + r"× smaller \(triggers " + NUM + r"×\), query " + NUM + r"× faster \(" + NUM + r"× at equal file count\)",
    ck(1, "size", lambda: _runbytes("station_health_avro", "bytes") / _runbytes("station_health_bounded", "bytes")),
    ck(2, "triggers size", lambda: _runbytes("triggers_avro", "bytes") / _runbytes("triggers_bounded", "bytes")),
    ck(3, "query", lambda: _qtime("exp5_sh_avro") / _qtime("exp5_sh_pq")),
    ck(4, "query equal files", lambda: _qtime("exp5_sh_avro_merged") / _qtime("exp5_sh_pq")))
add("C76_exp2_summary", "Özet satırı: exp2 L<jitter 31.5 % too-late, TRIGGER_ON −96 %",
    r"L < jitter: " + NUM + r" % too-late chunks, TRIGGER_ON " + NUM + r" %",
    ck(1, "too-late %", _toolate_pct), ck(2, "TRIGGER_ON %", _trigger_drop_pct))
add("C77_exp3_summary", "Özet satırı: v2 kural TRIGGER_ON +13.8 %, skill 0.331 -> 0.411",
    r"rule on 3\.5: TRIGGER_ON \+" + NUM + r" %; forecast v2 skill " + NUM + r" → " + NUM,
    ck(1, "ON %", _v2_trigger_pct),
    ck(2, "v1 skill", lambda: float(hive_find(E3H, model_version="v1", run_id="f6-live14b-v1", n="101360")["skill"])),
    ck(3, "v2 skill", lambda: float(hive_find(E3H, model_version="v2", run_id="f6-live14b-v2", n="101360")["skill"])))
add("C78_exp4_summary", "Özet satırı: kill -> ilk çıktı 27.7 s",
    r"kill → first output " + NUM + r" s",
    ck(1, "first output", lambda: _kill("f6-exp4d", "first_out")))

# --- Spike ---
add("C80_spike_j0", "§2 spike jitter 0: IDENTICAL 95/95 (5 satır = live'ın açık son dakikası)",
    r"jitter 0: IDENTICAL \(" + NUM + r"/" + NUM + r"; " + NUM + r" rows",
    ck(1, "identical rows", S("results/spike-dev-2026-12-04/compare_j0.json", "identical_rows")),
    ck(2, "live rows", S("results/spike-dev-2026-12-04/compare_j0.json", "live_rows")),
    ck(3, "unfinalized tail", lambda: float(len(jv("results/spike-dev-2026-12-04/compare_j0.json", "only_bounded_unfinalized_tail")))))
add("C81_spike_j5", "§2 spike jitter 5: IDENTICAL 100/100, aynı 4 135 geç chunk",
    r"jitter 5: IDENTICAL \(" + NUM + r"/" + NUM + r", the same " + NUM + r" late chunks",
    ck(1, "identical rows", S("results/spike-dev-2026-12-04/compare_j5.json", "identical_rows")),
    ck(2, "bounded rows", S("results/spike-dev-2026-12-04/compare_j5.json", "bounded_rows")),
    ck(3, "late live", S("results/spike-dev-2026-12-04/compare_j5.json", "too_late_live")))

# --- v2'nin 14 günlük scorer sonucu (results/exp3-v2-14days-2026-12-28) ---
V2D = "results/exp3-v2-14days-2026-12-28/"
V2A, V2B = V2D + "scorer_f7-bounded14-v2_uc1.json", V2D + "scorer_f7-bounded14-v2_uc234.json"
for _i, (_lab, _keys) in enumerate((
        ("UC1 TRIGGER_ON / precision / recall", [("uc1", "triggers"), ("uc1", "precision"), ("uc1", "recall")]),
        ("UC2 candidates / DISCARDED share / matched rate", [("uc2", "candidates"), ("uc2", "discarded_share"), ("uc2", "matched_rate")]),
        ("UC2 false candidates per day / catalog recall", [("uc2", "false_candidates_per_day"), ("uc2", "catalog_recall_m2_5_within_100km")]),
        ("UC4 predictions / MAE / hits / misses / false alarms", [("uc4", "v1", k) for k in ("predictions", "mae_magnitude", "hits", "misses", "false_alarms")]),
        ("UC3 forecast 2019 (n = 101 360) Brier / skill", [("uc3", "@", "brier"), ("uc3", "@", "brier_skill")]))):
    _k, _nk = _keys, len(_keys)
    _row = r" / ".join([NUMB] * _nk)
    add("C59_v2_14d_%d" % _i, "§6.3: 14 günlük v1 / v2 scorer tablosu, satır '%s'" % _lab,
        r"(?s)Course scorer, v1 and v2 on the 14 days.*?\| " + re.escape(_lab) + r" \| " + _row + r" \| " + _row + r" \|",
        *[ck(j + 1, "v1 " + p[-1], S(A_B, *[x if x != "@" else "v1/2019" for x in p])) for j, p in enumerate(_k)],
        *[ck(_nk + j + 1, "v2 " + p[-1], S(V2A if p[0] == "uc1" else V2B, *[x if x != "@" else "v2/2019" for x in p])) for j, p in enumerate(_k)])

# --- 27 Aralık review'unun sayıları (results/review-2026-12-27) ---
RV = "results/review-2026-12-27/"


def rx(name, pattern, group=1):
    """Kanıt metnindeki (betik çıktısı) bir sayı."""
    return lambda: float(re.search(pattern, read(RV + name), re.M).group(group).rstrip("%"))


def _miss(outcome, idx):
    """uc4_misses.txt satırı: olay, medyan M, dört büyüklük aralığı; 'no match' satırları toplanır."""
    def g():
        rows = [ln for ln in read(RV + "uc4_misses.txt").splitlines() if ln.startswith(outcome)]
        assert rows, outcome
        return sum(float(ln[54:].split()[0 if idx == 0 else idx + 1]) for ln in rows)
    return g


for _lab, _key in (("hit", "hit "), ("matched, but M̂ < 4", "matched, M_hat < 4"), ("no candidate matched", "no match:"),
                   (r"matched, no prediction \(P window INCOMPLETE\)", "matched, no prediction")):
    add("C80_miss_" + _key.strip().replace(" ", "_").strip(":"), "§5.4 kaçırma tablosu, satır '%s'" % _lab,
        r"\| " + _lab + r" \|" + r"".join([r" " + NUM + r" \|"] * 5),
        *[ck(j + 1, "sütun %d" % j, _miss(_key, j)) for j in range(5)])
add("C81_miss_total", "§5.4: 107 büyük olayın 78'i kaçırıldı (scorer ile aynı)",
    r"\*\*Why " + NUM + r" of the " + NUM + r" large events are missed\*\*",
    ck(1, "misses", S(A_B, "uc4", "v1", "misses")), ck(2, "events", lambda: jv(A_B, "uc4", "v1", "misses") + jv(A_B, "uc4", "v1", "hits")))
add("C82_false_alarms", "§5.4: 155 yanlış alarmın dökümü",
    r"there are " + NUM + r" false alarms, about 11 per day: " + NUM + r" candidates matched to smaller events \(" + NUM + r" of M 3–4, " + NUM
    + r" below M 3\) and\s+" + NUM + r" without a catalog event \(" + NUM + r" UNMATCHED, " + NUM + r" DISCARDED, " + NUM + r" REVISED",
    ck(1, "FA", S(A_B, "uc4", "v1", "false_alarms")),
    ck(2, "küçük olay", lambda: rx("uc4_misses.txt", r"matched to M 3-4 (\d+)")() + rx("uc4_misses.txt", r"matched to M < 3 (\d+)")()),
    ck(3, "M 3-4", rx("uc4_misses.txt", r"matched to M 3-4 (\d+)")), ck(4, "M < 3", rx("uc4_misses.txt", r"matched to M < 3 (\d+)")),
    ck(5, "eşsiz", lambda: sum(rx("uc4_misses.txt", "event, %s (\\d+)" % st)() for st in ("UNMATCHED", "DISCARDED", "REVISED"))),
    ck(6, "UNMATCHED", rx("uc4_misses.txt", r"event, UNMATCHED (\d+)")), ck(7, "DISCARDED", rx("uc4_misses.txt", r"event, DISCARDED (\d+)")),
    ck(8, "REVISED", rx("uc4_misses.txt", r"event, REVISED (\d+)")))
for _lab, _key in ((r"5 \(AVM, DAW, FDR, POR, WBM\) \| 30 \(whole 2 s chunks\)", "30"), (r"35 \| 60 or more \(199 \+ 1 samples\)", r"60\+")):
    _line = r"^ +" + _key + r" +\d+ +\d+ +\d+ +([\d.]+)% +(\d+) +(\d+)"
    add("C83_exp2_group_" + _key[:2], "§6.2: istasyon grubuna göre geç chunk ve TRIGGER_ON (%s chunk/dk)" % _key[:2],
        r"\| " + _lab + r" \| " + NUM + r" % \| " + NUM + r" → " + NUM + r" \(",
        *[ck(g, n, rx("exp2_by_station.txt", _line, g)) for g, n in ((1, "geç %"), (2, "ON j0"), (3, "ON j5-L1"))])
add("C84_exp2_recall_scale", "§6.2: recall 0.060 → bütün istasyonların pick'leriyle 0.011",
    r"here " + NUM + r"\s+stations with " + NUM + r" picks \(" + NUM + r" matched\)\. Over the " + NUM + r" picks of all 40 stations, as in the other rows, it is \*\*"
    + NUM + r"\*\*",
    ck(1, "istasyon", rx("exp2_by_station.txt", r"with a TRIGGER_ON in exp2-j5-L1000: (\d+)")), ck(2, "picks", S(e2("exp2-j5-L1000"), "uc1", "picks")),
    ck(3, "matched", S(e2("exp2-j5-L1000"), "uc1", "matched")), ck(4, "bütün picks", S(e2("exp2-j0-L1000"), "uc1", "picks")),
    ck(5, "recall", lambda: jv(e2("exp2-j5-L1000"), "uc1", "matched") / jv(e2("exp2-j0-L1000"), "uc1", "picks")))
add("C85_uc2_unmatched", "§5: matched rate paydası, istasyon medyanları, saatlik eşleşmeyen aday",
    r"\(" + NUM + r" of " + NUM + r" candidates in the\s+bounded run\)[\s\S]*?\(median " + NUM + r" if matched, " + NUM + r" if not\)[\s\S]*?match no catalog event: " + NUM
    + r" per hour in the 17 hours\s+before the M6\.4 and " + NUM + r" per hour",
    ck(1, "matched", rx("uc2_counts.txt", r"matched (\d+), matched rate")), ck(2, "DISCARDED hariç", rx("uc2_counts.txt", r"not DISCARDED (\d+)")),
    ck(3, "medyan eşli", rx("uc2_counts.txt", r"median matched ([\d.]+)")), ck(4, "medyan eşsiz", rx("uc2_counts.txt", r"median unmatched ([\d.]+)")),
    ck(5, "sessiz saatler", rx("uc2_counts.txt", r"17:00:00Z ([\d.]+)")), ck(6, "14 gün", rx("uc2_counts.txt", r"whole window ([\d.]+)")))
add("C86_long_gap", "§5.1: 24 saatten uzun kesintide dakika satırı yok",
    r"has no row for " + NUM + r" minutes of July 11–15 and one row with " + NUM + r" gap seconds",
    ck(1, "dakika", rx("long_gaps.txt", r"CI\.CLC\.\.HHZ': (\d+)")), ck(2, "boşluk", rx("long_gaps.txt", r"largest gap in one row: (\d+)")))
add("C87_distances", "§5.4: kör bölge uzaklıkları ve M6.4 alarm kaybı",
    r"Ridgecrest \(" + NUM + r" km from both epicentres\) and Trona \(" + NUM + r" km from the M6\.4, " + NUM + r" km from the M7\.1[\s\S]*?complete at origin \+ " + NUM
    + r" s, the candidate that matched at\s+origin \+ " + NUM + r" s",
    ck(1, "Ridgecrest", rx("distances.txt", r"Ridgecrest ([\d.]+)")), ck(2, "Trona M6.4", rx("distances.txt", r"^M6.*Trona ([\d.]+)")),
    ck(3, "Trona M7.1", rx("distances.txt", r"^M7.*Trona ([\d.]+)")), ck(4, "CLC adayı", rx("distances.txt", r"its third at \+([\d.]+)")),
    ck(5, "eşleşen aday", rx("distances.txt", r"that matched \+([\d.]+)")))
add("C88_revised_choice", "§5.2: eşi aynı kalan revizyon satır yazmaz",
    r"for " + NUM + r" of the " + NUM + r" matched candidates; the UC4 labels",
    ck(1, "eski sürüm", rx("uc2_counts.txt", r"final version (\d+)")), ck(2, "eşli", rx("uc2_counts.txt", r"with a partner (\d+)")))
add("C89_exp3_other_states", "Deney 3: REVISED ve PENDING_VALIDATION v1 -> v2",
    r"REVISED " + NUM + r" → " + NUM + r", and in the undecided\s+tail of the live runs PENDING_VALIDATION " + NUM + r" → " + NUM,
    *[ck(g, st + " " + r[-2:], lambda r=r, st=st: _state(r, st)) for g, (st, r) in enumerate(
        ((x, "f6-live14b-" + v) for x in ("REVISED", "PENDING_VALIDATION") for v in ("v1", "v2")), 1)])


# ------------------------------------------------------------------------------------------------ test sınıfı
class ClaimTests(unittest.TestCase):
    maxDiff = None


def _make(claim):
    def t(self):
        ms = list(re.finditer(claim.pattern, R, re.S))
        if not ms:
            self.fail("[%s] %s\n  Rapordaki ifade bulunamadı (regex eşleşmedi). Rapor metni değişmiş olabilir ya da iddia "
                      "raporda yok.\n  regex: %s" % (claim.cid, claim.desc, claim.pattern[:300]))
        errs = []
        for m in ms:
            ln = line_of(m.start())
            for g, label, fn, scale, mode in claim.checks:
                raw = m.group(g)
                try:
                    rep = num(raw)
                except ValueError:
                    errs.append("  satır %d: %s: rapordaki '%s' sayı değil" % (ln, label, raw))
                    continue
                try:
                    src = fn() * scale
                except Exception as e:  # kaynak bulunamadı
                    errs.append("  satır %d: %s: kaynak okunamadı (%s: %s)" % (ln, label, type(e).__name__, e))
                    continue
                tol = 1e-9 if mode == "exact" else tol_for(raw)
                if abs(rep - src) > tol:
                    errs.append("  satır %d: %s: raporda %s, kaynakta %.6g (tolerans ±%.3g)" % (ln, label, raw.strip(), src, tol))
        if errs:
            self.fail("[%s] %s\n%s" % (claim.cid, claim.desc, "\n".join(errs)))
    return t


for _c in CLAIMS:
    setattr(ClaimTests, "test_" + _c.cid, _make(_c))


# ================================================================================================ a. yollar ve görseller
KNOWN_ROOTS = ("results/", "py/", "scripts/", "infra/", "docs/", "schemas/", "rules/", "models/", "features/", "flink-job/",
               "course-assets-v1/", "img/", "tests/")
FILE_EXT = ("md", "json", "txt", "png", "py", "sh", "hql", "yaml", "yml", "java", "avsc", "csv", "log", "pptx", "env", "xml", "jsonl")
SKIP_PREFIX = ("export/", "export_runs/", "cache/", "dist/", "/", "~", "http", "hdfs:", "seis.", "edu.", "<")


def _path_tokens():
    out = []
    for m in re.finditer(r"`([^`\n]+)`", R):
        for tok in m.group(1).split():
            dot = tok.startswith(".") and len(tok) > 1 and tok[1].isalpha() and "/" in tok   # .github/... gizli dizinler
            tok = ("." if dot else "") + tok.strip(",;:.()'\"")
            if not tok or tok in FILE_EXT or any(c in tok for c in "<>$={}…|") or tok.startswith(SKIP_PREFIX) or tok.startswith("--"):
                continue
            if "/" in tok.strip("/") or tok.rsplit(".", 1)[-1] in FILE_EXT:
                if tok.rsplit(".", 1)[-1] in FILE_EXT or tok.endswith("/") or tok.startswith(KNOWN_ROOTS):
                    out.append((line_of(m.start()), tok))
    return out


_ALL_FILES = None


def _exists(tok):
    global _ALL_FILES
    base = [ROOT / tok, ROOT / "docs" / "report" / tok]
    for p in base:
        if "*" in tok:
            if glob.glob(str(p)):
                return True
        elif p.exists():
            return True
    if _ALL_FILES is None:
        _ALL_FILES = [p.relative_to(ROOT).as_posix() for p in repo_files()]
        _ALL_FILES += ["course-assets-v1/" + p.relative_to(ROOT / "course-assets-v1").as_posix() for p in (ROOT / "course-assets-v1").rglob("*")
                       ] if (ROOT / "course-assets-v1").exists() else []
    t = tok.rstrip("/")
    if "*" in t:
        import fnmatch
        return any(fnmatch.fnmatch(f, "*/" + t) or fnmatch.fnmatch(f, t) for f in _ALL_FILES)
    return any(f.endswith("/" + t) or f == t or f.startswith(t + "/") or ("/" + t + "/") in f for f in _ALL_FILES)


# Kurs paketinden gelen ve zip'te yeniden dağıtılmayan dosyalar (rapor §4: paket repo köküne açılır)
COURSE_FILES = ("stations.csv", "catalog_fixtures_expected.json")


def _course_file_unchecked(tok):
    """Kurs paketi açılmamışken (teslim zip'i) kursun dosyalarına giden yollar denetlenemez."""
    if (ROOT / "course-assets-v1").exists():
        return False
    return tok.startswith("course-assets-v1/") or tok.rstrip("/") in COURSE_FILES


class PathTests(unittest.TestCase):
    def test_a1_local_paths_exist(self):
        """Raporda backtick içinde geçen her yerel dosya/dizin yolu repoda var mı (glob ve kısaltmalar dahil)."""
        missing = []
        seen = set()
        for ln, tok in _path_tokens():
            if tok in seen:
                continue
            seen.add(tok)
            if not _exists(tok):
                if _course_file_unchecked(tok):
                    continue   # kurs paketinin dosyası; paket açılmamış (ör. teslim zip'inden çalıştırılınca) -> denetlenemez
                missing.append("  satır %d: `%s`" % (ln, tok))
        self.assertEqual([], missing, "Raporda geçen ama repoda bulunamayan yollar (%d):\n%s" % (len(missing), "\n".join(missing)))

    def test_a2_images_exist(self):
        """![...](yol) görsellerinin hepsi var ve boş değil (PNG imzası)."""
        bad = []
        n = 0
        for m in re.finditer(r"!\[([^\]]*)\]\(([^)]+)\)", R):
            n += 1
            p = (ROOT / "docs" / "report" / m.group(2)).resolve()
            if not p.exists():
                bad.append("  satır %d: görsel yok: %s" % (line_of(m.start()), m.group(2)))
            elif p.suffix == ".png" and p.read_bytes()[:8] != b"\x89PNG\r\n\x1a\n":
                bad.append("  satır %d: PNG değil: %s" % (line_of(m.start()), m.group(2)))
        self.assertGreater(n, 10, "raporda beklenenden az görsel (%d)" % n)
        self.assertEqual([], bad, "\n".join(bad))

    def test_a3_every_hive_image_has_text_source(self):
        """docs/report/img görsellerinin metin kaynağı (term_png) repoda var mı: her img/*.png rapordan referanslı olmalı."""
        refd = {Path(m.group(2)).name for m in re.finditer(r"!\[([^\]]*)\]\(([^)]+)\)", R)}
        unref = [p.name for p in (ROOT / "docs" / "report" / "img").glob("*.png") if p.name not in refd]
        self.assertEqual([], unref, "docs/report/img altında rapordan referanssız görseller: %s" % unref)

    def test_a4_pdf_matches_markdown(self):
        """report.pdf var, report.md'den eski değil ve anahtar sayıları içeriyor (pdftotext varsa)."""
        pdf = ROOT / "docs" / "report" / "report.pdf"
        self.assertTrue(pdf.exists(), "docs/report/report.pdf yok")
        if REPORT_PATH.stat().st_mtime > pdf.stat().st_mtime + 2:
            self.fail("report.pdf, report.md'den eski (md %.0f s sonra değişmiş): PDF'i yeniden üret "
                      "(python py/report_pdf.py docs/report/report.md docs/report/report.pdf)"
                      % (REPORT_PATH.stat().st_mtime - pdf.stat().st_mtime))
        if not shutil.which("pdftotext"):
            self.skipTest("pdftotext yok: PDF içeriği doğrulanamadı")
        txt = subprocess.run(["pdftotext", "-enc", "UTF-8", "-layout", str(pdf), "-"], capture_output=True, encoding="utf-8").stdout
        missing = [s for s in ("0.941", "29 / 78 / 155", "doi:10.7909/C3WD3xH1", "doi:10.7914/SN/CI", "f6-exp4d", "−7.25", "Honest limits")
                   if s not in txt]
        self.assertEqual([], missing, "PDF metninde bulunmayan anahtar ifadeler: %s" % missing)


# ================================================================================================ b. run_id'ler
RUN_PREFIX = r"(?:f6|exp2|uc3|uc4|dev|a1|spike|demo|train|v)"
RUN_RE = re.compile(r"(?<![\w/\-.])(" + RUN_PREFIX + r"-[A-Za-z0-9_.]+(?:-[A-Za-z0-9_.]+)*)")


def report_run_ids():
    ids = {}
    for m in RUN_RE.finditer(R):
        tok = m.group(1).rstrip(".")
        pre = R[max(0, m.start() - 2): m.start()]
        if re.search(r"\d{4}-\d\d-\d\d$", tok) or tok.endswith("-from") or pre == "--":
            continue  # tarihli klasör adları ve --uc3-live-from gibi bayraklar
        if R[m.end() - 1: m.end() + 2].startswith(("-*", "*")) or R[m.end(): m.end() + 2] in ("-*", "*`"):
            continue  # "f6-lat-*" gibi koşu ailesi kalıpları tek bir run_id değildir
        ids.setdefault(tok, line_of(m.start()))
        # "base / -L5000", "-p1/-p2/-p4" kısaltmalarını aç
        tail = R[m.end(): m.end() + 40]
        mm = re.match(r"((?:\s*/\s*`?-[\w]+`?)+)", tail)
        if mm:
            base = re.sub(r"-(?:L\d+|p\d|j\d|v\d)$", "", tok)
            for suf in re.findall(r"-[\w]+", mm.group(1)):
                ids.setdefault(base + suf, line_of(m.start()))
    # sonuç klasörü adları (results/<faz>-<tarih>) run_id değildir
    for d in list(ids):
        if d.startswith(("spike-dev-", "demo-demo-")) or d.endswith(("-dev-2026-12-04",)):
            ids.pop(d)
    return ids


def _results_blob():
    if not hasattr(_results_blob, "v"):
        names, blob = [], []
        for p in (ROOT / "results").rglob("*"):
            if p.is_file():
                names.append(str(p.relative_to(ROOT)))
                if p.suffix != ".png":
                    try:
                        blob.append(p.read_text(encoding="utf-8", errors="ignore"))
                    except Exception:
                        pass
        _results_blob.v = (" ".join(names), "\n".join(blob))
    return _results_blob.v


class RunIdTests(unittest.TestCase):
    def test_b1_run_ids_found_in_evidence(self):
        """Rapordaki her run_id experiment_runs_all.txt'te ya da results altında bir dosya adında/içeriğinde geçiyor."""
        names, blob = _results_blob()
        runs_txt = (F6 / "experiment_runs_all.txt").read_text(encoding="utf-8")
        ids = report_run_ids()
        self.assertGreater(len(ids), 30, "run_id ayrıştırması beklenenden az (%d)" % len(ids))
        missing = ["  satır %d: %s" % (ln, i) for i, ln in sorted(ids.items(), key=lambda x: x[1])
                   if i not in runs_txt and i not in names and i not in blob]
        self.assertEqual([], missing, "Raporda geçen ama kanıtta bulunmayan run_id'ler:\n" + "\n".join(missing))

    def test_b2_run_ids_have_experiment_runs_row(self):
        """Spec §5.6: her koşunun experiment_runs satırı olmalı: rapordaki run_id'lerin repodaki bir experiment_runs
        dökümünde (experiment_runs_all.txt, denetim4 tablosu, faz1/faz2 Hive çıktıları) satırı var mı.
        (spike koşuları raporda açıkça satırsız diye belirtilmiştir ve hariç tutulur.)"""
        dumps = [F6 / "experiment_runs_all.txt", DEN4 / "experiment_runs_table.txt", RESULTS / "faz1-dev-2026-12-04" / "hive_experiment_runs.txt",
                 RESULTS / "faz2-dev-2026-12-04" / "hive_queries.txt", RESULTS / "faz3-dev-2026-12-04" / "hive_uc2_acceptance.txt"]
        dumps += sorted(RESULTS.glob("provenance-*/experiment_runs*.txt")) + [RESULTS / "final-check-2026-12-26" / "experiment_runs.txt"]
        blob = "\n".join(p.read_text(encoding="utf-8", errors="ignore") for p in dumps if p.exists())
        # §7'de "Rows not in the archive: ..." cümlesinde açıkça adı geçenler bilinen eksik sayılır (görünür kalır)
        m = re.search(r"Rows not in the archive:(.*?)(?:\n\n|$)", R, re.S)
        declared = set(re.findall(r"`([A-Za-z0-9._-]+)`", m.group(1))) if m else set()
        ids = report_run_ids()
        missing = []
        for i, ln in sorted(ids.items(), key=lambda x: x[1]):
            if i.startswith("spike-") or i.startswith("demo-demo"):
                continue
            if not re.search(r"(^|[\s|])" + re.escape(i) + r"(\s|\||$)", blob, re.M) and i not in declared:
                missing.append("  satır %d: %s" % (ln, i))
        self.assertEqual([], missing,
                        "Raporda adı geçen ama repodaki hiçbir experiment_runs dökümünde satırı olmayan run_id'ler "
                        "(Hive'da olabilir; çevrimdışı doğrulanamaz):\n" + "\n".join(missing))

    def test_b3_provenance_facts(self):
        """§7: 34 satır, altısı -dirty, beşinin end_time'ı yok, üç eğitim satırı track=C; hızlar/ofsetler dolu."""
        rows = experiment_runs()
        self.assertEqual(34, len(rows), "dump satır sayısı")
        self.assertIn("34 runs", R)
        dirty = sorted(r["run_id"] for r in rows if "dirty" in r["code_commit"])
        self.assertEqual(6, len(dirty), "-dirty satırları: %s" % dirty)
        self.assertRegex(R, r"Six rows carry a `-dirty` commit")
        noend = [r["run_id"] for r in rows if r["end_time"] in ("", "NULL")]
        self.assertEqual(5, len(noend), "end_time'sız satırlar: %s" % noend)
        self.assertRegex(R, r"Five rows without `end_time`")
        c = [r["run_id"] for r in rows if r["track"] == "C"]
        self.assertEqual(3, len(c), "track=C satırları: %s" % c)
        for r in rows:
            keys = ["run_id", "track", "run_kind", "assets_version", "code_commit", "source_offsets", "replay_speed",
                    "reorder_lateness_ms", "start_time"]
            if r["run_kind"] != "train":  # eğitim satırlarında kural/hız/offset alanları anlamsız
                keys.append("rule_version")
            for k in keys:
                if r["run_kind"] == "train" and k in ("source_offsets", "replay_speed", "reorder_lateness_ms"):
                    continue
                self.assertTrue(r.get(k), "%s: %s boş" % (r["run_id"], k))

    def test_b4_latency_runs_are_speed_1_with_replay_offset(self):
        """Lead time için dört gecikme koşusu --speed 1 ve replay_offset_ms dolu; L = 1000/5000."""
        for run, L in (("f6-lat-m64-L1000", "1000"), ("f6-lat-m64-L5000", "5000"), ("f6-lat-m71-L1000", "1000"), ("f6-lat-m71-L5000", "5000")):
            r = run_row(run)
            self.assertEqual("1", r["replay_speed"], run)
            self.assertTrue(r["replay_offset_ms"].isdigit(), "%s replay_offset_ms boş" % run)
            self.assertEqual(L, r["reorder_lateness_ms"], run)
        for run in ("f6-live14b-v1", "f6-bounded14-p2"):
            self.assertEqual("max", run_row(run)["replay_speed"], run)

    def test_b5_every_number_names_a_run_id_in_uc_sections(self):
        """Spec §5.6: 'every number names its run_id' — §5.1–§5.5 ve §6.x bölümlerinin her biri en az bir run_id içermeli."""
        titles = ["5.1", "5.2", "5.3", "5.4", "5.5", "6.1", "6.2", "6.3", "6.4", "6.5"]
        ids = set(report_run_ids())
        missing = []
        for t in titles:
            body = find_section("### " + t) or find_section(t)
            if body is None:
                # find_section eşleştirir başlık metnini ('#' olmadan)
                body = next((b for k, b in __import__("audit_common").sections().items() if re.match(r"(%s)[ .]" % re.escape(t), k)), None)
            if body is None:
                missing.append("bölüm %s bulunamadı" % t)
            elif not any(i in body for i in ids):
                missing.append("bölüm %s: hiç run_id yok" % t)
        self.assertEqual([], missing)


# ================================================================================================ d. §8.2 içeriği
class Section82Tests(unittest.TestCase):
    def _need(self, pattern, what):
        self.assertRegex(R, pattern, "§8.2: raporda '%s' bulunamadı (regex %s)" % (what, pattern))

    def test_d1_track_and_why(self):
        self._need(r"(?m)^## 1\. Track and why", "track ve neden")
        self._need(r"Track C", "Track C")

    def test_d2_spike_four_items(self):
        sec = __import__("audit_common").sections()
        body = next((b for k, b in sec.items() if k.startswith("2. Technology spike")), "")
        self.assertTrue(body, "'Technology spike' bölümü yok")
        for what, pat in (("keyed state", r"Keyed state"), ("event-time timer on quiet partition", r"[Ee]vent-time timers on quiet partitions"),
                          ("live = bounded identical", r"Live = bounded"), ("Avro -> Hive", r"Flink Avro → Hive")):
            self.assertRegex(body, pat, "spike maddesi eksik: " + what)

    def test_d3_deployment_diagram(self):
        self._need(r"(?m)^## 3\. Deployment", "deployment bölümü")
        sec = __import__("audit_common").sections()
        body = next(b for k, b in sec.items() if k.startswith("3. Deployment"))
        self.assertIn("```", body, "deployment diyagramı (kod bloğu) yok")
        for comp in ("Kafka", "Flink", "HDFS", "Hive"):
            self.assertIn(comp, body, "diyagramda %s yok" % comp)

    def test_d4_how_to_run(self):
        self._need(r"(?m)^## 4\. How to run everything", "nasıl çalıştırılır")
        self.assertIn("run-job.sh live", R)
        self.assertIn("run-job.sh bounded", R)
        self.assertIn("score.sh", R)

    def test_d5_one_section_per_acceptance_check_and_experiment(self):
        for pat, what in ((r"### 5\.1 UC1", "UC1"), (r"### 5\.2 UC2", "UC2"), (r"### 5\.3 UC3", "UC3"), (r"### 5\.4 UC4", "UC4"),
                          (r"### 5\.5 The shared ML platform", "§4.5 ML platformu"), (r"### 6\.1 Experiment 1", "Deney 1"),
                          (r"### 6\.2 Experiment 2", "Deney 2"), (r"### 6\.3 Experiment 3", "Deney 3"), (r"### 6\.4 Experiment 4", "Deney 4"),
                          (r"### 6\.5 Experiment 5", "Deney 5"), (r"## 7\. Provenance \(experiment 6\)", "Deney 6")):
            self._need(pat, what)

    def test_d6_each_section_has_scorer_or_hive_evidence_and_image(self):
        """Her UC/deney bölümünde run_id + scorer/Hive çıktısı + görsel (Hive ekran görüntüsü) var."""
        import audit_common
        sec = audit_common.sections()
        problems = []
        for key in ("5.1 UC1", "5.2 UC2", "5.3 UC3", "5.4 UC4", "5.5 The shared ML", "6.1 Experiment 1", "6.2 Experiment 2",
                    "6.3 Experiment 3", "6.4 Experiment 4", "6.5 Experiment 5", "7. Provenance"):
            body = next((b for k, b in sec.items() if k.startswith(key)), None)
            if body is None:
                problems.append(key + ": bölüm yok")
                continue
            if "![" not in body:
                problems.append(key + ": görsel (Hive ekran görüntüsü) yok")
            if not RUN_RE.search(body) and not key.startswith("5.5"):  # §5.5 run_id eksikliği b5'te raporlanır
                problems.append(key + ": run_id yok")
            if key.startswith(("5.1", "5.2", "5.3", "5.4")) and "scorer" not in body.lower():
                problems.append(key + ": scorer çıktısına atıf yok")
        self.assertEqual([], problems, "\n".join(problems))

    def test_d6b_appendix_equals_scorer_files(self):
        """Ek A, py/report_appendix.py'nin kanıt dosyalarından ürettiği metnin aynısı (spec §8.2: the scorer's output)."""
        import sys
        sys.path.insert(0, str(ROOT / "py"))
        import report_appendix as ra
        self.assertEqual(ra.render(), R[R.index(ra.BEGIN): R.index(ra.END) + len(ra.END)],
                         "Ek A eski: python py/report_appendix.py docs/report/report.md")

    def test_d7_hard_problems_other_track_limits(self):
        self._need(r"(?m)^## 8\. Hardest data problems", "en zor veri problemleri")
        self._need(r"(?m)^## 9\. What another track would have done differently", "diğer track")
        self._need(r"(?m)^## 10\. Honest limits", "dürüst sınırlar")
        sec = __import__("audit_common").sections()
        body = next(b for k, b in sec.items() if k.startswith("9. What another track"))
        self.assertIn("Track A", body)
        self.assertIn("Track B", body)

    def test_d8_citations(self):
        self.assertIn("doi:10.7909/C3WD3xH1", R, "SCEDC DOI eksik")
        self.assertIn("doi:10.7914/SN/CI", R, "SCSN DOI eksik")

    def test_d9_names_and_student_numbers(self):
        """İsim / öğrenci no yer tutucusu duruyorsa KULLANICIYA kalan iş: skip ile görünür (pytest -rs)."""
        if re.search(r"<NAME SURNAME\s*[—-]\s*STUDENT NUMBER>", R):
            self.skipTest("TODO(kullanıcı): rapor satır 3'teki '<NAME SURNAME — STUDENT NUMBER>' yer tutucuları doldurulmalı "
                          "(spec §8.2: names and student numbers); slayt 1 de.")
        self.assertRegex(R, r"(?m)^\*\*Group members:\*\*.*\d{6,}", "öğrenci numarası (>=6 hane) görünmüyor")

    def test_d10_ai_usage_or_group_note_not_required(self):
        """Bilgi: spec AI kullanımı beyanı istemiyor; sadece rapor başlığında teslim tarihi 30 Aralık 2026 doğru mu."""
        self.assertRegex(R, r"Submission:\*\* 30 December 2026")

    def test_d11_report_body_length(self):
        n = len(R.split("## Appendix A")[0].splitlines())   # Ek A (scorer JSON'ları) sayılmaz
        self.assertTrue(700 <= n <= 1100, "rapor gövdesi %d satır (beklenen ~1 030)" % n)

    def test_d12_submission_zip_script_and_contents_rules(self):
        """§8.2 zip: package.sh var, rapor PDF'i/MD'yi, rules/models/schemas/hive DDL'i git'te izlenen dosyalardan alır.
        Zip'in kendisi üretilmedi (dist/ yok) -> skip: çevrimdışı doğrulanamaz."""
        sh = (ROOT / "scripts" / "package.sh").read_text(encoding="utf-8")
        self.assertIn("git ls-files", sh)
        for must_keep in ("rules/", "models/", "schemas/", "infra/hive/"):
            self.assertNotIn('"%s"' % must_keep, sh.split("skip_prefix")[1].split("\n")[0], "%s zip'ten dışlanıyor" % must_keep)
        if not (ROOT / ".git").exists():
            self.skipTest("git deposu yok (teslim zip'inden açılmış): izlenen dosyalar denetlenemez")
        tracked = subprocess.run(["git", "ls-files", "docs/report/report.pdf", "docs/report/report.md", "rules/v1.yaml", "rules/v2.yaml",
                                  "models/eew_magnitude/v1.json", "models/forecast_m3_7d/v1.json", "models/forecast_m3_7d/v2.json",
                                  "infra/hive/contract.hql", "schemas/triggers_avro.avsc"], cwd=ROOT, capture_output=True, text=True).stdout.split()
        self.assertEqual(9, len(tracked), "zip'e girecek dosyalar git'te izlenmiyor: %s" % tracked)
        if not (ROOT / "dist").exists():
            self.skipTest("TODO(kullanıcı): teslim .zip'i henüz üretilmedi (bash scripts/package.sh); içeriği çevrimdışı doğrulanamadı")


# ================================================================================================ e. spec sabitleri ↔ rules/v1.yaml ↔ rapor
SPEC_RULES = [
    # (bölüm, anahtar, spec değeri, spec alıntısı)
    ("uc1", "on", 4.0, "TRIGGER_ON when STA/LTA > 4.0"), ("uc1", "off", 1.5, "TRIGGER_OFF below 1.5"),
    ("uc1", "sta_s", 1.0, "last ~1 s (STA)"), ("uc1", "lta_s", 30.0, "~30 s (LTA)"),
    ("uc1", "gap_reset_s", 1.0, "after a gap longer than 1 s, reset"), ("uc1", "warmup_s", 30.0, "30 s warm-up"),
    ("uc1", "health_minute_s", 60, "Every minute, emit station health"), ("uc1", "max_chunk_ms", 2000, "2 s chunks"),
    ("uc2", "assoc_window_s", 15.0, "within 15 s of each other"), ("uc2", "assoc_radius_km", 150.0, "within 150 km of the first triggered station"),
    ("uc2", "preliminary_at", 3, "At the 3rd station emit PRELIMINARY"), ("uc2", "confirmed_at", 4, "at the 4th emit CONFIRMED"),
    ("uc2", "match_min_s", 0.0, "first trigger is 0–30 s after the origin time"), ("uc2", "match_max_s", 30.0, "0–30 s"),
    ("uc2", "match_radius_km", 150.0, "first station within 150 km of the epicentre"),
    ("uc2", "revision_window_s", 60.0, "re-match all pairs within ±60 s"), ("uc2", "unmatched_after_h", 24, "UNMATCHED = no catalog event within 24 h"),
    ("uc3", "count_min_mag", 1.5, "n_1d, n_7d, n_30d events of M ≥ 1.5"), ("uc3", "target_min_mag", 3.0, "M ≥ 3 (target/labels)"),
    ("uc3", "hours_since_cap", 8760, "hours_since_m3 capped at 8,760"), ("uc3", "horizon_days", 7, "next 7 days"),
    ("uc3", "label_cutoff_days", 14, "label_cutoff = t + 14 days"), ("uc3", "slot_hours", [0, 6, 12, 18], "slot tick at 00, 06, 12, 18 UTC"),
    ("uc3", "warmup_from", "2019-06-04T00:00:00Z", "warm-up from 2019-06-04"), ("uc3", "live_from", "2019-07-04T00:00:00Z", "slots before 2019-07-04 are is_warmup"),
    ("uc4", "window_s", 3.0, "first 3 s of P wave"), ("uc4", "stations", 3, "averaged over the first 3 stations"),
    ("uc4", "alert_min_mag", 4.0, "alert if M̂ ≥ 4.0"),
]


def _mk_rule_test(sec, key, val, quote):
    def t(self):
        got = rules("v1")[sec][key]
        if isinstance(val, float):
            ok = abs(float(got) - val) < 1e-9
        else:
            ok = got == val
        self.assertTrue(ok, "rules/v1.yaml %s.%s = %r, spec (%s) = %r" % (sec, key, got, quote, val))
    return t


class SpecConstantTests(unittest.TestCase):
    def test_e0_rule_version_tag(self):
        self.assertEqual("v1", rules("v1")["rule_version"])
        self.assertEqual("v2", rules("v2")["rule_version"])

    def test_e1_v2_differs_from_v1_only_by_on_threshold(self):
        a, b = rules("v1"), rules("v2")
        diff = []
        for s in a:
            if isinstance(a[s], dict):
                for k in a[s]:
                    if a[s][k] != b[s].get(k):
                        diff.append("%s.%s: %r -> %r" % (s, k, a[s][k], b[s].get(k)))
            elif a[s] != b.get(s) and s != "rule_version":
                diff.append("%s: %r -> %r" % (s, a[s], b.get(s)))
        self.assertEqual(["uc1.on: 4.0 -> 3.5"], diff, "v2, spec deney 3'ün örneği gibi yalnız on eşiğini değiştirmeli (4.0 -> 3.5)")

    def test_e2_report_states_the_same_constants(self):
        checks = [
            (r"TRIGGER_ON above 4\.0", "TRIGGER_ON above 4.0"), (r"TRIGGER_OFF below 1\.5", "TRIGGER_OFF below 1.5"),
            (r"after a gap > 1 s", "reset after gap > 1 s"), (r"30 s silent\s+warm-up", "30 s silent warm-up"),
            (r"15 s / 150 km", "15 s / 150 km association"), (r"PRELIMINARY at the 3rd station, CONFIRMED at the 4th", "3rd/4th station"),
            (r"0–30 s after origin, ≤ 150 km", "matching 0–30 s / 150 km"), (r"±60 s", "±60 s re-match"),
            (r"UNMATCHED after 24 h", "UNMATCHED after 24 h"), (r"decided at t \+ 14 d|labels decided at t \+ 14 d", "label cutoff t + 14 d"),
            (r"2019-06-04", "warm-up 2019-06-04"), (r"alert (?:if M̂ )?(?:≥|≥) 4\.0|alert ≥ 4\.0", "alert M̂ ≥ 4.0"),
            (r"3 s P window|3 s of P", "3 s window"), (r"1 − exp\(−7λ\)", "base-rate 1 − exp(−7λ)"), (r"8 760", "hours_since_m3 cap 8 760"),
            (r"6-hour slot", "6-hour slots"), (r"140 cells", "140 cells"), (r"\bM ≥ 3\b", "M ≥ 3 target"),
        ]
        missing = [w for pat, w in checks if not re.search(pat, R)]
        self.assertEqual([], missing, "Raporda spec sabiti açıkça yazılı değil: %s" % missing)

    def test_e3_windows_in_report(self):
        missing = []
        for pat, what in ((r"2019-07-04 → 07-18|2019-07-04 → 2019-07-18", "canlı 14 gün"), (r"5 stations", "Dev tier 5 istasyon"),
                          (r"2019-07-06", "Dev günü 2019-07-06"), (r"17:00.18:00", "spec §2.3 --speed 1 penceresi M6.4 2019-07-04 17:00–18:00"),
                          (r"02:45.03:45", "spec §2.3 --speed 1 penceresi M7.1 2019-07-06 02:45–03:45"),
                          (r"2000.2017 / 2018 /\s+2019", "UC3 train/val/test 2000–2017 / 2018 / 2019"),
                          (r"2010.2017", "UC4 train/validate 2010–2017 / 2018 (spec §2.3)"),
                          (r"2020-01-15", "katalog 2020-01-15'e kadar")):
            if not re.search(pat, R):
                missing.append(what)
        self.assertEqual([], missing, "Raporda spec penceresi/bölmesi yazılı değil: %s" % missing)

    def test_e4_model_json_training_splits(self):
        """Spec §2.3: UC3 2000–2017/2018/2019; UC4 2010–2017/2018 — modellerin eğitim meta verisinde."""
        f = J("models/forecast_m3_7d/v1.json")["training"]
        self.assertEqual(("2000-2017", "2018", "2019"), (f["train"], f["validate"], f["test"]))
        u = J("models/eew_magnitude/v1.json")["training"]
        self.assertEqual(("2010-2017", "2018"), (u["train"], u["validate"]))

    def test_e5_model_json_format(self):
        """Spec §4.5: model_name, model_version, type, feature_version, features, coefficients; type linear|logistic."""
        for p in sorted((ROOT / "models").glob("*/*.json")):
            d = J(str(p.relative_to(ROOT)))
            for k in ("model_name", "model_version", "type", "feature_version", "features", "coefficients"):
                self.assertIn(k, d, "%s: %s yok" % (p.name, k))
            self.assertIn(d["type"], ("linear", "logistic"), p.name)
            self.assertEqual(p.parent.name, d["model_name"])
            self.assertEqual(p.stem, d["model_version"])
            for f in d["features"]:
                self.assertIn(f, d["coefficients"], "%s: %s katsayısı yok" % (p.name, f))

    def test_e5b_delayed_label_reevaluation(self):
        """Spec §4.5: gecikmeli etiket join'i tahmini etiket gelince VE etiket değişince yeniden değerlendirir;
        rapor §5.5'te sayılar evaluation_label_versions.txt ile aynı."""
        sec = find_section("5.5 The shared ML platform")
        self.assertRegex(sec, r"again, as a new row, when a catalog revision changes the label")
        ev = read("results/latency-instep-2026-12-06/evaluation_label_versions.txt")
        m = re.search(r"f6-instep-m71-L1000: \d+ evaluation rows, label_version \{1: (\d+), 2: (\d+)\}", ev)
        self.assertIsNotNone(m)
        self.assertIn("%s UC4 predictions were evaluated and %s of them again" % m.groups(), sec)
        self.assertRegex(ev, r"b83b467db7f0503c .* label v1 = 4\.46\s+abs_err 0\.122")
        self.assertRegex(ev, r"b83b467db7f0503c .* label v2 = 4\.56\s+abs_err 0\.022")
        java = read("flink-job/src/main/java/edu/hpdp/seismicpulse/ml/DelayedLabelJoin.java")
        self.assertIn("labelVersion", java)

    def test_e6_forecast_features_match_spec(self):
        feats = J("models/forecast_m3_7d/v1.json")["features"]
        self.assertEqual(sorted(["n_1d", "n_7d", "n_30d", "n_m3_30d", "max_mag_7d", "hours_since_m3", "rate_ratio_7d", "fault_km"]), sorted(feats))
        self.assertEqual("logistic", J("models/forecast_m3_7d/v1.json")["type"])
        self.assertEqual("linear", J("models/eew_magnitude/v1.json")["type"])

    def test_e7_topics_and_retention(self):
        sh = read("infra/topics.sh")
        self.assertRegex(sh, r"mk seis\.waveform\.chunks 12")
        self.assertRegex(sh, r"mk seis\.catalog\.feed 1")
        self.assertIn("retention.ms=-1", sh, "kaynak topic'ler sonsuz tutulmalı (spec §3.3)")

    def test_e8_versions(self):
        pom = read("flink-job/pom.xml")
        self.assertRegex(pom, r"<flink\.version>2\.[12]\.\d+</flink\.version>", "Flink 2.1/2.2 (spec §6)")
        self.assertRegex(R, r"Flink 2\.2")
        dc = read("course-assets-v1/course-assets-v1/docker/docker-compose.yml") if (ROOT / "course-assets-v1").exists() else ""
        if dc:
            self.assertRegex(dc, r"kafka:4\.[1-9]")
            self.assertRegex(dc, r"hive:4\.0\.[1-9]")
            self.assertRegex(dc, r"hadoop:3\.4")

    def test_e9_requirements_cover_report_prereqs(self):
        req = read("requirements.txt").lower()
        for pkg in ("pyarrow", "fastavro", "confluent-kafka", "obspy", "numpy", "pandas", "scikit-learn", "matplotlib", "pillow", "markdown"):
            self.assertIn(pkg, req, "requirements.txt'te %s yok (rapor §4 listeliyor)" % pkg)


for _s, _k, _v, _q in SPEC_RULES:
    setattr(SpecConstantTests, "test_e10_rule_%s_%s" % (_s, _k), _mk_rule_test(_s, _k, _v, _q))


# ================================================================================================ §7 sözleşme tabloları
CONTRACT_COLUMNS = {
    "triggers_avro": ["trigger_id", "seed_id", "kind", "trigger_event_ms", "peak_ratio", "emitted_wall_ms"],
    "candidates_avro": ["candidate_id", "state", "first_trigger_event_ms", "stations", "catalog_event_id", "catalog_version"],
    "station_health_avro": ["seed_id", "minute_event_ms", "chunks", "duplicates", "chunks_too_late", "gap_seconds", "mean_delay_ms"],
    "predictions_avro": ["entity_id", "features", "prediction", "baseline", "alerted", "is_warmup", "event_ms",
                         "third_chunk_arrival_wall_ms", "ready_wall_ms", "emitted_wall_ms"],
    "region_profiles_pq": ["region_cell", "slot_start", "n_1d", "n_7d", "n_30d", "n_m3_30d", "max_mag_7d", "hours_since_m3",
                           "rate_ratio_7d", "fault_km", "is_warmup"],
    "experiment_runs": ["track", "run_kind", "assets_version", "code_commit", "source_offsets", "replay_speed", "replay_offset_ms",
                        "reorder_lateness_ms", "rule_version", "feature_version", "model_versions", "start_time", "end_time"],
}


def _mk_contract_test(table, cols):
    def t(self):
        fields = [f["name"] for f in J("schemas/%s.avsc" % table)["fields"]]
        miss = [c for c in cols + ["run_id"] if c not in fields]
        self.assertEqual([], miss, "schemas/%s.avsc'de spec §7 kolonları eksik: %s" % (table, miss))
        ddl = read("infra/hive/contract.hql")
        m = re.search(r"CREATE EXTERNAL TABLE IF NOT EXISTS %s \((.*?)\)\s*(?:--[^\n]*\n)?\s*(?:PARTITIONED BY \((.*?)\))?\s*STORED AS (\w+)" % table,
                      ddl, re.S)
        self.assertIsNotNone(m, "contract.hql'de %s tablosu yok" % table)
        body = m.group(1)
        miss = [c for c in cols + ["run_id"] if not re.search(r"\b%s\b" % c, body)]
        self.assertEqual([], miss, "contract.hql %s tablosunda eksik kolonlar: %s" % (table, miss))
        if table in ("triggers_avro", "candidates_avro"):
            self.assertIn("rule_version", m.group(2) or "", "UC1/UC2 tabloları rule_version ile bölünmeli")
        if table == "predictions_avro":
            self.assertIn("model_name", m.group(2) or "")
            self.assertIn("model_version", m.group(2) or "")
        if table in ("triggers_avro", "candidates_avro", "station_health_avro", "predictions_avro"):
            self.assertEqual("AVRO", m.group(3).upper())
            self.assertIn("dt", m.group(2) or "", "%s dt ile bölünmeli" % table)
        if table in ("region_profiles_pq", "experiment_runs"):
            self.assertEqual("PARQUET", m.group(3).upper())
    return t


class ContractTests(unittest.TestCase):
    def test_g_all_contract_tables_external_under_seismic(self):
        ddl = read("infra/hive/contract.hql")
        for tbl in CONTRACT_COLUMNS:
            self.assertRegex(ddl, r"CREATE EXTERNAL TABLE IF NOT EXISTS %s\b" % tbl)
        locs = re.findall(r"LOCATION '(/seismic/[^']+)'", ddl)
        self.assertGreaterEqual(len(locs), 15)
        self.assertEqual(1, len(re.findall(r"CREATE EXTERNAL TABLE IF NOT EXISTS triggers_avro\b", ddl)), "triggers_avro birden çok kez tanımlı")

    def test_g_parquet_time_columns_deviation_is_disclosed(self):
        """Spec §7: Parquet'te zamanlar TIMESTAMP. Bounded tablolarda *_ms BIGINT kalıyorsa rapor bunu sapma diye yazmalı."""
        ddl = read("infra/hive/contract.hql")
        m = re.search(r"CREATE EXTERNAL TABLE IF NOT EXISTS triggers_bounded \((.*?)\)", ddl, re.S)
        has_bigint = "trigger_event_ms BIGINT" in m.group(1)
        if has_bigint:
            self.assertRegex(R, r"Time columns \(deviation\)", "Parquet *_ms BIGINT sapması raporda açıklanmamış")


for _t, _cols in CONTRACT_COLUMNS.items():
    setattr(ContractTests, "test_g_columns_" + _t, _mk_contract_test(_t, _cols))


# ================================================================================================ f. komutlar
class CommandTests(unittest.TestCase):
    def test_f1_commands_reference_existing_scripts(self):
        """Raporda komut olarak (kod blokları ve backtick) geçen scripts/, infra/, py/ dosyaları repoda var mı."""
        pat = re.compile(r"(?<![\w/.\-])((?:scripts|infra|py)/[\w./\-]+\.(?:sh|py|hql|yml|yaml))")
        missing, seen = [], set()
        for m in pat.finditer(R):
            p = m.group(1)
            if p in seen:
                continue
            seen.add(p)
            if not (ROOT / p).exists():
                missing.append("  satır %d: %s" % (line_of(m.start()), p))
        self.assertGreater(len(seen), 25, "beklenenden az script bulundu (%d)" % len(seen))
        self.assertEqual([], missing, "Raporda komut olarak geçen ama repoda olmayan dosyalar:\n" + "\n".join(missing))

    def test_f2_documented_experiment_scripts_exist(self):
        for s in ("exp2_late.sh", "exp3_v2.sh", "exp4_kill.sh", "exp5_formats.sh", "exp5_isolated.sh", "demo.sh", "stop-live.sh", "score.sh",
                  "publish_ml.sh", "load_catalog_csv.sh", "prefetch_waveforms.py", "hive.sh", "package.sh"):
            self.assertTrue((ROOT / "scripts" / s).exists(), "scripts/%s yok" % s)
        for s in ("compose.sh", "topics.sh", "run-job.sh"):
            self.assertTrue((ROOT / "infra" / s).exists(), "infra/%s yok" % s)

    def test_f3_hive_scripts_referenced_exist(self):
        for q in ("contract.hql", "repair.hql", "uc2_acceptance.hql", "uc3_acceptance.hql", "uc4_acceptance.hql", "exp1_reconcile.hql",
                  "exp2_counts.hql", "exp2_keys.hql", "exp3_v2.hql", "exp4_faults.hql", "exp5_parallelism.hql", "lat_L1_vs_L5.hql",
                  "m64_first_trigger.hql", "exp1_extra.hql"):
            self.assertTrue((ROOT / "infra" / "hive" / q).exists(), "infra/hive/%s yok" % q)

    def test_f4_python_scripts_compile(self):
        bad = []
        for p in sorted((ROOT / "py").glob("*.py")):
            try:
                compile(p.read_text(encoding="utf-8"), str(p), "exec")
            except Exception as e:  # noqa: BLE001
                bad.append("%s: %s" % (p.name, str(e)[:120]))
        self.assertEqual([], bad)


# ================================================================================================ arıtma: aritmetik ve iç tutarlılık
class ConsistencyTests(unittest.TestCase):
    def test_h1_message_counts(self):
        self.assertEqual(59301449, 44786249 + 14515200)
        self.assertEqual(14515200, 12 * 1209600)
        self.assertEqual(1209600, 14 * 86400)
        self.assertEqual(59301449, int(_total_msgs()), "canonical_topic_offsets.txt toplamı")
        for s in ("59 301 449", "44 786 249", "14 515 200"):
            self.assertIn(s, R, "raporda %s yok" % s)

    def test_h2_uc3_slot_count(self):
        self.assertEqual(101360, 724 * 140)
        self.assertEqual(204400, 365 * 4 * 140)
        self.assertEqual(126000, 900 * 140)
        self.assertEqual(93600, 126000 - 32400)
        self.assertEqual(32400, 36 * 900)

    def test_h3_budget_components_sum_to_total(self):
        """Gecikme bütçesi satırları raporun yuvarlamasıyla toplamı veriyor mu (±0.03 s)."""
        rows = []
        for lab in ("origin → first trigger", "P walk-out", "3 s P window", "chunking: window end", "waiting: arrival", "scoring: ready"):
            m = re.search(r"\| " + re.escape(lab) + r"[^|]*\|" + r"".join([r" " + NUMB + r" \|"] * 4), R)
            self.assertIsNotNone(m, lab)
            rows.append([num(m.group(i)) for i in range(1, 5)])
        tot = re.search(r"\| \*\*origin → alert\*\* \|" + r"".join([r" " + NUMB + r" \|"] * 4), R)
        self.assertIsNotNone(tot)
        for j in range(4):
            self.assertAlmostEqual(sum(r[j] for r in rows), num(tot.group(j + 1)), delta=0.03,
                                   msg="bütçe sütun %d: bileşenler toplamı != raporlanan toplam" % (j + 1))

    def test_h4_uc4_hits_misses_relation(self):
        """M ≥ 4 olay sayısı = hits + misses; iki pencere ve 14 gün için tutarlı: 29 + 78 = 107; 1 + 4 = 5; 14 + 26 = 40."""
        for run in ("f6-lat-m64-L1000", "f6-lat-m71-L1000"):
            v = jv(lat(run), "uc4", "v1")
            self.assertGreater(v["hits"] + v["misses"], 0)
        v = jv(A_234, "uc4", "v1")
        self.assertEqual(107, v["hits"] + v["misses"])
        self.assertAlmostEqual(155 / 14.0, 11.07, places=1)
        self.assertIn("about 11 per day", R)

    def test_h5_exp1_same_plus_only_bounded_equals_bounded(self):
        for name in ("triggers", "station_health (rows)", "candidate_states", "uc4_features", "region_profiles"):
            v = hive_first_col(E1H, name)
            self.assertEqual(v[1], v[2] + v[3] + v[4] + v[5], "%s: bounded != identical + differ + only_live + only_bounded" % name)

    def test_h6_ridgecrest_paragraph_maxmag_claim(self):
        """§5.3 Ridgecrest paragrafı: M6.4–M7.1 arasında n_7d 54 → 1 149; max_mag_7d ilk iki slotta 4.61 / 4.87 (M6.4'ün ilk
        katalog sürümü komşu hücrede), 07-05 06:00'dan itibaren 6.4. Rapordaki sayılar kaynakla (uc3_plots.json) aynı mı."""
        rows = [r for r in jv(PLOTS, "ridgecrest") if "2019-07-04T18" <= r["slot"][:13] <= "2019-07-06T00"]
        self.assertEqual(54.0, rows[0]["n_7d"])
        self.assertEqual(1149.0, rows[-1]["n_7d"])
        below = [(r["slot"][:16], r["max_mag_7d"]) for r in rows if abs(r["max_mag_7d"] - 6.4) > 1e-9]
        first64 = next(r["slot"][:16] for r in rows if abs(r["max_mag_7d"] - 6.4) <= 1e-9)
        self.assertEqual([("2019-07-04T18:00", 4.61), ("2019-07-05T00:00", 4.87)], below)
        self.assertEqual("2019-07-05T06:00", first64)
        self.assertRegex(R, r"n_7d rose from 54 to 1\s?149")
        self.assertRegex(R, r"max_mag_7d was only 4\.61 and 4\.87 in the first two slots")
        self.assertRegex(R, r"max_mag_7d is 6\.4 from the 07-05 06:00 slot")
        self.assertNotRegex(R, r"1\s?149 with max_mag_7d 6\.4", "eski (yanlış) ifade raporda kalmış")

    def test_h7_uc3_calibration_has_10_bins_and_plot_matches_scorer(self):
        cal = jv(UC3S, "uc3", "v1/2019", "calibration")
        self.assertEqual(10, len(cal))
        plot = jv(PLOTS, "calibration_2019")
        self.assertEqual([b["n"] for b in cal], [b["n"] for b in plot], "kalibrasyon grafiği verisi scorer ile aynı değil")
        self.assertEqual(204400, sum(b["n"] for b in cal))

    def test_h8_no_pending_label_in_scored_rows(self):
        for rel, key in ((UC3S, "v1/2018"), (UC3S, "v1/2019"), (UC3LIVE, "v1/2019"), (UC3W18, "v1/2019"), (A_234, "v1/2019")):
            self.assertEqual(0, jv(rel, "uc3", key, "pending_label"), "%s %s: PENDING_LABEL > 0" % (rel, key))

    def test_h9_utc_mentioned_and_local_time_pitfall(self):
        self.assertRegex(R, r"All\s+timestamps in tables, queries and this report are UTC")
        self.assertRegex(R, r"2019-07-06 03:19:53 UTC, 5 July local time")

    def test_h10_small_files_discussed_and_measured(self):
        self.assertRegex(R, r"(?m)^- \*\*Small files\.\*\*")
        self.assertRegex(R, r"12 321 files in its\s+eight tables, 786 of them")

    def test_h11_pitfall_accuracy_and_random_split(self):
        self.assertRegex(R, r"never counts? PENDING_LABEL|never counted as 0")
        self.assertRegex(R, r"random split")
        self.assertRegex(R, r"(?i)splits are by time")

    def test_h12_catalog_in_step_measured(self):
        """Spec §3.2 (iki producer aynı --wall-zero ile adımlı): adımlı katalog koşuları rapordaki sayılarla aynı mı.
        results/latency-instep-2026-12-06/summary.json: bölünmüş UC2 scorer'ın karar ölçütlerinde f6-lat-* ile aynı;
        tek operatörlü kod (…-old) puanlama gecikmesi p95 ≈ 25 s, en çok ≈ 44 s."""
        summ = J("results/latency-instep-2026-12-06/summary.json")["runs"]
        for run in ("f6-instep-m71-L1000", "f6-instep-m64-L1000"):
            self.assertTrue(all(summ[run]["scorer_equal_to_reference"].values()), run)
        old = summ["f6-instep-m71-L1000-old"]["scoring_latency_ms"]
        self.assertEqual(25, round(old["p95"] / 1000))
        self.assertEqual(44, int(old["max"] / 1000))
        self.assertRegex(R, r"\*\*Catalog in step with the waveforms \(spec §3\.2\)\.\*\*")
        self.assertRegex(R, r"delayed alerts by up to 44 s \(p95 25 s\)")
        self.assertRegex(R, r"\*\*Catalog in step only in the latency windows\.\*\*")
        self.assertNotRegex(R, r"Not measured|penalty is derived from the operator's logic")

    def test_h13_exp4_scored_by_course_scorer(self):
        """Deney 4'ün tekrarı (f6-exp4e) kursun scorer'ıyla: live ve referansın karar ölçütleri aynı, rapor sayıları JSON'la aynı."""
        a = J("results/exp4-f6-exp4e/scorer_f6-exp4e.json")
        b = J("results/exp4-f6-exp4e/scorer_f6-exp4e-ref.json")
        for k in ("triggers", "precision", "recall"):
            self.assertEqual(a["uc1"][k], b["uc1"][k], k)
        for k in ("candidates", "matched_rate"):
            self.assertEqual(a["uc2"][k], b["uc2"][k], k)
        for k in ("predictions", "mae_magnitude", "hits", "misses", "false_alarms"):
            self.assertEqual(a["uc4"]["v1"][k], b["uc4"]["v1"][k], k)
        self.assertRegex(R, r"UC1 2 107 triggers, precision %.3f, recall %.3f" % (a["uc1"]["precision"], a["uc1"]["recall"]))
        self.assertRegex(R, r"UC4 234 predictions, MAE %.3f, 16 / 29 / 60" % a["uc4"]["v1"]["mae_magnitude"])
        self.assertNotRegex(R, r"Experiment 4 was not scored by the course scorer")

    def test_h14_exp3_catchup_and_v2_scorer(self):
        """Deney 3: 14 gün paralel koşu açıkça yazılı; geç başlayan v2'nin catch-up'ı (bir gün) ve v2'nin kursun scorer'ıyla
        skoru rapordaki sayılarla aynı (results/exp3-catchup-exp3cu-v2/)."""
        self.assertRegex(R, r"\*\*Experiment 3 at two scales\.\*\*")
        cu = J("results/exp3-catchup-exp3cu-v2/catchup.json")
        self.assertEqual(4234578, cu["topic_messages"])
        self.assertRegex(R, r"4 234 578 messages")
        self.assertRegex(R, r"re-processed %.1f s after submission" % cu["v2_submit_to_end_s"])
        v1 = J("results/exp3-catchup-exp3cu-v2/scorer_exp3cu-v1.json")
        v2 = J("results/exp3-catchup-exp3cu-v2/scorer_exp3cu-v2.json")
        e2 = J("results/denetim4-2026-12-06/exp2_scorer/scorer_exp2-j0-L1000.json")
        for k in ("triggers", "matched", "precision", "recall"):
            self.assertEqual(e2["uc1"][k], v1["uc1"][k], "v1 catch-up ↔ exp2-j0-L1000 UC1 %s" % k)
        for k in ("candidates", "matched_rate", "false_candidates_per_day", "catalog_recall_m2_5_within_100km"):
            self.assertEqual(e2["uc2"][k], v1["uc2"][k], "v1 catch-up ↔ exp2-j0-L1000 UC2 %s" % k)
        self.assertAlmostEqual(0.4105, v2["uc3"]["v2/2019"]["brier_skill"], places=4)
        self.assertRegex(R, r"0\.01712 / \*\*0\.4105\*\*")
        self.assertRegex(R, r"47 728 / %.3f / %.3f" % (v2["uc1"]["precision"], v2["uc1"]["recall"]))

    def test_h15_ordering_fixtures_are_5_cases_x_2_lateness(self):
        """Rapor: 'five course fixtures × L = 1 s and 5 s = 10 / 10 cases'. Kurs fixture'ında 5 vaka × L=1s/L=5s var mı,
        Java testi iki L değerini de dönüyor mu (testin kendisi çevrimdışı çalıştırılamaz: NOT-VERIFIABLE-OFFLINE)."""
        fx = ROOT / "course-assets-v1" / "course-assets-v1" / "fixtures"
        if not fx.exists():
            self.skipTest("course-assets-v1 açılmamış: fixture'lar doğrulanamadı")
        cases = J("course-assets-v1/course-assets-v1/fixtures/ordering_expected.json")["cases"]
        self.assertEqual(5, len(cases), list(cases))
        for name, d in cases.items():
            self.assertIn("L=1s", d, name)
            self.assertIn("L=5s", d, name)
        jt = read("flink-job/src/test/java/edu/hpdp/seismicpulse/uc1/OrderingFixturesTest.java")
        self.assertIn("new long[]{1000, 5000}", jt)
        self.assertRegex(R, r"10 / 10")

    def test_h16_catalog_fixture_checks_are_nine(self):
        """Rapor: 'Uc3EngineTest: the 9 checks of catalog_fixtures_expected.json pass' — beklenen dosyada 9 yaprak değer var mı."""
        fx = ROOT / "course-assets-v1" / "course-assets-v1" / "fixtures" / "catalog_fixtures_expected.json"
        if not fx.exists():
            self.skipTest("course-assets-v1 açılmamış")
        d = J("course-assets-v1/course-assets-v1/fixtures/catalog_fixtures_expected.json")

        def leaves(x):
            return sum(leaves(v) for v in x.values()) if isinstance(x, dict) else 1
        self.assertEqual(9, sum(leaves(v) for k, v in d.items() if k != "note"))
        self.assertRegex(R, r"the 9 checks of `catalog_fixtures_expected\.json`")
        self.assertTrue((ROOT / "flink-job/src/test/java/edu/hpdp/seismicpulse/uc3/Uc3EngineTest.java").exists())

    def test_h17_latency_runs_overlap_is_disclosed(self):
        """Dört --speed 1 gecikme koşusu experiment_runs'a göre AYNI ANDA koştu (başlangıçlar < 1 dk fark, ~64 dk süre).
        Gecikme ölçümü tek dizüstüde bu eşzamanlılıkla yapıldı; rapor eşzamanlılığı açıklamalı (ölçüm koşulu)."""
        from datetime import datetime
        f = "%Y-%m-%d %H:%M:%S.%f"
        st = []
        for run in BRUNS:
            r = run_row(run)
            st.append((datetime.strptime(r["start_time"] if "." in r["start_time"] else r["start_time"] + ".0", f),
                       datetime.strptime(r["end_time"] if "." in r["end_time"] else r["end_time"] + ".0", f)))
        overlap = max(a for a, _ in st) < min(b for _, b in st)
        if not overlap:
            self.skipTest("gecikme koşuları ardışık")
        import audit_common
        sec = audit_common.sections()
        scope = "".join(b for k, b in sec.items() if k.startswith(("5.4", "6.5")))
        disclosed = re.search(r"(?i)(concurrent|simultaneous|at the same time|in parallel|ran together|four (?:live )?jobs)", scope)
        self.assertTrue(disclosed, "f6-lat-m64/m71 × L1000/L5000 dört live koşu aynı anda (%s .. %s) aynı dizüstüde koştu; "
                                   "raporda eşzamanlılık / kaynak çekişmesi belirtilmemiş" % (min(a for a, _ in st), max(b for _, b in st)))

    def test_h18_cited_commits_exist_and_code_identical(self):
        """Rapordaki commit kısaltmaları git geçmişinde var; f1cc45d..8ebf376 arasında flink-job/src/main, rules, models değişmemiş
        (deney 1'in 'aynı kod' iddiası)."""
        def git(*a):
            return subprocess.run(["git", *a], cwd=ROOT, capture_output=True, text=True)
        if git("rev-parse", "--git-dir").returncode != 0:
            self.skipTest("git deposu yok")
        cited = sorted(set(re.findall(r"`([0-9a-f]{7})(?:-dirty)?`", R)))
        cited = [c for c in cited if re.fullmatch(r"[0-9a-f]{7}", c) and not re.fullmatch(r"\d{7}", c)]
        missing = [c for c in cited if git("cat-file", "-e", c + "^{commit}").returncode != 0]
        self.assertEqual([], missing, "raporda geçen ama git'te olmayan commit'ler: %s" % missing)
        d = git("diff", "--stat", "f1cc45d", "8ebf376", "--", "flink-job/src/main", "rules", "models")
        self.assertEqual("", d.stdout.strip(), "f1cc45d..8ebf376 arasında kod/kural/model değişmiş:\n" + d.stdout)


if __name__ == "__main__":
    unittest.main()
