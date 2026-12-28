"""Raporun Ek A'sını (kursun scorer'ının JSON çıktıları, spec §8.2) kanıt dosyalarından üretir; elle yazılmaz.

    python py/report_appendix.py docs/report/report.md

`<!-- scorer-json:begin -->` … `<!-- scorer-json:end -->` arasını yeniden yazar. Değerler değiştirilmez; yalnız UC3'ün
kalibrasyon listeleri çıkarılır (10 kutu × dönem; dosyalarda ve §5.3'teki grafikte durur) ve satırlar sarılır.
tests/report, ek ile dosyaların aynı olduğunu denetler.
"""
import json
import os
import sys
import textwrap

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
BEGIN, END = "<!-- scorer-json:begin -->", "<!-- scorer-json:end -->"
F6, FX = "results/faz6-full-2026-12-05/", "results/fixes-2026-12-05/"
FILES = [
    ("§5 and §6.1, UC1 on the full tier, live", F6 + "exp1/scorer_f6-live14b-v1_uc1.json"),
    ("§5 and §6.1, UC2–UC4 on the full tier, live", F6 + "exp1/scorer_f6-live14b-v1_uc234.json"),
    ("§5 and §6.1, UC1–UC4 on the full tier, bounded", F6 + "exp1/scorer_f6-bounded14-p2.json"),
    ("§5.3, UC3 on 2018 and 2019", FX + "uc3-score-v1c/scorer.json"),
    ("§5.4, UC4 on 2018", FX + "uc4-eval-2018/scorer.json"),
    ("§5.4, M7.1 hour, L = 1 s", F6 + "latency/f6-lat-m71-L1000/scorer.json"),
    ("§5.4, M7.1 hour, L = 5 s", F6 + "latency/f6-lat-m71-L5000/scorer.json"),
    ("§5.4, M6.4 hour, L = 1 s", F6 + "latency/f6-lat-m64-L1000/scorer.json"),
    ("§5.4, M6.4 hour, L = 5 s", F6 + "latency/f6-lat-m64-L5000/scorer.json"),
    ("§6.2, jitter 0, L = 1 s", "results/denetim4-2026-12-06/exp2_scorer/scorer_exp2-j0-L1000.json"),
    ("§6.2, jitter 0, L = 5 s", "results/denetim4-2026-12-06/exp2_scorer/scorer_exp2-j0-L5000.json"),
    ("§6.2, jitter 5 s, L = 1 s", "results/denetim4-2026-12-06/exp2_scorer/scorer_exp2-j5-L1000.json"),
    ("§6.2, jitter 5 s, L = 5 s", "results/denetim4-2026-12-06/exp2_scorer/scorer_exp2-j5-L5000.json"),
    ("§6.3, UC1 of v2 on the 14 days", "results/exp3-v2-14days-2026-12-28/scorer_f7-bounded14-v2_uc1.json"),
    ("§6.3, UC2–UC4 of v2 on the 14 days", "results/exp3-v2-14days-2026-12-28/scorer_f7-bounded14-v2_uc234.json"),
    ("§6.3, v1 on one day", "results/exp3-catchup-exp3cu-v2/scorer_exp3cu-v1.json"),
    ("§6.3, v2 on one day", "results/exp3-catchup-exp3cu-v2/scorer_exp3cu-v2.json"),
    ("§6.4, killed live run", "results/exp4-f6-exp4e/scorer_f6-exp4e.json"),
    ("§6.4, its bounded reference", "results/exp4-f6-exp4e/scorer_f6-exp4e-ref.json"),
]


def without_calibration(o):
    if isinstance(o, dict):
        return {k: without_calibration(v) for k, v in o.items() if k != "calibration"}
    return o


def render():
    out = [BEGIN]
    for title, rel in FILES:
        with open(os.path.join(ROOT, rel), encoding="utf-8") as f:
            text = json.dumps(without_calibration(json.load(f)), ensure_ascii=False)
        body = textwrap.wrap(text, 122, break_long_words=False, break_on_hyphens=False)
        out += ["", f"**{title}** (`{rel}`)", "", "```json", *body, "```"]
    return "\n".join([*out, "", END])


def main(path):
    raw = open(path, encoding="utf-8", newline="").read()
    s = raw.replace("\r\n", "\n")
    a, b = s.index(BEGIN), s.index(END) + len(END)
    s = s[:a] + render() + s[b:]
    open(path, "w", encoding="utf-8", newline="").write(s.replace("\n", "\r\n") if "\r\n" in raw else s)


if __name__ == "__main__":
    main(sys.argv[1])
