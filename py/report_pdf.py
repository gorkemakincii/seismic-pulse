"""Rapor Markdown'ını PDF'e çevirir: Markdown → tek HTML (görseller göreli yoldan) → Edge/Chrome headless --print-to-pdf.

    python py/report_pdf.py docs/report/report.md docs/report/report.pdf

Kapak (isimler report.md'den, logo cover/ege-logo.svg) ve sayfa numaralı içindekiler yalnız PDF'tedir.
Gerekenler: `markdown` ve `pypdf` paketleri (.venv) ve Microsoft Edge ya da Google Chrome/Chromium (Windows'ta standart yollar; Linux'ta
$CHROME, PATH'teki chromium/google-chrome ya da Playwright'ın Chromium'u).
"""
import os
import pathlib
import re
import subprocess
import sys

import markdown

CSS = """
@page { size: A4; margin: 20mm 18mm; @bottom-center { content: counter(page); font: 10pt Arial, sans-serif; } }
@page :first { @bottom-center { content: none; } }  /* kapakta sayfa numarası yok */
body { font-family: Arial, "Liberation Sans", sans-serif; font-size: 10pt; line-height: 1.35; color: #000; }
h2 { font-size: 15pt; margin: 16pt 0 6pt; } h3 { font-size: 12pt; margin: 12pt 0 4pt; }
table { border-collapse: collapse; margin: 6pt 0 8pt; font-size: 8.6pt; page-break-inside: avoid; }
th, td { border: 1px solid #aaa; padding: 2pt 4pt; vertical-align: top; }
th { background: #d9e2f3; text-align: left; border-bottom: 1.5px solid #000; }
code { font-family: Consolas, monospace; font-size: 8.6pt; background: #f3f3f3; padding: 0 2px; overflow-wrap: break-word; }
pre { background: #f5f5f5; border: 1px solid #ddd; padding: 4pt; font-size: 6.3pt; line-height: 1.22;
      white-space: pre; overflow: hidden; page-break-inside: avoid; }  /* diyagram: satır kaydırma yok (≤ 125 karakter) */
pre code { background: none; padding: 0; font-size: inherit; }  /* code'un 8.6pt'si pre içinde taşırıyordu */
h1, h2, h3, p:has(+ pre), p:has(+ table) { page-break-after: avoid; }  /* başlık, bloğundan ayrı sayfaya düşmez */
table:has(th:nth-child(10)) { font-size: 7.6pt; } table:has(th:nth-child(10)) :is(th, td) { padding: 2pt 3pt; white-space: nowrap; }
figure { margin: 6pt 0 10pt; page-break-inside: avoid; } figcaption { font-size: 8.6pt; font-style: italic; text-align: center; }
figure img { display: block; margin: 0 auto 3pt; max-height: 235mm; }  /* şekil ve altyazısı aynı sayfada */
.toc { break-after: page; } .toc ul { list-style: none; margin: 0; padding-left: 14pt; } .toc > ul { padding-left: 8pt; }
.toc li a { display: flex; color: #000; text-decoration: none; padding: 2.6pt 0; }
.toc li a::after { content: attr(data-page); order: 2; } .toc li a::before { content: ""; order: 1; flex: 1; border-bottom: 1px dotted #000; margin: 0 3pt 3pt; }
.toctitle { font-size: 15pt; font-weight: bold; display: block; margin-bottom: 4pt; }
.cover { position: relative; height: 250mm; text-align: center; font-size: 11pt; break-after: page; }
.cover img { position: absolute; left: 50%; top: 38mm; width: 96mm; margin-left: -48mm; }
.cover div { position: absolute; left: 0; right: 0; line-height: 2.1; }
.cover .title { font-size: 15pt; font-weight: bold; }
img { max-width: 100%; page-break-inside: avoid; } hr { border: 0; border-top: 1px solid #ccc; }
"""

INSTRUCTOR = "Öğr. Gör. Dr. Burak Yönyül"

BROWSERS = [r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Google\Chrome\Application\chrome.exe"]


def browser():
    import glob
    import shutil
    cands = [os.environ.get("CHROME")] + BROWSERS
    cands += [shutil.which(n) for n in ("chromium", "chromium-browser", "google-chrome", "google-chrome-stable")]
    cands += sorted(glob.glob("/opt/pw-browsers/chromium-*/chrome-linux*/chrome"))
    return next((b for b in cands if b and os.path.exists(b)), None)


def cover(text):
    """Kapak sayfası: isimler ve teslim yılı report.md'nin başındaki satırlardan gelir (tek kaynak)."""
    members = re.search(r"^\*\*Group members:\*\*(.*)$", text, re.M).group(1).split("·")
    course, year = re.search(r"^\*\*Course:\*\*\s*(.*?)\s*·.*?(\d{4})", text, re.M).groups()
    names = "<br>".join("<b>%s</b>" % m.strip().replace("—", "–") for m in members)
    return ("<section class='cover'><img src='cover/ege-logo.svg' alt=''>"
            "<div style='top:8mm'>T.C.<br>EGE UNIVERSITY<br>FACULTY OF ENGINEERING<br>DEPARTMENT OF COMPUTER ENGINEERING</div>"
            "<div style='top:71mm'><span class='title'>SEISMIC PULSE</span><br>Final Report (Track C, Apache Flink)</div>"
            f"<div style='top:122mm'>Prepared by<br>{names}</div>"
            f"<div style='top:172mm'>Course<br><b>{course}</b><br>Course Instructor<br><b>{INSTRUCTOR}</b></div>"
            f"<div style='top:228mm'>İZMİR, {year}</div></section>")


def toc_pages(pdf):
    """İçindekiler bağlantılarının hedef sayfaları: {başlık id: sayfa no}. pypdf yoksa numarasız kalır."""
    try:
        import pypdf
    except ImportError:
        print("pypdf yok: içindekiler sayfa numarasız")
        return {}
    r = pypdf.PdfReader(str(pdf))
    return {k.lstrip("/"): r.get_destination_page_number(d) + 1 for k, d in r.named_destinations.items()}


def main(src, out):
    src, out = pathlib.Path(src).resolve(), pathlib.Path(out).resolve()
    md = markdown.Markdown(extensions=["tables", "fenced_code", "sane_lists", "toc"],
                           extension_configs={"toc": {"title": "Contents", "toc_depth": "2-3"}})
    text = src.read_text(encoding="utf-8")
    # başlık, isimler ve ders kapakta: gövdede tekrarlanmaz (yalnız PDF'te)
    body = md.convert(re.sub(r"\A# .*\n|^\*\*(Group members|Course):\*\*.*\n", "", text, flags=re.M))
    body = re.sub(r"<p>(<img [^>]*>)\s*<em>(Figure \d+\..*?)</em></p>",
                  r"<figure>\1<figcaption>\2</figcaption></figure>", body, flags=re.S)
    html = src.with_suffix(".html")  # görseller md ile aynı dizine göre çözülür
    exe = browser()
    if not exe:
        sys.exit("Edge/Chrome bulunamadı; HTML: " + str(html))
    extra = ["--no-sandbox"] if os.name != "nt" else []  # konteynerde root olarak
    pages = {}
    for _ in range(2):  # ikinci geçiş: ilk PDF'ten okunan sayfa numaralarıyla (içindekiler tek sayfa, sayfalar kaymaz)
        toc = re.sub(r'<a href="#([^"]+)">', lambda m: f'<a href="#{m[1]}" data-page="{pages.get(m[1], "")}">', md.toc)
        html.write_text(f"<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'><title>Seismic Pulse — Final Report</title>"
                        f"<style>{CSS}</style></head><body>{cover(text)}{toc}{body}</body></html>", encoding="utf-8")
        subprocess.run([exe, "--headless=new", "--disable-gpu", "--no-pdf-header-footer", *extra,
                        f"--print-to-pdf={out}", html.as_uri()], check=True, capture_output=True, timeout=180)
        if not (pages := pages or toc_pages(out)):
            break
    html.unlink()
    print(f"{out} ({out.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main(*sys.argv[1:3])
