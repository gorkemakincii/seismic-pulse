"""Rapor Markdown'ını PDF'e çevirir: Markdown → tek HTML (görseller göreli yoldan) → Edge/Chrome headless --print-to-pdf.

    python py/report_pdf.py docs/report/report.md docs/report/report.pdf

Gerekenler: `markdown` paketi (.venv) ve Microsoft Edge ya da Google Chrome/Chromium (Windows'ta standart yollar; Linux'ta
$CHROME, PATH'teki chromium/google-chrome ya da Playwright'ın Chromium'u).
"""
import os
import pathlib
import re
import subprocess
import sys

import markdown

CSS = """
@page { size: A4; margin: 16mm 14mm; @bottom-center { content: counter(page); font: 8pt Arial, sans-serif; color: #555; } }
body { font-family: "Segoe UI", Arial, sans-serif; font-size: 10pt; line-height: 1.38; color: #111; }
h1 { font-size: 18pt; margin: 0 0 6pt; } h2 { font-size: 14pt; margin: 16pt 0 6pt; border-bottom: 1px solid #bbb; }
h3 { font-size: 11.5pt; margin: 12pt 0 4pt; }
h2, h3 { break-after: avoid; }
table { border-collapse: collapse; margin: 6pt 0 8pt; font-size: 8.6pt; page-break-inside: avoid; }
th, td { border: 1px solid #aaa; padding: 2pt 4pt; vertical-align: top; } th { background: #eee; }
code { font-family: Consolas, monospace; font-size: 8.6pt; background: #f3f3f3; padding: 0 2px; }
pre { background: #f5f5f5; border: 1px solid #ddd; padding: 4pt; font-size: 6.3pt; line-height: 1.22;
      white-space: pre; overflow: hidden; page-break-inside: avoid; }  /* diyagram: satır kaydırma yok (≤ 125 karakter) */
pre code { background: none; padding: 0; font-size: inherit; }  /* code'un 8.6pt'si pre içinde taşırıyordu */
figure { margin: 6pt 0 10pt; page-break-inside: avoid; } figcaption { font-size: 8.6pt; font-style: italic; text-align: center; }
figure img { display: block; margin: 0 auto 3pt; max-height: 235mm; }  /* şekil ve altyazısı aynı sayfada */
.toc { font-size: 9pt; margin: 6pt 0; } .toc ul { list-style: none; margin: 0; padding-left: 12pt; } .toc > ul { padding-left: 0; }
.toc a { color: #111; text-decoration: none; } .toctitle { font-size: 11.5pt; font-weight: bold; display: block; }
img { max-width: 100%; page-break-inside: avoid; } hr { border: 0; border-top: 1px solid #ccc; }
"""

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


def main(src, out):
    src, out = pathlib.Path(src).resolve(), pathlib.Path(out).resolve()
    md = markdown.Markdown(extensions=["tables", "fenced_code", "sane_lists", "toc"],
                           extension_configs={"toc": {"title": "Contents", "toc_depth": "2-3"}})
    body = md.convert(src.read_text(encoding="utf-8"))
    body = body.replace("<h2", md.toc + "<h2", 1)  # içindekiler ilk bölümden önce (yalnız PDF'te)
    body = re.sub(r"<p>(<img [^>]*>)\s*<em>(Figure \d+\..*?)</em></p>",
                  r"<figure>\1<figcaption>\2</figcaption></figure>", body, flags=re.S)
    html = src.with_suffix(".html")  # görseller md ile aynı dizine göre çözülür
    html.write_text(f"<!DOCTYPE html><html><head><meta charset='utf-8'><title>{src.stem}</title>"
                    f"<style>{CSS}</style></head><body>{body}</body></html>", encoding="utf-8")
    exe = browser()
    if not exe:
        sys.exit("Edge/Chrome bulunamadı; HTML: " + str(html))
    extra = ["--no-sandbox"] if os.name != "nt" else []  # konteynerde root olarak
    subprocess.run([exe, "--headless=new", "--disable-gpu", "--no-pdf-header-footer", *extra,
                    f"--print-to-pdf={out}", html.as_uri()], check=True, capture_output=True, timeout=180)
    html.unlink()
    print(f"{out} ({out.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main(*sys.argv[1:3])
