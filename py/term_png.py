"""Beeline çıktısını (metin) terminal görünümünde PNG'ye çevirir — rapordaki "Hive screenshots" (spec §8.2).
Görüntü, çıktının kendisidir (kırpılmaz, değiştirilmez); başlık satırı çalıştırılan komutu gösterir.
    python py/term_png.py OUT.png "beeline -e '...'" < hive_output.txt
    python py/term_png.py OUT.png "komut" --file hive_output.txt [--max-lines 80]
"""
import argparse
import sys

from PIL import Image, ImageDraw, ImageFont

BG, FG, DIM, PROMPT = (24, 26, 33), (220, 223, 228), (130, 136, 150), (120, 200, 120)
# eş aralıklı yazı tipi şart: orantılı yazı tipinde tablo sütunları kayar
FONTS = ("C:/Windows/Fonts/consola.ttf", "DejaVuSansMono.ttf", "LiberationMono-Regular.ttf", "/System/Library/Fonts/Menlo.ttc")


def render(lines, cmd, out, size=15):
    for name in FONTS:
        try:
            font = ImageFont.truetype(name, size)
            break
        except OSError:
            continue
    else:
        sys.exit("term_png: no monospaced font found (" + ", ".join(FONTS) + ")")
    w = int(font.getlength("M"))
    h = size + 4
    cols = max([len(cmd) + 2] + [len(x) for x in lines])
    img = Image.new("RGB", (w * cols + 32, h * (len(lines) + 2) + 24), BG)
    d = ImageDraw.Draw(img)
    d.text((16, 12), "$ " + cmd, font=font, fill=PROMPT)
    for i, line in enumerate(lines):
        d.text((16, 12 + h * (i + 1)), line, font=font, fill=DIM if line.startswith(("INFO", "WARN")) else FG)
    img.save(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("cmd")
    ap.add_argument("--file")
    ap.add_argument("--max-lines", type=int, default=120)
    a = ap.parse_args()
    text = open(a.file, encoding="utf-8").read() if a.file else sys.stdin.read()
    lines = [x.rstrip("\r") for x in text.splitlines()]
    if len(lines) > a.max_lines:
        lines = lines[:a.max_lines] + [f"... ({len(lines) - a.max_lines} satır daha, tam çıktı: metin dosyası)"]
    render(lines, a.cmd, a.out)


if __name__ == "__main__":
    main()
