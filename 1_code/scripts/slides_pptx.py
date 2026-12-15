"""Export the Beamer slide PDF as a PowerPoint file that looks exactly like it.

    python scripts/slides_pptx.py ../4_slides/WikiPulse_slides.pdf            # writes WikiPulse_slides.pptx
    python scripts/slides_pptx.py deck.pdf -o out.pptx --width-px 2400

Each PDF page becomes one 16:9 slide holding a full-bleed picture of the page (rendered with
Poppler's pdftoppm), so fonts, formulas and diagrams look the same as in the PDF on any machine.
The page text (pdftotext) goes into the speaker notes, and the slide title into the picture's
alt text, so the deck stays searchable and readable by screen readers. The slides are pictures,
not editable text: edit the LaTeX source and export again (`make slides`).

Needs python-pptx (dev extra) and the Poppler tools pdftoppm, pdftotext and pdfinfo on PATH.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import tempfile
from pathlib import Path

from pptx import Presentation
from pptx.util import Emu, Inches

SLIDE_W = Inches(13.333)  # PowerPoint's 16:9 widescreen size
BLANK_LAYOUT = 6  # "Blank" in python-pptx's default template


def run(*cmd: str) -> str:
    return subprocess.run(cmd, check=True, capture_output=True).stdout.decode("utf-8", "replace")


def pdf_info(pdf: Path) -> dict[str, str]:
    info: dict[str, str] = {}
    for line in run("pdfinfo", "-enc", "UTF-8", str(pdf)).splitlines():
        key, sep, value = line.partition(":")
        if sep:
            info[key.strip()] = value.strip()
    return info


def page_text(pdf: Path, page: int) -> str:
    text = run("pdftotext", "-enc", "UTF-8", "-f", str(page), "-l", str(page), str(pdf), "-")
    lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in text.replace("\f", "").splitlines()]
    out: list[str] = []
    for ln in lines:  # keep paragraph breaks, drop runs of blank lines
        if ln or (out and out[-1]):
            out.append(ln)
    while out and (not out[-1] or out[-1] == str(page)):  # the footer's slide number
        out.pop()
    return "\n".join(out).strip()


def export(pdf: Path, out: Path, width_px: int) -> int:
    info = pdf_info(pdf)
    pages = int(info["Pages"])
    w_pt, h_pt = (float(v) for v in re.findall(r"[\d.]+", info["Page size"])[:2])

    prs = Presentation()
    prs.slide_width = SLIDE_W
    prs.slide_height = Emu(round(SLIDE_W * h_pt / w_pt))
    prs.core_properties.title = info.get("Title") or pdf.stem
    prs.core_properties.author = info.get("Author", "")
    prs.core_properties.subject = info.get("Subject", "")

    with tempfile.TemporaryDirectory() as tmp:
        prefix = Path(tmp) / "page"
        run(
            "pdftoppm",
            "-png",
            "-scale-to-x",
            str(width_px),
            "-scale-to-y",
            "-1",
            str(pdf),
            str(prefix),
        )
        images = sorted(Path(tmp).glob("page-*.png"), key=lambda p: int(p.stem.rsplit("-", 1)[1]))
        if len(images) != pages:
            raise SystemExit(f"pdftoppm wrote {len(images)} images for {pages} pages")
        for number, image in enumerate(images, start=1):
            slide = prs.slides.add_slide(prs.slide_layouts[BLANK_LAYOUT])
            pic = slide.shapes.add_picture(str(image), 0, 0, prs.slide_width, prs.slide_height)
            text = page_text(pdf, number)
            title = next((ln for ln in text.splitlines() if ln), f"Slide {number}")
            pic.name = f"Slide {number}"
            pic._element.nvPicPr.cNvPr.set("descr", f"Slide {number}: {title}")
            slide.notes_slide.notes_text_frame.text = text
    out.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(out))
    return pages


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("pdf", type=Path)
    ap.add_argument("-o", "--out", type=Path, help="default: the PDF's name with .pptx")
    ap.add_argument(
        "--width-px", type=int, default=2400, help="picture width per slide (default 2400)"
    )
    args = ap.parse_args()
    out = args.out or args.pdf.with_suffix(".pptx")
    pages = export(args.pdf, out, args.width_px)
    print(f"{out}: {pages} slides")


if __name__ == "__main__":
    main()
