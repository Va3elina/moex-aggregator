#!/usr/bin/env python3
"""Ежемесячный отчёт Бирже об использовании FUTOI (АлгоПак): xlsx + pdf.

    python3 report.py --month 2026-12 --count 18
    python3 report.py --month 2026-12 --count 18 --out ~/Desktop

--count — число из https://framedata.ru/admin/stats, строка «Отчёт Бирже по FUTOI».
Нужно: openpyxl и reportlab (pip install openpyxl reportlab). Больше ничего:
ни репозитория, ни доступа к серверу.
"""
from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

HERE = Path(__file__).resolve().parent
MONTHS = ["январь", "февраль", "март", "апрель", "май", "июнь", "июль",
          "август", "сентябрь", "октябрь", "ноябрь", "декабрь"]
MONTHS_GEN = ["января", "февраля", "марта", "апреля", "мая", "июня", "июля",
              "августа", "сентября", "октября", "ноября", "декабря"]
# Шрифты с кириллицей: macOS, Linux (в т.ч. песочница claude.ai), Windows.
FONTS = [
    "/System/Library/Fonts/Supplemental/Arial.ttf",
    "/Library/Fonts/Arial Unicode.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/dejavu/DejaVuSans.ttf",
    "C:/Windows/Fonts/arial.ttf",
]


def last_day(y: int, m: int) -> date:
    nxt = date(y + 1, 1, 1) if m == 12 else date(y, m + 1, 1)
    return date.fromordinal(nxt.toordinal() - 1)


def make_pdf(rows: list[tuple[str, str]], title: str, subtitle: str, path: Path) -> None:
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import mm
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle
    from reportlab.lib import colors

    font = next((f for f in FONTS if Path(f).exists()), None)
    if not font:
        raise SystemExit("Нет шрифта с кириллицей для PDF — открой xlsx и сохрани как PDF.")
    pdfmetrics.registerFont(TTFont("Cyr", font))
    h = ParagraphStyle("h", fontName="Cyr", fontSize=14, leading=18, spaceAfter=6)
    sub = ParagraphStyle("s", fontName="Cyr", fontSize=9, leading=12)
    cell = ParagraphStyle("c", fontName="Cyr", fontSize=10, leading=13)
    data = [[Paragraph(a, cell), Paragraph(b, cell)] for a, b in rows]
    t = Table(data, colWidths=[95 * mm, 75 * mm])
    t.setStyle(TableStyle([
        ("GRID", (0, 0), (-1, -1), 0.5, colors.grey),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
    ]))
    doc = SimpleDocTemplate(str(path), pagesize=A4, leftMargin=20 * mm, rightMargin=20 * mm)
    doc.build([Paragraph(title, h), Paragraph(subtitle, sub), Spacer(1, 8 * mm), t])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", help="YYYY-MM, по умолчанию текущий месяц")
    ap.add_argument("--count", type=int, required=True,
                    help="число из framedata.ru/admin/stats («Отчёт Бирже по FUTOI»)")
    ap.add_argument("--out", default=".", help="папка для файлов")
    a = ap.parse_args()

    t = date.today()
    y, m = map(int, a.month.split("-")) if a.month else (t.year, t.month)
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)

    import openpyxl
    wb = openpyxl.load_workbook(HERE / "template.xlsx")
    ws = wb.active
    ws.title = f"Отчет FUTOI {m:02d}.{y}"
    ws["B8"] = f"{MONTHS[m - 1]} {y}"
    ws["B9"] = last_day(y, m).strftime("%d.%m.%Y")
    ws["B13"] = a.count
    ws["B16"] = f"«___» {MONTHS_GEN[nm - 1]} {ny} г."

    out = Path(a.out).expanduser()
    out.mkdir(parents=True, exist_ok=True)
    xlsx = out / f"otchet-{y}-{m:02d}-futoi.xlsx"
    wb.save(xlsx)
    print(f"xlsx: {xlsx}")

    # PDF — те же строки, что в xlsx (кроме пустых).
    rows = [(str(ws[f"A{r}"].value), str(ws[f"B{r}"].value))
            for r in range(4, 17) if ws[f"A{r}"].value is not None]
    pdf = xlsx.with_suffix(".pdf")
    make_pdf(rows, str(ws["A1"].value), str(ws["A2"].value), pdf)
    print(f"pdf:  {pdf}")
    print(f"Срок сдачи: не позднее 03.{nm:02d}.{ny}")


if __name__ == "__main__":
    main()
