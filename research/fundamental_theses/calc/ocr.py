"""Распознавание страниц-картинок (баланс или ОПУ вставлены изображением) в текст «как pdftotext -layout».

tesseract (rus+eng) с координатами слов: слово ставится в свою позицию по x, столбцы чисел
выравниваются так же, как у текстовых страниц, и дальше раскладка работает без изменений.
Мусор, в который превращаются точки-заполнители («Основные средства....... или ини 10, 12  97 298»),
выбрасывается: после заполнителя остаются только числа, прочерки и номера примечаний.
"""
import csv, io, os, re, subprocess, tempfile

NUMERIC = re.compile(r"^[(\-–—]?[\d][\d.,]*\)?[,;]?$|^[-–—~]$")


def _clean_line(words, cw):
    """words: [(left, right, text)] одной строки → строка с позициями символов."""
    out, leader = "", False
    prev_right = None
    for left, right, t in words:
        if leader and not NUMERIC.match(t):
            continue  # мусор внутри точек-заполнителей
        m = re.search(r"[.…·,_]{4,}", t)
        if m and not leader:
            t = t[: m.start()]
            leader = True
            if not t:
                prev_right = right
                continue
        if t == "~":
            t = "–"
        # «332.340», «(1,565.291)» — пробел разрядов распознан как точка/запятая; номера примечаний («17.8») не трогаем
        if re.fullmatch(r"\(?\d{1,3}(?:[.,]\d{3})+\)?", t):
            t = re.sub(r"[.,]", "", t)
        col = int(left / cw)
        close = out and prev_right is not None and left - prev_right < 1.2 * cw
        if close and re.fullmatch(r"\d{3}\)?", t) and re.search(r"(?:^|\s)\(?\d+$", out):
            out += t  # «97 298», «1854 566» — группа разрядов: склеиваем без пробела, чтобы старшие разряды не потерялись
        elif close and not leader:
            out += " " + t
        else:
            out = out.ljust(max(col, len(out) + 2 if out else col)) + t
        prev_right = right
    return out.rstrip()


def ocr_page(pdf: str, pno: int, dpi: int = 300) -> str:
    with tempfile.TemporaryDirectory() as d:
        base = os.path.join(d, "p")
        subprocess.run(["pdftoppm", "-f", str(pno), "-l", str(pno), "-r", str(dpi), "-png", "-singlefile", pdf, base], check=True)
        tsv = subprocess.run(["tesseract", base + ".png", "-", "-l", "rus+eng", "--psm", "6", "tsv"],
                             capture_output=True, text=True).stdout
    rows = [r for r in csv.DictReader(io.StringIO(tsv), delimiter="\t", quoting=csv.QUOTE_NONE)
            if r.get("level") == "5" and r["text"].strip()]
    if not rows:
        return ""
    cw = sum(int(r["width"]) for r in rows) / max(1, sum(len(r["text"]) for r in rows))
    lines = {}
    for r in rows:
        k = (int(r["block_num"]), int(r["par_num"]), int(r["line_num"]))
        lines.setdefault(k, []).append((int(r["left"]), int(r["left"]) + int(r["width"]), r["text"].strip(), int(r["top"])))
    ordered = sorted(lines.values(), key=lambda ws: min(w[3] for w in ws))
    return "\n".join(_clean_line(sorted((a, b, t) for a, b, t, _ in ws), cw) for ws in ordered)
