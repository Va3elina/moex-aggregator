"""Раскладка отчёта: PDF → массив чисел с адресами. Версия 2 (12.12.2026).

Каждое число получает адрес вида p6.l18.c2 (страница 6, строка 18 текста страницы, столбец 2)
и всё, что нужно человеку и агенту, чтобы понять, что это за число:
  label  — текст строки слева от чисел («Итого краткосрочные обязательства»),
  header — подпись столбца из шапки таблицы («2024», «31 декабря 2023 года»),
  value  — число как в документе (скобки → минус), scale — единицы со страницы («млн»).
Агент дальше НЕ пишет чисел: он отвечает «total_assets.2024 = p7.l42.c1». Значение берёт код
по адресу — опечатки и «вспомненных» цифр быть не может; проверить можно только сопоставление.

Запуск: python3 -I layout.py отчёт.pdf > layout.json   (нужен pdftotext из poppler)
"""
from __future__ import annotations
import json, os, re, subprocess, sys

NUM = re.compile(r"(?<![\d.,])\(?-?(?:\d{1,3}(?:[ \u00a0]\d{3})+|\d+)(?:[.,]\d+)?\)?(?![\d])")
SCALE = [("в тысячах", 1e3), ("тыс. руб", 1e3), ("в миллионах", 1e6), ("млн руб", 1e6),
         ("в миллиардах", 1e9), ("млрд руб", 1e9)]
YEAR = re.compile(r"(?:19|20)\d\d")


COMMA_THOUSANDS = False  # выставляется в layout() по документу
DOT_THOUSANDS = False    # немецкий формат «1.234,5» и «-1.559» (минус дефисом или тире) — только если он преобладает
SCALE_DE = [("in teur", 1e3), ("teur", 1e3), ("in tsd. €", 1e3), ("tsd. €", 1e3), ("in t€", 1e3), ("t€", 1e3), ("in mio. €", 1e6), ("mio. €", 1e6),
            ("in € mio", 1e6), ("€ million", 1e6), ("in millionen", 1e6), ("in mrd. €", 1e9)]
# Запасной список единиц (английские и прочие немецкие шапки), только если основной список ничего не нашёл —
# для русских отчётов и уже распознанных немецких это no-op. Без него «€'000», «In EUR thousand», «Tsd. EUR»
# давали scale=None, и числа в тысячах/евро грузились как миллионы (14.12.2026, ~290 немецких документов).
_E = r"(?:eur|€|euro|euros)"
SCALE_EU = [(re.compile(x), s) for x, s in [
    (_E + r"\s*['’‘`]\s*000", 1e3), (r"(?<![a-z])" + _E + r"\s*(?:thousands?|k)\b", 1e3), (r"thousands? of " + _E, 1e3),
    (r"\bteur\b", 1e3), (r"\bkeur\b", 1e3), (r"\btsd\.?\s*" + _E, 1e3), (r"tausend " + _E, 1e3),
    (r"(?<![a-z])" + _E + r"\s*(?:millions?|mn|m)\b", 1e6), (r"millions? of " + _E, 1e6), (r"\bmio\.?\s*" + _E, 1e6),
    (_E + r"\s*mio\b", 1e6), (r"(?<![a-z])" + _E + r"\s*(?:billions?|bn)\b", 1e9),
    # «in T€» с испорченным знаком €: pdftotext отдаёт его как 1, 3, e, D, E, «T €» (Deutsche EuroShop 2003–2012, TLG)
    (r"(?m)^\s*(?:a\s?k\s?t\s?i\s?v\s?a\s+|p\s?a\s?s\s?s\s?i\s?v\s?a\s+)?in t\s?\S(?=\s{2,}|\s*$)", 1e3),
    (r"(?m)^\s*in [¤€](?=\s{2,}|\s*$)", 1.0),  # «in ¤» — евро с центами (Deutsche Wohnen 2004–2005)
    # «Aktiva in EUR» посреди строки шапки — числа в евро с центами (Deutsche Wohnen до 2007)
    (r"(?:aktiva|passiva)\s+in\s+" + _E + r"(?![a-z])(?!\s*(?:['’`]|thous|tsd|k\b|m\b|mn\b|mill|mio|bn\b|bill))", 1.0),
    # шапка «EUR» / «in €» без тысяч — числа в евро (Magnat/Demire до 2015)
    (r"(?m)^\s*(?:in\s+)?" + _E + r"(?![a-z])(?!\s*(?:['’`]|thous|k\b|m\b|mn\b|mill|mio|bn\b|bill))(?:\s{2,}|\s*$)", 1.0),
]]
NUM_DOT = re.compile(r"(?<![\d.,])[-–−]?\(?(?:\d{1,3}(?:,\d{3})+,\d+|\d{1,3}(?:\.\d{3})+|\d+)(?:,\d+)?\)?(?![\d])")


def _num(tok: str):
    neg = tok.startswith("(") or tok.startswith("-") or ((DOT_THOUSANDS or COMMA_THOUSANDS) and tok[:1] in "–−")
    t = tok.strip("()-–−").replace(" ", "").replace("\u00a0", "")
    if DOT_THOUSANDS:
        if t.count(",") >= 2:  # «-1,070,3» (Vonovia 9M2019): запятые — тысячи, последняя — десятичная
            i = t.rfind(",")
            t = t[:i].replace(",", "") + "." + t[i + 1:]
        else:
            t = t.replace(".", "").replace(",", ".")
    else:
        t = t.replace(",", "") if COMMA_THOUSANDS else t.replace(",", ".")
    try:
        v = float(t)
    except ValueError:
        return None
    return -v if neg else v


# Минус-тире «–31,573» вплотную к числу (английские отчёты VW, 14.12.2026): раньше тире уходило в подпись и
# число теряло знак. Только после пробела/начала строки — диапазоны «2023–2025» не задеты.
NUM_COMMA = re.compile(r"(?<![\d.,])(?:(?<![^\s])[–−])?\(?-?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?\)?(?![\d])")


def _tokens(line: str):
    """Числа в строке с позициями. Группы разрядов «101 900» (или «101,900») — одно число."""
    out = []
    for m in (NUM_DOT if DOT_THOUSANDS else NUM_COMMA if COMMA_THOUSANDS else NUM).finditer(line):
        s = m.group(0).strip()
        if not s or not any(ch.isdigit() for ch in s):
            continue
        out.append((m.start(), m.end(), s))
    return out


def layout(pdf: str):
    global COMMA_THOUSANDS, DOT_THOUSANDS
    txt = subprocess.run(["pdftotext", "-layout", pdf, "-"], capture_output=True, text=True, check=True).stdout
    # «1,291,545» и «(61,439)» против «1 291 545»: что чаще в документе, то и разделитель разрядов
    n_comma = len(re.findall(r"(?<![\d,])\d{1,3}(?:,\d{3})+(?![\d,])", txt))
    n_space = len(re.findall(r"(?<![\d ])\d{1,3}(?: \d{3})+(?![\d])", txt))
    COMMA_THOUSANDS = n_comma > n_space
    n_dot = len(re.findall(r"(?<![\d.])\d{1,3}(?:\.\d{3})+(?:,\d+)?(?![\d.])", txt)) + len(re.findall(r"(?<![\d.,])\d+,\d(?![\d.,])", txt))
    DOT_THOUSANDS = n_dot > 2 * max(n_comma, n_space)
    if DOT_THOUSANDS:
        COMMA_THOUSANDS = False
    cells = []
    pages = txt.split("\f")
    info = subprocess.run(["pdfinfo", pdf], capture_output=True, text=True).stdout
    m = re.search(r"^Pages:\s+(\d+)", info, re.M)
    n_pdf = int(m.group(1)) if m else len(pages) - 1  # pdftotext ставит \f и после последней страницы
    ocr_pages = set()
    for i, pg in enumerate(pages):
        if len(pg.strip()) < 40 and i < n_pdf and not os.environ.get("LAYOUT_NO_OCR"):
            from ocr import ocr_page  # страница-картинка: распознаём
            t = ocr_page(pdf, i + 1)
            if len(t.strip()) >= 40:
                pages[i] = t
                ocr_pages.add(i + 1)
    global LAST_PAGES
    LAST_PAGES = pages
    for pno, page in enumerate(pages, 1):
        lines = page.split("\n")
        low = page.lower()
        # единицы страницы — самое раннее упоминание (шапка формы), а не первое по списку:
        # ниже на странице бывает «количество акций (в тысячах)» при отчёте в миллионах
        hits = [(low.find(k), s) for k, s in (SCALE_DE if DOT_THOUSANDS else SCALE) if k in low]
        if not hits:
            hits = [(m.start(), sc) for rx, sc in SCALE_EU for m in [rx.search(low)] if m]
            # «просто евро» (scale 1) — только если на странице нет явных тысяч/миллионов: одиночное «EUR» из обрывка
            # текста стоит раньше шапки «in EUR thousand» (Adler 9M2021 p23)
            hits = [h for h in hits if h[1] != 1.0] or hits
        scale = min(hits)[1] if hits else None
        header = []  # [(центр, подпись)] — последняя строка с ≥2 годами
        prev_text = ""
        for lno, line in enumerate(lines, 1):
            years = [(m.start() + 2, m.group(0)) for m in YEAR.finditer(line)]
            toks = _tokens(line)
            is_header = len(years) >= 2 and all(len(t[2]) <= 4 for t in toks if t[2] not in [y for _, y in years]) \
                and len(toks) <= len(years) + 2
            if is_header:
                header = years
                i = line.lower().find("прим")
                if DOT_THOUSANDS and i < 0:
                    mm = re.search(r"\b(anhang|ziffer|textziffer|tz\.|note)\b", line.lower())
                    i = mm.start() if mm else -1
                if i >= 0:  # столбец номеров примечаний — чтобы «19» не стало значением 2024 года
                    header = [(i + 2, "прим.")] + years
                continue
            if not toks:
                prev_text = line.strip()
                continue
            first = toks[0][0]
            dm = re.search(r"(?<=[\s.])[-–—](?=\s|$)", line)
            if dm and dm.start() < first and re.search(r"[A-Za-zА-Яа-яЁё]", line[:dm.start()]):
                first = dm.start()
            label = line[:first].strip().rstrip(".… ").strip()
            # подпись на две строки: «Чистые денежные средства, использованные» / « в операционной деятельности»
            if prev_text and (not label or label[0].islower()):
                label = (prev_text + " " + label).strip()
            prev_text = ""
            # номер примечания («Прим.») — короткое целое прямо после подписи, далеко от столбцов цифр
            years_cols = [h for h in header if h[1] != "прим."]
            note_pos = next((h[0] for h in header if h[1] == "прим."), None)
            vals = []
            for a, b, s in toks:
                v = _num(s)
                if v is None:
                    continue
                # номер примечания: целое ≤ 2 знаков под «Прим.»
                if note_pos is not None and abs((a + b) / 2 - note_pos) <= 8 and re.fullmatch(r"\d{1,2}(?:[.,]\d{1,2}|\([a-zа-я]\))?", s):
                    continue
                vals.append((a, b, s, v))
            # прочерк «-» в столбце = 0 (есть в любой отчётности)
            for m in re.finditer(r"(?<=[\s.])[-–—](?=\s|$)", line):
                if m.start() >= first:
                    vals.append((m.start(), m.end(), m.group(0), 0.0))
            vals.sort()
            # на одно число больше, чем годов, и в шапке есть «Прим.» — крайнее левое короткое число
            # это номер примечания, даже если он распознан криво («173» вместо «17.3»)
            if (note_pos is not None and years_cols and len(vals) == len(years_cols) + 1
                    and re.fullmatch(r"\d{1,4}[.,]?\d{0,2}", vals[0][2])):
                vals = vals[1:]
            for ci, (a, b, s, v) in enumerate(vals, 1):
                col = None
                if years_cols and len(vals) == len(years_cols):
                    col = years_cols[ci - 1][1]          # столько чисел, сколько столбцов — по порядку
                elif years_cols:
                    j = min(range(len(years_cols)), key=lambda i: abs(years_cols[i][0] + 2 - b))
                    if abs(years_cols[j][0] + 2 - b) <= 25:
                        col = years_cols[j][1]           # иначе — по правому краю числа
                cells.append({
                    "addr": f"p{pno}.l{lno}.c{ci}", "page": pno, "line": lno,
                    "label": label, "raw": s, "value": v, "scale": scale, "header": col,
                    "x0": a, "x1": b, "ocr": pno in ocr_pages,
                })
    # распознанная страница без единиц (шапку закрыла печать) — единицы соседних страниц (формы идут подряд)
    page_scale = {}
    for c in cells:
        if c["scale"] and not c["ocr"]:
            page_scale.setdefault(c["page"], c["scale"])
    for c in cells:
        if c["scale"] is None:  # распознанная страница или форма без шапки (подписи картинкой, Северсталь 2025)
            near = sorted(page_scale, key=lambda p: abs(p - c["page"]))
            near = [p for p in near if abs(p - c["page"]) <= 3]
            if near:
                c["scale"] = page_scale[near[0]]
                c["scale_from"] = f"p{near[0]}"
    return cells


LAST_PAGES = []

if __name__ == "__main__":
    # layout.py doc.pdf [text_out.txt] — второй аргумент: текст страниц (с распознанными картинками)
    cells = layout(sys.argv[1])
    if len(sys.argv) > 2:
        open(sys.argv[2], "w").write("\f".join(LAST_PAGES))
    json.dump(cells, sys.stdout, ensure_ascii=False, indent=0)
