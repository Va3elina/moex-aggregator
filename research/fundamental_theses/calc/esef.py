"""Числа из ESEF-отчёта (iXBRL внутри zip) без сторонних библиотек.

ESEF = годовой отчёт ЕС в XHTML, где каждое число основных форм помечено тегом ix:nonFraction
с понятием из словаря IFRS (ifrs-full:Revenue), периодом (contextRef) и единицей. Здесь мы
читаем эти метки напрямую: ни раскладки PDF, ни чтецов не нужно.

python3 esef.py report.zip --out facts.csv
Выход: concept, value (в единицах отчёта, со знаком и масштабом), unit, start, end, instant, dims, decimals, id.
dims пустой = значение по всей группе; с осями (сегменты, компоненты капитала) — разрезы.
"""
import argparse
import csv
import io
import re
import sys
import zipfile
import xml.etree.ElementTree as ET

NS = {
    "ix": "http://www.xbrl.org/2013/inlineXBRL",
    "xbrli": "http://www.xbrl.org/2003/instance",
    "xbrldi": "http://xbrl.org/2006/xbrldi",
}


def _num(txt, fmt):
    t = re.sub(r"\s", "", txt)
    if t in ("", "-", "–", "—"):
        return 0.0
    # ixt:num-dot-decimal → 1,234.5 ; ixt:num-comma-decimal → 1.234,5
    if "comma" in (fmt or ""):
        t = t.replace(".", "").replace(",", ".")
    else:
        t = t.replace(",", "")
    t = re.sub(r"[^0-9.]", "", t)
    return float(t) if t else 0.0


def read_contexts(root):
    ctx = {}
    for c in root.iter(f"{{{NS['xbrli']}}}context"):
        p = c.find("xbrli:period", NS)
        st = p.findtext("xbrli:startDate", default="", namespaces=NS)
        en = p.findtext("xbrli:endDate", default="", namespaces=NS)
        ins = p.findtext("xbrli:instant", default="", namespaces=NS)
        dims = []
        for m in c.iter(f"{{{NS['xbrldi']}}}explicitMember"):
            dims.append(f"{m.get('dimension')}={(m.text or '').strip()}")
        for m in c.iter(f"{{{NS['xbrldi']}}}typedMember"):
            dims.append(f"{m.get('dimension')}=typed")
        ctx[c.get("id")] = (st, en, ins, ";".join(sorted(dims)))
    return ctx


def facts_from_xhtml(data):
    root = ET.fromstring(data)
    ctx = read_contexts(root)
    # unitRef бывает непрозрачным id (idu_f7b3f1d, GCP 2021) — разворачиваем в меру (iso4217:EUR)
    units = {}
    for u in root.iter(f"{{{NS['xbrli']}}}unit"):
        ms = [m.text.strip() for m in u.iter(f"{{{NS['xbrli']}}}measure") if m.text]
        units[u.get("id")] = "/".join(ms) or u.get("id")
    out = []
    for e in root.iter(f"{{{NS['ix']}}}nonFraction"):
        if e.get("{http://www.w3.org/2001/XMLSchema-instance}nil") == "true":
            continue
        v = _num("".join(e.itertext()), e.get("format"))
        v *= 10 ** int(e.get("scale") or 0)
        if e.get("sign") == "-":
            v = -v
        st, en, ins, dims = ctx.get(e.get("contextRef"), ("", "", "", "?"))
        out.append(dict(concept=e.get("name"), value=v, unit=units.get(e.get("unitRef"), e.get("unitRef")), start=st, end=en,
                        instant=ins, dims=dims, decimals=e.get("decimals"), id=e.get("id") or ""))
    return out


def _xhtml_blobs(z):
    """Отчёты внутри архива; компании кладут ESEF-пакет в zip/.xbri внутри zip — разворачиваем рекурсивно.
    Берём только консолидированный (KA) пакет, если рядом лежит отдельный (JA/EA)."""
    out = []
    for n in z.namelist():
        low = n.lower()
        if low.endswith((".zip", ".xbri")):
            if any(k in low for k in ("-ja-", "_ja+", "-ea-", "lb_esef")) and "ka" not in low:
                continue
            out += _xhtml_blobs(zipfile.ZipFile(io.BytesIO(z.read(n))))
        elif low.endswith((".xhtml", ".html")) and "/reports/" in low:
            out.append((n, z.read(n)))
    return out


def facts_from_zip(path):
    out = []
    for n, data in _xhtml_blobs(zipfile.ZipFile(path)):
        for f in facts_from_xhtml(data):
            f["file"] = n.split("/")[-1]
            out.append(f)
    # один и тот же факт часто повторён (сводка + форма) — оставляем уникальные
    seen, uniq = set(), []
    for f in out:
        k = (f["concept"], f["start"], f["end"], f["instant"], f["dims"], f["value"])
        if k not in seen:
            seen.add(k)
            uniq.append(f)
    return uniq


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("zip")
    ap.add_argument("--out", default="-")
    a = ap.parse_args()
    fs = facts_from_zip(a.zip)
    fh = sys.stdout if a.out == "-" else open(a.out, "w", newline="")
    w = csv.DictWriter(fh, fieldnames=list(fs[0].keys()))
    w.writeheader()
    w.writerows(fs)
    print(f"{len(fs)} фактов", file=sys.stderr)
