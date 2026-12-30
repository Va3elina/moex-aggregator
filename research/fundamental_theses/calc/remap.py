"""Перенос ответов чтецов со старой раскладки на новую (после исправлений layout.py).

Адрес p.l.c зависит от номера числа в строке, а исправление раскладки (прочерк, разделитель разрядов)
может этот номер сдвинуть. Ячейку ищем на той же странице и строке: сначала по порядку, если число
ячеек не изменилось и сырые значения совпадают, иначе по совпадению начала числа («1,516» → «1,516,963»).
Не нашлось — адрес помечается, такой ответ пойдёт на перечитывание.
Запуск: python3 -I remap.py old_layout.json new_layout.json answer.json > answer_v2.json
"""
import json, sys, collections


def by_line(layout):
    d = collections.defaultdict(list)
    for c in layout:
        d[(c["page"], c["line"])].append(c)
    return d


def norm(raw):
    return raw.strip("()-– ").replace(" ", "").replace(" ", "")


def remap(old, new, answer):
    ol, nl = by_line(old), by_line(new)
    oaddr = {c["addr"]: c for c in old}
    lost = []

    def m(addr):
        c = oaddr.get(addr)
        if c is None:
            lost.append(addr); return None
        olds, news = ol[(c["page"], c["line"])], nl.get((c["page"], c["line"]), [])
        k = olds.index(c)
        if len(olds) == len(news) and norm(news[k]["raw"]).startswith(norm(c["raw"])):
            return news[k]["addr"]
        # по порядку среди ячеек, чьё число начинается так же
        rank = sum(1 for x in olds[:k] if norm(x["raw"]) == norm(c["raw"]))
        # «566» → «1854566» (OCR склеил разряды), «332.340» → «332340»
        o = norm(c["raw"]).replace(".", "").replace(",", "")
        cand = [x for x in news if o and (norm(x["raw"]).startswith(norm(c["raw"])) or norm(x["raw"]).endswith(o)
                                          or norm(x["raw"]).replace(".", "").replace(",", "") == o)]
        if len(cand) > rank:
            return cand[rank]["addr"]
        lost.append(addr); return None

    out = json.loads(json.dumps(answer))
    for sec in ("lines", "extra"):
        for code, by_year in out.get(sec, {}).items():
            if isinstance(by_year, dict):
                for y, a in list(by_year.items()):
                    if isinstance(a, str) and a.startswith("p"):
                        by_year[y] = m(a)
    out["_remap_lost"] = lost
    return out


if __name__ == "__main__":
    old, new, ans = (json.load(open(p)) for p in sys.argv[1:4])
    json.dump(remap(old, new, ans), sys.stdout, ensure_ascii=False, indent=1)
