"""Разметка регуляторных сообщений по ПОЛНОМУ тексту (протокол v3, п.4) — Haiku, те же типы и коды, что calc/de_events.py.
Вход: de/hist2008/v3/C_events/c_adhoc_raw_*.tsv (+ text/). Выход: C_events/adhoc_labeled.tsv.
  ~/.venvs/fund/bin/python calc/de_events_fulltext.py
"""
import csv, glob, json, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import de_events as E

V3E = os.path.join(E.ROOT, "de", "hist2008", "v3", "C_events")
OUT = os.path.join(V3E, "adhoc_labeled.tsv")
MAXC = 6000
MAXLONG = 16000
SYSTEM = E.SYSTEM.replace("Ты размечаешь заголовки ad-hoc сообщений (инсайдерская информация, Art. 17 MAR / §15 WpHG) немецких и "
                          "люксембургских компаний недвижимости. Для каждого заголовка:",
                          "Ты размечаешь регуляторные сообщения (ad-hoc по Art. 17 MAR / §15 WpHG, RNS) компаний немецкой "
                          "недвижимости. Даны заголовок и ПОЛНЫЙ текст (может быть обрезан). Решай по тексту, не по заголовку. "
                          "Дата события — дата этого сообщения; «план», «переговоры», «рассматривает» — ещё не событие, событие — "
                          "решение/факт (подписано, одобрено держателями, подано, объявлено). Для каждого сообщения:")
SYSTEM = SYSTEM.replace("только если в заголовке ЯВНО видно", "только если в тексте ЯВНО есть")
assert "ПОЛНЫЙ текст" in SYSTEM and "в тексте ЯВНО" in SYSTEM


KW = re.compile(r"covenant|breach|waiver|standstill|stand-still|refinanc|going concern|material uncertainty|insolv|restructur|"
                r"rights issue|placing|capital increase|equity rais|liquidity|default|forbearance|extension of the (loan|facility)|"
                r"kovenant|kreditvertrag|stundung|gläubiger|kapitalerhöhung|refinanzier|wandel|anleihe|liquidität|"
                r"fortführung|sanier|zahlungsunfähig|überschuld|schutzschirm|starug|ltv|loan[- ]to[- ]value", re.I)


def excerpt(txt):
    """Начало + все абзацы с долговыми словами (протокол v3, запись 5): длинные итоги прячут ковенанты глубоко в тексте."""
    flat = " ".join(txt.split())
    if len(flat) <= MAXC:
        return flat
    paras = [" ".join(p.split()) for p in re.split(r"\n\s*\n|\n(?=[A-ZÄÖÜ*•])", txt) if p.strip()]
    hit = [p for p in paras if KW.search(p)]
    out = flat[:4000] + " […] " + " […] ".join(hit)
    return out[:MAXLONG]


def rows():
    out = []
    for p in sorted(glob.glob(os.path.join(V3E, "c_adhoc_raw_*.tsv"))):
        for r in csv.DictReader(open(p), delimiter="\t"):
            tf = ""
            if r.get("text_file"):  # в c_adhoc_raw_int.tsv путь без папки text/ — ищем в обоих местах
                tf = next((x for x in (os.path.join(V3E, r["text_file"]), os.path.join(V3E, "text", r["text_file"])) if os.path.exists(x)), "")
            txt = open(tf, errors="ignore").read().strip() if tf and os.path.exists(tf) else ""
            out.append({"ticker": r["ticker"], "date": r["date_iso"], "time": r.get("time_cet", ""), "title": r["title"].strip(),
                        "id": r.get("eqs_id") or r.get("url"), "url": r.get("url", ""), "source": r.get("source", ""),
                        "text": excerpt(txt), "has_text": int(len(txt) > 200), "long": int(len(" ".join(txt.split())) > MAXC)})
    return out


def label(batch):
    import anthropic
    cl = anthropic.Anthropic()
    user = "\n\n".join(f"### {i}\t{r['ticker']}\t{r['date']}\t{r['title']}\n{r['text'] or '[текста нет — только заголовок]'}"
                       for i, r in enumerate(batch))
    msg = cl.messages.create(model=E.MODEL, max_tokens=8000,
                             system=[{"type": "text", "text": SYSTEM, "cache_control": {"type": "ephemeral"}}],
                             messages=[{"role": "user", "content": user}],
                             output_config={"effort": "low", "format": {"type": "json_schema", "schema": E.SCHEMA}})
    txt = "".join(b.text for b in msg.content if getattr(b, "type", "") == "text")
    return {x["i"]: x for x in json.loads(txt)["items"]}, msg.usage


def main():
    E._key()
    rs = rows()
    done = {r["id"]: r for r in csv.DictReader(open(OUT), delimiter="\t")} if os.path.exists(OUT) else {}
    todo = [r for r in rs if r["id"] not in done]
    print(f"всего {len(rs)}, к разметке {len(todo)}, без текста {sum(1 - r['has_text'] for r in rs)}")
    tin = tout = 0
    for s in range(0, len(todo), 10):
        b = todo[s:s + 10]
        try:
            items, u = label(b)
        except Exception as e:
            print("ошибка пачки", s, e); continue
        tin += u.input_tokens + (u.cache_read_input_tokens or 0); tout += u.output_tokens
        for i, r in enumerate(b):
            x = items.get(i)
            if x:
                done[r["id"]] = {**r, "types": ";".join(x["types"]), "direction": x["direction"],
                                 "debt_code": x["debt_code"], "note": x["note"]}
        if s % 100 == 0:
            print(f"  {s + len(b)}/{len(todo)}", flush=True)
    cols = ["ticker", "date", "time", "types", "direction", "debt_code", "note", "title", "has_text", "source", "url", "id"]
    with open(OUT, "w", newline="") as f:
        w = csv.DictWriter(f, cols, delimiter="\t", extrasaction="ignore"); w.writeheader()
        for r in sorted(done.values(), key=lambda r: (r["ticker"], r["date"], r["time"])):
            w.writerow(r)
    print(f"готово {len(done)}; токены вход ~{tin}, выход {tout}")


if __name__ == "__main__":
    main()
