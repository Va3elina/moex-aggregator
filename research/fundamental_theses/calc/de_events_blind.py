"""Второй слепой разметчик событий (протокол v3, запись 3): Sonnet 5.5 по полному тексту и EVENTS.md, без кодов Haiku.
  ~/.venvs/fund/bin/python calc/de_events_blind.py  → C_events/blind_sonnet.tsv
"""
import csv, json, os, random, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import de_events as E, de_events_fulltext as F

MODEL = "claude-sonnet-5-5"
OUT = os.path.join(F.V3E, "blind_sonnet.tsv")
FIN = {"EQUITY_RAISE", "DEBT_RAISE", "REFINANCING", "DEBT_BUYBACK", "COVENANT", "RESTRUCTURING", "DEFAULT_INSOLVENCY",
       "HYBRID_DEFER", "RATING", "DIV_CUT"}
CODES = ["", "DEFAULT", "RESTRUCT", "COVENANT", "RESCUE_EQUITY", "DELIST_DISTRESS", "STATE_RESCUE", "DIV_CUT_DEBT", "HYBRID_DEFER", "RATING_CUT"]
SCHEMA = {"type": "object", "additionalProperties": False, "required": ["items"], "properties": {"items": {"type": "array", "items": {
    "type": "object", "additionalProperties": False, "required": ["i", "debt_code", "quote", "doubt"],
    "properties": {"i": {"type": "integer"}, "debt_code": {"type": "string", "enum": CODES},
                   "quote": {"type": "string"}, "doubt": {"type": "string"}}}}}}
SYSTEM = ("Ты — независимый разметчик долговых событий по словарю ниже. Тебе даны регуляторные сообщения компаний немецкой "
          "недвижимости (заголовок и полный текст). Для каждого реши ТОЛЬКО по тексту этого сообщения, есть ли в нём долговое "
          "событие из словаря, и какое главное. Дата события — дата сообщения; план/переговоры без решения — не событие; "
          "внутригрупповые операции — не событие. quote — до 15 слов из текста в доказательство (пусто, если кода нет); "
          "doubt — коротко, если сомневаешься, иначе пусто.\n\nСЛОВАРЬ (EVENTS.md):\n" +
          open(os.path.join(E.ROOT, "EVENTS.md")).read())


def pick():
    lab = list(csv.DictReader(open(F.OUT), delimiter="\t"))
    lab = [r for r in lab if r["date"] >= "2008-07-01"]
    a = [r for r in lab if r["debt_code"]]
    b = [r for r in lab if not r["debt_code"] and FIN & set(r["types"].split(";"))]
    rest = [r for r in lab if not r["debt_code"] and r not in b]
    random.seed(11)
    extra = [x for x in os.environ.get("BLIND_EXTRA_IDS", "").split(",") if x]  # строки, найденные аудитором
    return [r["id"] for r in a + b + random.sample(rest, round(0.2 * len(rest)))] + extra


def main():
    E._key()
    import anthropic
    cl = anthropic.Anthropic()
    ids = set(pick()); rows = [r for r in F.rows() if r["id"] in ids]
    done = {r["id"]: r for r in csv.DictReader(open(OUT), delimiter="\t")} if os.path.exists(OUT) else {}
    todo = [r for r in rows if r["id"] not in done]
    print("к проверке", len(rows), "осталось", len(todo))
    for s in range(0, len(todo), 8):
        b = todo[s:s + 8]
        user = "\n\n".join(f"### {i}\t{r['ticker']}\t{r['date']}\t{r['title']}\n{r['text'] or '[текста нет]'}" for i, r in enumerate(b))
        try:
            m = cl.messages.create(model=MODEL, max_tokens=8000,
                                   system=[{"type": "text", "text": SYSTEM, "cache_control": {"type": "ephemeral"}}],
                                   messages=[{"role": "user", "content": user}],
                                   output_config={"effort": "low", "format": {"type": "json_schema", "schema": SCHEMA}})
            if m.stop_reason == "refusal":
                print("отказ", s); continue
            items = {x["i"]: x for x in json.loads("".join(c.text for c in m.content if c.type == "text"))["items"]}
        except Exception as e:
            print("ошибка", s, e); continue
        for i, r in enumerate(b):
            if i in items:
                done[r["id"]] = {"id": r["id"], "ticker": r["ticker"], "date": r["date"], "title": r["title"], **{k: items[i][k] for k in ("debt_code", "quote", "doubt")}}
    with open(OUT, "w", newline="") as f:
        w = csv.DictWriter(f, ["id", "ticker", "date", "debt_code", "quote", "doubt", "title"], delimiter="\t"); w.writeheader()
        w.writerows(sorted(done.values(), key=lambda r: (r["ticker"], r["date"])))
    print("готово", len(done))


if __name__ == "__main__":
    main()
