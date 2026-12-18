"""Разметка ad-hoc сообщений (EQS / Unternehmensregister) по типам — по заголовку, моделью Haiku.

Вход: de/events/eqs_adhoc_raw.tsv (+ ur_adhoc_gaps.tsv, если есть). Выход: de/events/adhoc_labeled.tsv.
Дубли «английский + немецкий» (одна компания, дата, время) схлопываются, остаётся английский.
Модель видит только заголовок — направление по заголовку бывает неясным, тогда direction = unknown.
Долговые коды — из EVENTS.md (DEFAULT, RESTRUCT, RESCUE_EQUITY, DIV_CUT_DEBT, …), ставятся только по явным словам.

  ~/.venvs/fund/bin/python calc/de_events.py            # разметить всё, что ещё не размечено
"""
import csv, json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
EV = os.path.join(ROOT, "de", "events")
OUT = os.path.join(EV, "adhoc_labeled.tsv")
MODEL = "claude-haiku-5-5"

TYPES = {
    "GUIDANCE_CUT": "прогноз понижен / цель не будет достигнута",
    "GUIDANCE_RAISE": "прогноз повышен",
    "GUIDANCE_OTHER": "прогноз дан/уточнён без ясного направления",
    "RESULTS_PRELIM": "предварительные итоги периода",
    "VALUATION_DOWN": "переоценка/обесценение портфеля вниз, убыток от переоценки",
    "VALUATION_UP": "переоценка портфеля вверх",
    "DIV_CUT": "дивиденд отменён, приостановлен или снижен",
    "DIV_OTHER": "дивиденд предложен/повышен/scrip",
    "EQUITY_RAISE": "допэмиссия акций, размещение, rights issue",
    "DEBT_RAISE": "выпуск облигаций, конвертируемых, гибридов, крупный кредит",
    "REFINANCING": "рефинансирование, продление сроков долга по соглашению",
    "DEBT_BUYBACK": "выкуп/досрочное погашение облигаций, обмен по инициативе компании",
    "SHARE_BUYBACK": "выкуп акций",
    "COVENANT": "ковенанты: нарушение, риск нарушения, waiver, изменение условий",
    "RESTRUCTURING": "реструктуризация долга, StaRUG, план с кредиторами, собрание держателей облигаций об изменении условий",
    "DEFAULT_INSOLVENCY": "неплатёж, дефолт, неплатёжеспособность, банкротство",
    "HYBRID_DEFER": "отказ от выплаты/колла по гибридным облигациям",
    "RATING": "изменение кредитного рейтинга",
    "DISPOSAL": "продажа активов/портфеля/доли",
    "ACQUISITION": "покупка актива/портфеля/компании",
    "TAKEOVER": "предложение о поглощении компании, слияние, контроль сменился",
    "DELIST_SQUEEZE": "делистинг, вытеснение миноритариев",
    "MANAGEMENT": "смена руководства/набсовета",
    "AUDIT": "аудитор: отказ, оговорка, перенос отчётности, расследование, особая проверка",
    "LEGAL_REG": "суд, регулятор, BaFin, иски",
    "OTHER": "прочее",
}
DEBT_CODES = ["", "DEFAULT", "RESTRUCT", "RESCUE_EQUITY", "RATING_CUT", "DIV_CUT_DEBT", "DELIST_DISTRESS", "HYBRID_DEFER", "COVENANT"]

SCHEMA = {
    "type": "object", "additionalProperties": False, "required": ["items"],
    "properties": {"items": {"type": "array", "items": {
        "type": "object", "additionalProperties": False,
        "required": ["i", "types", "direction", "debt_code", "note"],
        "properties": {
            "i": {"type": "integer"},
            "types": {"type": "array", "items": {"type": "string", "enum": list(TYPES)}},
            "direction": {"type": "string", "enum": ["neg", "pos", "neutral", "unknown"]},
            "debt_code": {"type": "string", "enum": DEBT_CODES},
            "note": {"type": "string"},
        }}}},
}

SYSTEM = ("Ты размечаешь заголовки ad-hoc сообщений (инсайдерская информация, Art. 17 MAR / §15 WpHG) немецких и "
          "люксембургских компаний недвижимости. Для каждого заголовка: types — 1–3 типа из списка (главный первым); "
          "direction — для акционера: neg (плохо: понижение прогноза, обесценение, отмена дивиденда, спасительная "
          "допэмиссия, проблемы с долгом, отказ аудитора), pos (хорошо: повышение прогноза, выгодная продажа, "
          "предложение о покупке с премией), neutral (обычная сделка, размещение под рост), unknown (по заголовку не "
          "понять — например, «предварительные итоги» без цифр). debt_code — только если в заголовке ЯВНО видно долговое "
          "событие из словаря: DEFAULT (неплатёж/неплатёжеспособность), RESTRUCT (реструктуризация, StaRUG, план "
          "кредиторов, изменение условий облигаций через собрание держателей, продление сроков под давлением), "
          "RESCUE_EQUITY (допэмиссия, где цель — снижение долга/ликвидность/устойчивость, конвертация долга), "
          "RATING_CUT, DIV_CUT_DEBT (отмена/приостановка дивиденда ради баланса, долга, ликвидности), DELIST_DISTRESS, "
          "HYBRID_DEFER (отказ от купона/колла гибрида), COVENANT (нарушение/риск нарушения/waiver ковенантов). Иначе "
          "пусто. Обычный выпуск облигаций, плановый рефинанс, выкуп облигаций — НЕ долговое событие. note — 3–10 слов "
          "по-русски, суть. Типы:\n" + "\n".join(f"- {k}: {v}" for k, v in TYPES.items()))


def _key():
    for ln in open(os.path.expanduser("~/.config/frame/anthropic.env")):
        if ln.startswith("ANTHROPIC_API_KEY="):
            os.environ["ANTHROPIC_API_KEY"] = ln.split("=", 1)[1].strip()


def read_rows():
    rows = []
    for fn, src in (("eqs_adhoc_raw.tsv", "eqs"), ("ur_adhoc_gaps.tsv", "ur")):
        p = os.path.join(EV, fn)
        if not os.path.exists(p):
            continue
        for r in csv.DictReader(open(p), delimiter="\t"):
            if src == "ur" and r.get("in_eqs") == "1":
                continue
            rows.append({"ticker": r["ticker"], "date": r["date_iso"], "time": r.get("time_cet", ""),
                         "title": r["title"].strip(), "id": r.get("eqs_id") or f"ur:{r['ticker']}:{r['date_iso']}:{r['title'][:40]}",
                         "source": src, "keywords": r.get("keywords", "")})
    # дубли языка: та же компания, дата, время → оставить не-немецкий
    best = {}
    for r in rows:
        k = (r["ticker"], r["date"], r["time"]) if r["time"] else (r["ticker"], r["date"], r["title"])
        if k not in best or (best[k]["id"].endswith("_de") and not r["id"].endswith("_de")):
            best[k] = r
    return sorted(best.values(), key=lambda r: (r["ticker"], r["date"], r["time"]))


def label(batch):
    import anthropic
    cl = anthropic.Anthropic()
    user = "\n".join(f"{i}\t{r['ticker']}\t{r['date']}\t{r['title']}" + (f"\t[{r['keywords']}]" if r["keywords"] else "")
                     for i, r in enumerate(batch))
    msg = cl.messages.create(model=MODEL, max_tokens=16000,
                             system=[{"type": "text", "text": SYSTEM, "cache_control": {"type": "ephemeral"}}],
                             messages=[{"role": "user", "content": user}],
                             output_config={"effort": "low", "format": {"type": "json_schema", "schema": SCHEMA}})
    txt = "".join(b.text for b in msg.content if getattr(b, "type", "") == "text")
    items = {x["i"]: x for x in json.loads(txt)["items"]}
    return items, msg.usage


def main():
    _key()
    rows = read_rows()
    done = {}
    if os.path.exists(OUT):
        done = {r["id"]: r for r in csv.DictReader(open(OUT), delimiter="\t")}
    todo = [r for r in rows if r["id"] not in done]
    print(f"всего {len(rows)} после схлопывания языков, к разметке {len(todo)}")
    tin = tout = 0
    for s in range(0, len(todo), 40):
        b = todo[s:s + 40]
        items, u = label(b)
        tin += u.input_tokens + (u.cache_read_input_tokens or 0); tout += u.output_tokens
        for i, r in enumerate(b):
            x = items.get(i)
            if not x:
                print("нет ответа:", r["title"][:60]); continue
            done[r["id"]] = {**r, "types": ";".join(x["types"]), "direction": x["direction"],
                             "debt_code": x["debt_code"], "note": x["note"]}
        print(f"  {s + len(b)}/{len(todo)}", flush=True)
    cols = ["ticker", "date", "time", "types", "direction", "debt_code", "note", "title", "keywords", "source", "id"]
    with open(OUT, "w", newline="") as f:
        w = csv.DictWriter(f, cols, delimiter="\t", extrasaction="ignore")
        w.writeheader()
        for r in sorted(done.values(), key=lambda r: (r["ticker"], r["date"], r["time"])):
            w.writerow(r)
    print(f"готово: {len(done)} строк; токены вход ~{tin}, выход {tout}")


if __name__ == "__main__":
    main()
