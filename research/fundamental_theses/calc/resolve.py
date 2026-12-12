"""Ответ агента (адреса) + раскладка → числа + проверки + сравнение двух агентов.

Ответ агента — JSON:
  {"lines": {"revenue": {"2024": "p8.l9.c1", "2023": "p8.l9.c2"}, ...},
   "not_found": {"net_change_in_cash": "строки нет в отчёте, есть только ..."},
   "notes": ["ОДДС 2023 пересчитан (сноска *, p11.l58)"]}
Чисел в ответе нет. Код берёт значение по адресу, переводит в млн руб. и проверяет:
  1) адрес существует; 2) столбец адреса = запрошенному году (иначе «чужой год»);
  3) баланс, разбивки, сумма потоков (checks.py) по каждому году;
  4) остаток денег: конец прошлого года (из этого же отчёта) + изменение = конец года;
  5) если есть второй ответ — расхождения адресов построчно.

Запуск: python3 -I resolve.py layout.json answer_a.json [answer_b.json]
"""
from __future__ import annotations
import json, sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from checks import check_report


def resolve(layout, answer):
    cells = {c["addr"]: c for c in layout}
    vals, problems = {}, []
    for code, by_year in answer.get("lines", {}).items():
        for year, addr in by_year.items():
            # адрес — строка или список строк (сумма: амортизация ОС + НМА, capex ОС + НМА …)
            addrs = addr if isinstance(addr, list) else [addr]
            total, bad = 0.0, False
            for a in addrs:
                c = cells.get(a)
                if c is None:
                    problems.append((code, year, a, "адреса нет в раскладке")); bad = True; continue
                if c["header"] and c["header"][:4] != str(year)[:4]:
                    problems.append((code, year, a, f"столбец {c['header']}, а не {year}"))
                if not c["scale"]:
                    problems.append((code, year, a, "единицы не определены — взяты млн, проверь шапку"))
                v = c["value"] * (c["scale"] or 1e6) / 1e6
                # слагаемые расходов печатают то со скобками, то без — складываем по модулю, знак первого
                total += v if len(addrs) == 1 else abs(v)
            if bad:
                continue
            if len(addrs) > 1:
                first = cells[addrs[0]]["value"]
                total = -total if first < 0 else total
            vals.setdefault(year, {})[code] = total
    # производные, если в отчёте нет итоговой строки (частый случай — «Итого обязательства»)
    for year, d in vals.items():
        if "total_liabilities" not in d and "current_liabilities" in d and "long_term_liabilities" in d:
            d["total_liabilities"] = d["current_liabilities"] + d["long_term_liabilities"]
            problems.append(("total_liabilities", year, "—", "строки нет, посчитано кодом: кратко + долгосрочные"))
    return vals, problems


def main():
    layout = json.load(open(sys.argv[1]))
    answers = [json.load(open(p)) for p in sys.argv[2:]]
    va, pa = resolve(layout, answers[0])
    print("== адреса:", "все в порядке" if not pa else "")
    for p in pa:
        print("  ", p)
    for year in sorted(va):
        bad = [(c, round(r, 4)) for c, r, t in check_report(va[year]) if r is not None and t != "ok"]
        nod = [c for c, r, t in check_report(va[year]) if r is None]
        print(f"== {year}: проверки", "сошлись" if not bad else bad, "| нет данных:" if nod else "", nod or "")
    years = sorted(va)
    for y0, y1 in zip(years, years[1:]):
        c0, c1, nc = va[y0].get("cash_and_equiv"), va[y1].get("cash_and_equiv"), va[y1].get("net_change_in_cash")
        fx = va[y1].get("fx_effect_on_cash", 0)
        if None not in (c0, c1, nc):
            ok = min(abs(c0 + nc + fx - c1), abs(c0 + nc - c1)) <= 1
            print(f"== остаток денег {y0}→{y1}: {c0:,.0f} + {nc:,.0f} (+ курс {fx:,.0f}) против {c1:,.0f}", "✓" if ok else "✗")
    if len(answers) > 1:
        a, b = answers[0]["lines"], answers[1]["lines"]
        keys = sorted(set(a) | set(b))
        same = diff = 0
        print("== агент А против агента Б")
        for k in keys:
            for y in sorted(set(a.get(k, {})) | set(b.get(k, {}))):
                x, z = a.get(k, {}).get(y), b.get(k, {}).get(y)
                if x == z:
                    same += 1
                else:
                    diff += 1
                    print(f"   {k}.{y}: А={x}  Б={z}")
        print(f"   совпало адресов {same}, расходится {diff}")
    json.dump(va, open(sys.argv[2].replace(".json", ".values.json"), "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
