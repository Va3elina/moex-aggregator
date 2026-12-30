"""Сверка ответа API-чтеца с эталонным ответом агента: совпадение чисел по полям lines (cur/prev) + проверки баланса."""
import json, os, sys, sqlite3, shutil, csv
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import de_db


def vals(wdir, ans):
    cells = {c["addr"]: c for c in json.load(open(os.path.join(wdir, "layout.json")))}
    out = {}
    for f, cc in ans.get("lines", {}).items():
        for col in ("cur", "prev"):
            a = cc.get(col)
            if not a:
                continue
            al = a if isinstance(a, list) else [a]
            try:
                out[(f, col)] = round(sum(abs(cells[x]["value"] or 0) for x in al), 1)
            except KeyError:
                out[(f, col)] = "BAD:" + str(al)
    return out


def compare(wdir, ref="answer_A.json", got="answer_api.json"):
    r, g = vals(wdir, json.load(open(os.path.join(wdir, ref)))), vals(wdir, json.load(open(os.path.join(wdir, got))))
    keys = set(r) | set(g)
    same = [k for k in keys if r.get(k) == g.get(k)]
    diff = [(k, r.get(k), g.get(k)) for k in sorted(keys) if r.get(k) != g.get(k)]
    return len(same), len(keys), diff


def checks(wdir, company, period, got):
    con = sqlite3.connect(":memory:")
    src = sqlite3.connect(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(wdir.rstrip("/")))), "fundamentals.db"))
    for (sql,) in src.execute("select sql from sqlite_master where type='table'"):
        con.execute(sql)
    con.row_factory = sqlite3.Row
    n, bad = de_db.load_answer(con, company, period, "2000-01-01", wdir, ans_name=got)
    return n, bad, de_db.checks(con, company, f"{company}:{period}:pdf")


if __name__ == "__main__":
    got = sys.argv[1]
    ids = {r["slug"]: r["db_id"] for r in csv.DictReader(open("de/companies.csv"))}
    tot = [0, 0]
    for d in sys.argv[2:]:
        slug, per = d.split("/")[1], d.rstrip("/").split("/")[-1]
        s, n, diff = compare(d, got=got)
        tot[0] += s; tot[1] += n
        k = checks(d, ids[slug], per, got)
        print(f"{d}: совпало {s}/{n}; проверки {[(a, b, c) for a, b, c in k[2] if abs(c) > 0.5] or 'ок'}; плохих адресов {len(k[1])}")
        for x in diff[:12]:
            print("    ", x)
    print("ИТОГО", tot, round(100 * tot[0] / max(tot[1], 1), 1), "%")
