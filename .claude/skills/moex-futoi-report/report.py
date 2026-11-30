#!/usr/bin/env python3
"""Ежемесячный отчёт Бирже об использовании FUTOI (АлгоПак).

Считает число конечных пользователей на проде и собирает xlsx + pdf по шаблону.

    python3 report.py                 # текущий месяц (запускать в последний день месяца)
    python3 report.py --month 2026-12
    python3 report.py --month 2026-12 --count 18   # без SSH, число уже известно

Нужно: openpyxl (pip install openpyxl), SSH-доступ root@<сервер> по ключу
(без пароля) — только для подсчёта; LibreOffice (soffice) — для PDF.
"""
from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

HERE = Path(__file__).resolve().parent
SERVER = "root@103.88.243.232"
MONTHS = ["январь", "февраль", "март", "апрель", "май", "июнь", "июль",
          "август", "сентябрь", "октябрь", "ноябрь", "декабрь"]
MONTHS_GEN = ["января", "февраля", "марта", "апреля", "мая", "июня", "июля",
              "августа", "сентября", "октября", "ноября", "декабря"]

# Методика с октября 2026 (решение Вадима 30.10.2026): конечный пользователь =
# сам купил подписку (amount > 0, есть платёж, не триал, не возврат),
# и подписка действует на момент подсчёта.
QUERY = r'''
import os
from sqlalchemy import create_engine, text
e = create_engine(os.environ["DB_URL"])
B = ("s.amount>0 and not s.is_trial and s.status in ('active','expired','cancelled') "
     "and s.yk_payment_id is not null and s.started_at is not null")
with e.connect() as c:
    q = lambda sql: c.execute(text(sql)).scalar()
    print("NOW", q("select now()"))
    print("COUNT", q("select count(distinct s.user_id) from subscriptions s where " + B +
                    " and s.started_at<=now() and coalesce(s.expires_at,'2100-01-01')>now()"))
    print("INMONTH", q("select count(distinct s.user_id) from subscriptions s where " + B +
                      " and s.started_at < '%(end)s' and coalesce(s.expires_at,'2100-01-01') >= '%(start)s'"))
'''


def last_day(y: int, m: int) -> date:
    nxt = date(y + 1, 1, 1) if m == 12 else date(y, m + 1, 1)
    return date.fromordinal(nxt.toordinal() - 1)


def count_on_prod(y: int, m: int) -> int:
    start = date(y, m, 1)
    end = date(y + 1, 1, 1) if m == 12 else date(y, m + 1, 1)
    script = QUERY % {"start": start, "end": end}
    cmd = ["ssh", "-o", "ConnectTimeout=15", "-o", "BatchMode=yes", SERVER,
           "docker exec -i $(docker ps -qf label=com.docker.compose.service=api | head -1) python3 -"]
    out = subprocess.run(cmd, input=script, capture_output=True, text=True, timeout=120)
    if out.returncode != 0:
        sys.exit(f"SSH/запрос не прошёл:\n{out.stderr}\nМожно задать число вручную: --count N")
    vals = dict(line.split(" ", 1) for line in out.stdout.strip().splitlines())
    print(f"Прод, {vals['NOW']}: действуют сейчас = {vals['COUNT']}, "
          f"действовали в месяце хоть день = {vals['INMONTH']}")
    return int(vals["COUNT"])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", help="YYYY-MM, по умолчанию текущий месяц")
    ap.add_argument("--count", type=int, help="число пользователей, если без SSH")
    ap.add_argument("--out", default=".", help="папка для файлов")
    a = ap.parse_args()

    t = date.today()
    y, m = map(int, a.month.split("-")) if a.month else (t.year, t.month)
    n = a.count if a.count is not None else count_on_prod(y, m)

    import openpyxl
    wb = openpyxl.load_workbook(HERE / "template.xlsx")
    ws = wb.active
    ws.title = f"Отчет FUTOI {m:02d}.{y}"
    ws["B8"] = f"{MONTHS[m - 1]} {y}"
    ws["B9"] = last_day(y, m).strftime("%d.%m.%Y")
    ws["B13"] = n
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
    ws["B16"] = f"«___» {MONTHS_GEN[nm - 1]} {ny} г."

    out = Path(a.out).expanduser()
    out.mkdir(parents=True, exist_ok=True)
    xlsx = out / f"otchet-{y}-{m:02d}-futoi.xlsx"
    wb.save(xlsx)
    print(f"xlsx: {xlsx}")

    soffice = shutil.which("soffice") or "/Applications/LibreOffice.app/Contents/MacOS/soffice"
    if Path(soffice).exists() or shutil.which("soffice"):
        subprocess.run([soffice, "--headless", "--convert-to", "pdf", "--outdir", str(out), str(xlsx)],
                       capture_output=True)
        print(f"pdf:  {xlsx.with_suffix('.pdf')}")
    else:
        print("PDF не собран: нет LibreOffice. Открой xlsx и сохрани как PDF.")
    print(f"Срок сдачи: не позднее 03.{nm:02d}.{ny}")


if __name__ == "__main__":
    main()
