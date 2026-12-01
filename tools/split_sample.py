#!/usr/bin/env python3
"""Раскладывает сэмпл lab08 по структуре бакета S3.

    batch/day=YYYY-MM-DD/slot=HH-MM/transactions.jsonl   транзакции по десятиминутным слотам (UTC)
    cancellations/day=YYYY-MM-DD/cancellations.jsonl     отмены по дню отмены
    exchange_rates/day=YYYY-MM-DD/rates.jsonl            курсы по дню обновления
    reference/{users,test_users,promo_codes}.jsonl       справочники как есть

Строки пишутся байт в байт как в исходных файлах, без пересериализации JSON.

Пример:
    python3 split_sample.py --sample ~/labs/lab08/sample --out ~/labs/lab08/bucket
    mc mirror --overwrite --remove ~/labs/lab08/bucket local/npl-de-lab08-2026

--until 2026-11-19T12:00   опубликовать только то, что «появилось бы» к этому моменту (UTC):
                           файл слота — после окончания слота, строки дневных файлов — с временем раньше until
--empty-slots create       создавать пустые файлы для слотов без транзакций (по умолчанию не создаются)
"""
import argparse
import json
import shutil
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

SLOT = timedelta(minutes=10)
MONTHS = {m: i for i, m in enumerate(
    ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], start=1)}
REFERENCE = ['users.jsonl', 'test_users.jsonl', 'promo_codes.jsonl']


def utc(ts):
    return datetime.fromtimestamp(int(ts), tz=timezone.utc)


def parse_cancelled_at(s):
    # "2026 Nov 16 23:04", без часового пояса, считаем UTC; месяц разбираем сами, чтобы не зависеть от локали
    year, mon, day, hm = s.split()
    hh, mm = hm.split(':')
    return datetime(int(year), MONTHS[mon], int(day), int(hh), int(mm), tzinfo=timezone.utc)


def slot_start(dt):
    return dt.replace(minute=dt.minute - dt.minute % 10, second=0, microsecond=0)


def read_lines(path):
    """Пары (сырая строка без перевода строки, разобранный JSON); пустые строки пропускаются."""
    with open(path, encoding='utf-8') as f:
        for n, raw in enumerate(f, start=1):
            raw = raw.rstrip('\n').rstrip('\r')
            if raw.strip():
                try:
                    yield raw, json.loads(raw)
                except json.JSONDecodeError as e:
                    sys.exit(f'{path}:{n}: не JSON: {e}')


def write(path, lines):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'w', encoding='utf-8', newline='\n') as f:
        for raw in lines:
            f.write(raw + '\n')


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--sample', required=True, type=Path, help='папка sample/')
    ap.add_argument('--out', required=True, type=Path, help='куда положить дерево бакета (будет очищена)')
    ap.add_argument('--until', help='момент UTC, например 2026-11-19T12:00')
    ap.add_argument('--empty-slots', choices=['skip', 'create'], default='skip')
    a = ap.parse_args()

    until = datetime.fromisoformat(a.until).replace(tzinfo=timezone.utc) if a.until else None

    if a.out.exists():
        shutil.rmtree(a.out)
    a.out.mkdir(parents=True)

    # транзакции -> слоты
    slots = defaultdict(list)
    for raw, rec in read_lines(a.sample / 'transactions_sample.jsonl'):
        slots[slot_start(utc(rec['created_at']))].append(raw)
    published = {s: rows for s, rows in slots.items() if until is None or s + SLOT <= until}

    if a.empty_slots == 'create' and slots:
        first = min(slots).replace(hour=0, minute=0)
        last = max(slots).replace(hour=23, minute=50)
        s = first
        while s <= last:
            if until is None or s + SLOT <= until:
                published.setdefault(s, [])
            s += SLOT

    for s, rows in published.items():
        write(a.out / f'batch/day={s:%Y-%m-%d}/slot={s:%H-%M}/transactions.jsonl', rows)

    # дневные файлы
    def daily(src, name, prefix, when):
        days = defaultdict(list)
        for raw, rec in read_lines(a.sample / src):
            t = when(rec)
            if until is None or t < until:
                days[t.date()].append(raw)
        for d, rows in days.items():
            write(a.out / f'{prefix}/day={d:%Y-%m-%d}/{name}', rows)
        return days

    canc = daily('cancellations_sample.jsonl', 'cancellations.jsonl', 'cancellations',
                 lambda r: parse_cancelled_at(r['cancelled_at']))
    rates = daily('exchange_rates_sample.jsonl', 'rates.jsonl', 'exchange_rates',
                  lambda r: utc(r['timestamp']))

    (a.out / 'reference').mkdir(parents=True, exist_ok=True)
    for name in REFERENCE:
        shutil.copyfile(a.sample / name, a.out / 'reference' / name)

    n_tx = sum(len(r) for r in published.values())
    print(f'транзакции:  {n_tx} строк в {len(published)} файлах слотов '
          f'(из них пустых {sum(1 for r in published.values() if not r)})')
    print(f'отмены:      {sum(len(r) for r in canc.values())} строк, дни {", ".join(f"{d:%m-%d}" for d in sorted(canc))}')
    print(f'курсы:       {sum(len(r) for r in rates.values())} строк, дни {", ".join(f"{d:%m-%d}" for d in sorted(rates))}')
    print(f'справочники: {", ".join(REFERENCE)}')
    print(f'готово: {a.out}')


if __name__ == '__main__':
    main()
