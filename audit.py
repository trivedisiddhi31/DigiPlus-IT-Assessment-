#!/usr/bin/env python3
"""Check the data against the dictionary and the rules. Streams the file. usage: audit.py data"""
import csv, sys, collections as C
from pipeline import slot_of

path = sys.argv[1] if len(sys.argv) > 1 else 'data'
for name in ('cells.csv', 'maintenance.csv'):
    rows = list(csv.DictReader(open(f'{path}/{name}')))
    print(f'\n{name}: {len(rows)} rows')
    for col in (rows[0] if rows else []):
        vals = C.Counter(r[col] for r in rows)
        print(f'  {col}: {len(vals)} distinct, e.g. {vals.most_common(4)}')
vendor = {r['cell_id']: r['vendor'] for r in csv.DictReader(open(f'{path}/cells.csv'))}

with open(f'{path}/kpi_5min.csv') as f:
    reader = csv.reader(f)
    head = next(reader)
    lo, hi, empty, sample = {}, {}, C.Counter(), {}
    prb, step, prev, top, lag, seen = C.defaultdict(list), C.defaultdict(list), {}, 0, 0, set()
    for r in reader:
        v = vendor.get(r[2], 'UNKNOWN')
        seen.add(r[2])
        for col, x in zip(head, r):
            sample.setdefault(col, x)
            if x == '':
                empty[col, v] += 1
                continue
            try: n = float(x)
            except ValueError: continue
            lo[col, v] = min(n, lo.get((col, v), n))
            hi[col, v] = max(n, hi.get((col, v), n))
        s = slot_of(r[1]); top = max(top, s); lag = max(lag, top - s)
        if r[4]: prb[v].append(float(r[4]))
        c = int(r[3])
        if r[2] in prev and c > prev[r[2]]: step[v].append(c - prev[r[2]])
        prev[r[2]] = c

print('\nkpi_5min.csv first values:', sample)
print('Per vendor [min, max, empty]. A unit that differs between vendors is a dictionary suspect.')
for col, v in sorted(lo):
    print(f'  {col:20} {v:8} {lo[col, v]:<12g} {hi[col, v]:<14g} {empty[col, v]}')
median = lambda a: sorted(a)[len(a) // 2] if a else None
for v in prb:
    print(f'  {v}: median PRB {median(prb[v])}, median counter step {median(step[v])}')
print(f'Most intervals a row arrived behind the newest one: {lag} (R2 allows 24)')
print('Cells listed but never seen:', sorted(set(vendor) - seen) or 'none')
