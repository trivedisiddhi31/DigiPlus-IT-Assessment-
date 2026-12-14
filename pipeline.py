#!/usr/bin/env python3
"""Stream kpi_5min.csv -> out.json. Router reads lines; N workers each own a set of cells."""
import argparse, csv, json, os, pickle, time, zlib, multiprocessing as mp
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

LATE = 24  # rows arrive at most 2 h (24 slots) late
MIN_DOWN = 3  # change request: an incident needs 3 down intervals in a row (was 2)
HERE = os.path.dirname(os.path.abspath(__file__))
IST = timezone(timedelta(hours=5, minutes=30))

def slot_of(ts):  # '...Z' is UTC
    return int(datetime.fromisoformat(ts.replace('Z', '+00:00')).timestamp()) // 300

def volume(counter, before):  # R3
    return 0 if before is None else counter - before if counter >= before else counter

def worker(q, out, vendor):
    pending, prev, cells, cache = {}, {}, {}, {}
    top, done, dup, late, bad = 0, 0, 0, 0, 0
    def flush(limit):
        nonlocal done
        for s in sorted(k for k in pending if k < limit):
            for cell, (seq, counter, prb, avail) in pending.pop(s).items():
                p = prev.get(cell)
                vol = volume(counter, p)
                prev[cell] = counter
                if prb != '':  # CHARLIE sends a 0-1 fraction, not a percentage
                    prb = float(prb) * (100 if vendor.get(cell) == 'CHARLIE' else 1)
                else:
                    prb = None
                cells.setdefault(cell, {})[s] = (vol, avail, prb, seq, counter)  # seq, counter: for late batches
        done = max(done, limit)
    for batch in iter(q.get, None):
        for line in batch:
            try:  # one broken row must not kill a worker (the reader would hang)
                seq, ts, cell, counter, prb, _, _, _, avail = line.rstrip('\r\n').split(',')
                s = cache.get(ts) or cache.setdefault(ts, slot_of(ts))
                seq, counter, avail = int(seq), int(counter), int(avail)
                if prb: float(prb)
            except ValueError:
                bad += 1
                continue
            if s < done:
                late += 1
                continue
            slot = pending.setdefault(s, {})
            old = slot.get(cell)
            dup += old is not None
            if old is None or seq > old[0]:  # R1
                slot[cell] = (seq, counter, prb, avail)
            if s > top:
                top = s
                flush(top - LATE)
    flush(float('inf'))
    out.put((cells, dup, late, bad))

def run(path, n):
    with open('%s/cells.csv' % path) as f:
        meta = {r['cell_id']: r for r in csv.DictReader(f)}
    vendor = {c: r['vendor'] for c, r in meta.items()}
    out = mp.Queue()
    qs = [mp.Queue(maxsize=8) for _ in range(n)]  # bounded: backpressure on the reader
    ps = [mp.Process(target=worker, args=(q, out, vendor)) for q in qs]
    for p in ps: p.start()
    batches, owner, rows, short = [[] for _ in range(n)], {}, 0, 0
    with open('%s/kpi_5min.csv' % path) as f:
        next(f)
        for line in f:
            parts = line.split(',', 3)
            if len(parts) < 4:
                short += 1
                continue
            cell = parts[2]
            w = owner.get(cell)
            if w is None:
                w = owner[cell] = zlib.crc32(cell.encode()) % n
            batches[w].append(line)
            rows += 1
            if len(batches[w]) >= 2000:
                qs[w].put(batches[w]); batches[w] = []
    for q, b in zip(qs, batches):
        q.put(b); q.put(None)
    cells, dup, late, bad = {}, 0, 0, short
    for _ in ps:
        c, d, l, b = out.get(); cells.update(c); dup += d; late += l; bad += b
    for p in ps: p.join()
    return meta, cells, rows, dup, late, bad

def iso(s):
    return datetime.fromtimestamp(s * 300, IST).strftime('%Y-%m-%d %H:%M')

def ist(text):
    """'2026-01-01 01:00', '...T01:00:00' or with an offset -> naive IST datetime."""
    d = datetime.fromisoformat(text.strip().replace('Z', '+00:00'))
    return d.astimezone(IST).replace(tzinfo=None) if d.tzinfo else d

def incidents(path, cells):
    sites = {}
    for cell, ser in cells.items():
        down = sorted(s for s, v in ser.items() if v[1] == 0)  # R4
        i = 0
        while i < len(down):
            j = i
            while j + 1 < len(down) and down[j + 1] == down[j] + 1: j += 1
            if j - i + 1 >= MIN_DOWN:  # R5
                sites.setdefault(cell.split('-')[0], []).append((down[i], down[j] + 1, cell))
            i = j + 1
    with open('%s/maintenance.csv' % path) as f:
        win = [(r['site_id'], ist(r['start_ist']), ist(r['end_ist']), r['ticket']) for r in csv.DictReader(f)]
    res = []
    for site, runs in sites.items():
        merged = []
        for a, b, c in sorted(runs):
            if merged and a < merged[-1][1]:
                merged[-1][1] = max(b, merged[-1][1]); merged[-1][2].add(c)
            else:
                merged.append([a, b, {c}])
        for a, b, cs in merged:
            t = next((w[3] for w in win if w[0] == site and w[1] <= ist(iso(a)) and ist(iso(b)) <= w[2]), None)  # R6
            res.append(dict(site=site, start_ist=iso(a), end_ist=iso(b), minutes=(b - a) * 5,
                            cells=sorted(cs), planned=t is not None, ticket=t))
    return sorted(res, key=lambda r: r['start_ist'])

def sleeping(cells, t0, skip=(), min_ref=2e7, ratio=.05, min_run=6):
    """Day 2 vs the same time on day 1: available, normally >20 MB, now <5% of that, 30+ min."""
    res = []
    for cell, ser in cells.items():
        if cell in skip: continue  # decommissioned: silence is expected
        best, cur = [], []
        for s in range(t0 + 288, t0 + 576):
            now, ref = ser.get(s), ser.get(s - 288)
            if now is None or ref is None: continue  # missing is no evidence either way
            if now[1] > 0 and ref[0] > min_ref and now[0] < ratio * ref[0]:
                cur.append((s, now[0], ref[0]))
            elif now[1] == 0 or ref[0] > min_ref:
                cur = []
            if len(cur) > len(best): best = list(cur)
        if len(best) >= min_run:
            first, last = best[0][0], best[-1][0]
            # evidence: did the other cells on the same tower keep working?
            today = before = 0
            for other, o in cells.items():
                if other != cell and other.split('-')[0] == cell.split('-')[0]:
                    for s in range(first, last + 1):
                        if s in o and s - 288 in o:
                            today += o[s][0]; before += o[s - 288][0]
            res.append(dict(cell=cell, start_ist=iso(first), end_ist=iso(last + 1), from_slot=first - t0, to_slot=last - t0,
                            silent_intervals=len(best), traffic_gb=round(sum(x[1] for x in best) / 1e9, 4),
                            same_time_yesterday_gb=round(sum(x[2] for x in best) / 1e9, 3),
                            neighbours_vs_yesterday=round(today / before, 2) if before else None))
    return sorted(res, key=lambda r: -r['silent_intervals'])

def decommissioned(meta):
    """Cells that cells.csv marks as switched off (any 'decom...' column or value)."""
    no = ('', '0', 'no', 'n', 'false', 'none', 'null')
    return sorted(c for c, r in meta.items() if any(
        'decom' in str(v).lower() or ('decom' in k.lower() and str(v).strip().lower() not in no)
        for k, v in r.items() if k and v))

def report(path, meta, cells, rows, dup, late, bad, workers, rps):
    """Clean readings -> incidents, sleeping cells, totals, out.json."""
    t0 = min(min(v) for v in cells.values())
    total, day, ven, grid, series, load = 0, {}, {}, {}, {}, {}
    width = max(max(v) for v in cells.values()) - t0 + 1
    for cell, ser in sorted(cells.items()):
        g = ['.'] * width; vols = [None] * width; load[cell] = [None] * width; first = min(ser); prbs = [v[2] for v in ser.values() if v[2] is not None]
        for s, (vol, avail, prb, _, _) in ser.items():
            total += vol
            d = iso(s)[:10]; day[d] = day.get(d, 0) + vol
            v = meta[cell]['vendor']; ven[v] = ven.get(v, 0) + vol
            i = s - t0; vols[i] = round(vol / 1e6, 1); load[cell][i] = None if prb is None else round(prb, 1)
            g[i] = 'x' if avail == 0 else 'f' if s == first else '0' if vol < 1e6 else str(min(5, 1 + int(vol / 1e8)))
        grid[cell] = ''.join(g); series[cell] = vols
    off = decommissioned(meta)
    inc, sl = incidents(path, cells), sleeping(cells, t0, off)
    found = {s['cell'] for s in sl}
    near = [s for s in sleeping(cells, t0, off, min_ref=1e7, ratio=.2, min_run=4) if s['cell'] not in found]
    gb = lambda d: {k: round(v / 1e9, 3) for k, v in sorted(d.items())}
    allprb = [v[2] for s in cells.values() for v in s.values() if v[2] is not None]
    summary = dict(total_gb=float((Decimal(total) / 10**9).quantize(Decimal('0.01'), ROUND_HALF_UP)), total_bytes=total,
                   clean_readings=sum(len(v) for v in cells.values()), bad_rows=bad, decommissioned=off, gb_by_ist_date=gb(day), gb_by_vendor=gb(ven),
                   mean_prb=round(sum(allprb) / len(allprb), 2), rows=rows, duplicates=dup, too_late=late,
                   incidents=len(inc), unplanned=sum(not i['planned'] for i in inc), sleeping=len(sl),
                   workers=workers, rows_per_second=rps, min_down=MIN_DOWN, start_ist=iso(t0))
    with open(os.path.join(HERE, 'out.json'), 'w') as f:
        json.dump(dict(summary=summary, incidents=inc, sleeping=sl, near_misses=near, map=grid, series=series, prb=load,
                       cells={c: [c.split('-')[0], meta.get(c, {}).get('cluster', ''), meta.get(c, {}).get('vendor', '')] for c in grid}), f)
    print(json.dumps(summary, indent=1))
    print('\nA1 clean readings:', summary['clean_readings'])
    print('A2 total GB: %.2f' % summary['total_gb'])
    print('A3 unplanned incidents:', summary['unplanned'])
    print('A4 mean PRB: %.2f' % summary['mean_prb'])
    print('A5 sleeping cells:', ','.join(sorted(found)))
    print('near misses (check by eye, not part of A5):', ','.join(s['cell'] for s in near) or 'none')

if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('data', nargs='?', default='data')
    ap.add_argument('--workers', type=int, default=4)
    a = ap.parse_args()
    started = time.time()
    meta, cells, rows, dup, late, bad = run(a.data, a.workers)
    secs = time.time() - started
    with open(os.path.join(HERE, 'state.pkl'), 'wb') as f:  # checkpoint of the clean readings
        pickle.dump((meta, cells, rows, dup, late, bad), f)
    report(a.data, meta, cells, rows, dup, late, bad, a.workers, round(rows / secs))  