#!/usr/bin/env python3
"""Merge a late batch into the saved state, without reading the main feed again.
usage: apply_late.py data/kpi_late.csv data      (run pipeline.py first)"""
import csv, os, pickle, sys
from pipeline import HERE, slot_of, volume, report

def apply(cells, vendor, path):
    """R1 still applies: the highest ingest_seq wins. R2 does not: this batch is accepted however late."""
    filled, replaced, ignored, touched = 0, 0, 0, set()
    with open(path) as f:
        for r in csv.DictReader(f):
            cell, s, seq = r['cell_id'], slot_of(r['ts']), int(r['ingest_seq'])
            old = cells.setdefault(cell, {}).get(s)
            if old and seq <= old[3]:
                ignored += 1
                continue
            filled += old is None
            replaced += old is not None
            prb = r['prb_util']
            prb = float(prb) * (100 if vendor.get(cell) == 'CHARLIE' else 1) if prb else None
            cells[cell][s] = (0, int(r['avail_sec']), prb, seq, int(r['dl_bytes_total']))
            touched.add(cell)
    for cell in touched:  # a new reading also changes the volume of the one after it
        before = None
        for s in sorted(cells[cell]):
            _, avail, prb, seq, counter = cells[cell][s]
            cells[cell][s] = (volume(counter, before), avail, prb, seq, counter)
            before = counter
    return filled, replaced, ignored, len(touched)

if __name__ == '__main__':
    late_file, data = sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else 'data'
    with open(os.path.join(HERE, 'state.pkl'), 'rb') as f:  # our own file; never load someone else's pickle
        meta, cells, rows, dup, late, bad = pickle.load(f)
    done = apply(cells, {c: r['vendor'] for c, r in meta.items()}, late_file)
    print('late batch: %d gaps filled, %d readings replaced, %d ignored (older seq), %d cells recomputed' % done)
    report(data, meta, cells, rows, dup, late, bad, 0, 0)
    print('\nA6 and A7 are the total GB and unplanned incidents printed above.')