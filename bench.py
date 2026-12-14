#!/usr/bin/env python3
"""Rows per second with 1 and 4 workers, median of 3 runs. usage: bench.py data"""
import os, sys, time, statistics
from pipeline import run

if __name__ == '__main__':
    path = sys.argv[1] if len(sys.argv) > 1 else 'data'
    print(f'CPUs: {os.cpu_count()}\n| Workers | Rows per second |\n|---|---|')
    for n in (1, 4):
        rates = []
        for _ in range(3):
            t = time.time()
            rows = run(path, n)[2]
            rates.append(rows / (time.time() - t))
        print(f'| {n} | {statistics.median(rates):,.0f} |')
