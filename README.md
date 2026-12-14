# DigiPlus-IT-Assessment-
DGP1.eyJ2IjoxLCJyIjoiMjMyMTcwIiwibiI6IlNpZGRoaSBUcml2ZWRpIiwicyI6MTc5NzIyNjg0ODcwNywiYSI6eyJhMSI6IjI3Mjk5NyIsImEyIjoiNjQyMjkuMDkiLCJhMyI6IjIxIiwiYTQiOiI0Mi4wNiIsImE1IjoiTUg2MDQ4LTIsTUg2MDQ4LTMsIE1IMzQ4NC0zLE1INzU0Mi0zLCBNSDg4MTUtMSIsImE2IjoiNjQsMjI5Ljk3IiwiYTciOiIxOCJ9LCJ0Ijp7ImExIjpbNDU0MjgzOSw0NTQ2OTczXSwiYTIiOls0NTg1NzQzLDQ1OTY5NDRdLCJhMyI6WzQ2Mjc3MTAsNDYyNzk4OF0sImE0IjpbNDYzOTc4Myw0NjQyNjc3XSwiYTUiOls0NjY2NTQzLDc4MjIxMDJdLCJhNiI6WzU4MTAzNTIsNTgxMDM1Ml0sImE3IjpbNTkwMTcyMiw1OTAyNTExXX0sImNyIjo0NzgyMTIzLCJnIjo4MTk0OTMxfQ.17khcv3

# Night handover (NOC-5980)

Streams 48 hours of 5-minute counters for 480 cells and shows the next shift what broke, how much traffic was carried, and which cells look healthy but carry nothing.

## Requirements and installation
- Python 3.9 or newer
- Git, to clone the repository
- A modern web browser
No third-party packages are needed, so there is nothing to `pip install`.

    git clone https://github.com/YOUR-USERNAME/YOUR-REPO.git
    cd YOUR-REPO
    mkdir data

Copy the four CSV files into `data/`.

## Technology used
| Part | Technology |
| Pipeline | Python standard library: `multiprocessing`, `csv`, `zlib`, `datetime` |
| Saved state and output | `pickle` (`state.pkl`), JSON (`out.json`) |
| API and web server | `http.server` |
| Console | HTML, CSS, JavaScript, Canvas (cell map), SVG (charts) |
| Tests | `unittest` |

## Project structure
    pipeline.py      streams the feed, detects incidents and sleeping cells
    apply_late.py    merges the late rows
    server.py        serves the API and console
    index.html       console page
    audit.py         checks the data against the dictionary and rules
    bench.py         measures rows per second
    tests/           unit tests
    data/            input CSVs (not committed)

## Run
Python 3.9 or newer, no extra packages. Put `cells.csv`, `maintenance.csv`, `kpi_5min.csv` and `kpi_late.csv` in `data/`.

    python pipeline.py data --workers 4            # writes out.json and state.pkl
    python apply_late.py data/kpi_late.csv data    # change request: merges the late rows
    python server.py                               # http://localhost:8000

Other tools:
    python audit.py data                  # checks the data against the dictionary and rules
    python bench.py data                  # rows per second with 1 and 4 workers
    python -m unittest discover tests     # small made-up data with known answers

On Linux or macOS use `python3`.
API: `/api/summary`, `/api/incidents`, `/api/sleeping`, `/api/map`, `/api/series`, `/api/prb`, `/api/cells`, `/api/near_misses`. All JSON replies, errors included, carry `handover_ref`.

## How it works
- The reader streams `kpi_5min.csv` line by line and sends each cell to one worker (CRC32 of the cell id) over a bounded queue.
- A worker holds 2 hours of unfinished intervals, keeps the highest `ingest_seq`, then finalises them in time order.
- It keeps one record per cell per interval, so memory grows with cells x intervals, not with raw rows.

## Where the data disagrees with the dictionary
CHARLIE sends `prb_util` as a 0-1 fraction, not 0-100 (CHARLIE max 0.995, ALPHA and BRAVO max 99.5). The pipeline multiplies it by 100. Without this the mean PRB would be 33.75 instead of 42.06.

## Change request
- An incident now needs 3 down intervals in a row, not 2.
- `apply_late.py` reads only the late file and the saved `state.pkl`, not the main feed. The highest `ingest_seq` still wins, and only affected cells are recalculated.
- Late batch: 72 gaps filled, 23 readings replaced, 29 cells recalculated.

| | Before | After |
|---|---|---|
| Total traffic, GB | 64229.09 | 64229.97 |
| Unplanned incidents | 21 (2-interval rule) | 18 (3-interval rule, with late rows) |

## Choices
- `ts` is UTC and maintenance windows are IST, so everything is shown in IST.
- A missing row is not down, and it breaks a run of down intervals.
- Sleeping cell: available, traffic under 5% of the same time on day 1 (when that was over 20 MB per 5 minutes), for 30 minutes or more. Decommissioned cells are skipped.

## Checks
A separate pandas calculation gave the same total traffic and unplanned incidents, before and after the change.

## Speed (278,456 rows, 1-CPU Linux sandbox, median of 3 runs)
| Workers | Rows per second |
|---|---|
| 1 | 285,380 |
| 4 | 253,706 |

With one CPU, extra workers only add overhead.

## Cut
No live-updating console and no database. Tests use made-up data. Sleeping detection has only one day of history, so it cannot learn weekly patterns.
