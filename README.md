# QTE market-making, recording and replay

Python quoting and research infrastructure for the Queen's Tower Exchange student exchange. It combines inventory-aware quoting, asynchronous order handling, a compressed market-data recorder and a virtual-time replay.

An order is not just a price: it can be pending, live, partially filled, stale or waiting for cancellation. This portfolio extract makes those transitions inspectable and reproduces two later fixes: long inventory should lower quotes, and a rejected amendment should retain the exchange-confirmed size.

## Run offline

Use Python 3.12 or later, from the repository root. These examples use only the standard library:

    python -m qte_mm.demo
    python -m qte_mm.replay
    python -m qte_mm.record_example --out results/local/recording

The demo shows a $99.90/$100.10 band at a $100 mark. Flat quotes are $99.92/$100.08. With +200 shares, the historical rule moved them up to $99.93/$100.09; corrected quotes move down to $99.91/$100.07. It also reproduces an amendment from 100 to 200 shares: after rejection, the original stored 200 while the corrected handler retains 100.

The replay runs the real quote/order handlers against a small bundled recorded-data excerpt. The recorder example feeds synthetic messages through the recorder and gzip writer: two identical book messages produce one book row; one tape print produces one trade row. No credentials, environment file or gateway connection is needed.

## Read the implementation

| Component | Entry point |
|---|---|
| Quote construction, inventory and order state | [qte_mm/bot.py](qte_mm/bot.py) |
| Original defaults, explicitly supplied | [qte_mm/config.py](qte_mm/config.py) |
| Wire envelopes, requests and local rate limiter | [qte_mm/client.py](qte_mm/client.py) |
| Book deduplication and queued hourly gzip files | [qte_mm/recorder.py](qte_mm/recorder.py) |
| Recorded-data event queue and exchange approximation | [qte_mm/replay.py](qte_mm/replay.py) |
| Design and modelling assumptions | [Architecture](docs/ARCHITECTURE.md) |
| Bugs, tests and reproduction commands | [Validation](docs/VALIDATION.md) |
| Data provenance, coverage and permissions | [Data notes](data/README.md) |
| Original implementation and later changes | [Project history](docs/PROJECT_HISTORY.md) |

## Replay as a development tool

The replay lets you inspect order handling and repeat a run without connecting to the exchange. Its bundled excerpt is a small functional fixture. Data provenance and exchange-model assumptions are documented in the [data notes](data/README.md) and [architecture](docs/ARCHITECTURE.md).

## Tests

    python -m venv .venv
    .venv/Scripts/python.exe -m pip install -r requirements-test.txt
    .venv/Scripts/python.exe -m pytest -q

On macOS/Linux, use .venv/bin/python. Tests cover inventory direction and near-cap rounding, tick/band placement, selected order lifecycles, primary/backup separation, recorder compression/rotation, protocol units, an exact round trip including rebate, deterministic replay and source/data provenance. CI exercises Linux/Python 3.12 and Windows/Python 3.13.

## Scope and development

Original sources, including the gateway supervisor and earlier same-tape markout research, are preserved under [history](history/README.md). The public package extracts the quoting, lifecycle and replay work; operational deployment and account state stay outside it. Live integration has not been revalidated, and the existing deployment was not changed. The original client requires the optional websockets package when explicitly connecting; offline commands do not import it.
