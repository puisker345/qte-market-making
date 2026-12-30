# Validation

## Commands

The offline package has no external runtime dependency. Tests use pytest:

    python -m pip install -r requirements-test.txt
    python -m pytest -q
    python -m qte_mm.demo
    python -m qte_mm.record_example --out results/local/recording
    python -m qte_mm.replay --out results/local/replay.json
    python -m qte_mm.replay --variant historical-quotes --latency-ms 120

The historical-quotes control restores only the original target_quotes method. Both controls share later lifecycle corrections and the explicit offline adapter. It is not a raw historical deployment comparison.

## Checks

The local suite passed 280 tests on Windows/Python 3.13.15. It includes:

- The 254 inventory-direction, cap, band, tick, near-cap and close-phase tests ported to the actual importable core.
- New/accepted/rejected/cancelled traces, partial/full fills, backup separation, late rejects and old zombie purge handling.
- A rejected amendment retaining the confirmed quantity, acceptance committing the requested size, and a fill during a rejected amendment retaining its actual remaining quantity.
- Completed primary/backup request references being removed.
- A hand-calculated replay: buy 10 at $99.92 and sell 10 at $100.08, gross $1.60, maker rebate $0.04, flat final P&L $1.64.
- No-print replay producing no fills or P&L; exact recorded replay repetition; empty/unsorted input, declared end-time boundaries and invalid latency rejection.
- Protocol integer-string units, rolling local rate-limit boundaries, failed send handling, recorder deduplication, gzip rotation/closure and disk-error propagation at shutdown.
- Published snapshot/data fingerprints, unchanged-core AST comparison and deterministic reproductions that expose the historical failures.

The original lifecycle assertions failed before the size/reference corrections. The quote counterexample fails the historical rule. CI repeats tests and all documented offline examples on Linux/Python 3.12 and Windows/Python 3.13.

These are finite offline checks. They do not certify every acknowledgement/fill/reconnect ordering, actual gateway integration, queue position, all live configurations or a bound on pending/backup exposure. Some original assumptions remain intentionally visible.

## Replay checks

The recorded fixture supports deterministic execution and order-handler checks. The synthetic round-trip test verifies accounting against a hand calculation. The fixture is not used here to advertise returns, presence or a strategy improvement.

The data notes describe the fixture's size and provenance; the architecture explains approximate fills, queue behaviour, marking and latency. Those assumptions remain relevant when using the tool for further research.

## Evidence

- [Failure reproductions](../results/failure-reproductions.json).
- [Data metadata](../data/sample/metadata.json).
- [Original-source provenance](../history/provenance.json).

The original markout study and older local replay outputs are historical research, not rerun or relabelled as new results. Current live trading and the operational deployment remain outside this portfolio validation.
