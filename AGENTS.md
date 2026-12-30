# Maintenance

- Default commands are offline; do not read .env, connect to the gateway or touch the operational repositories.
- Preserve history/originals byte-for-byte and label later fixes and replay assumptions.
- Use explicit configuration, clock, client and data inputs for tests and examples.
- Run python -m pytest -q, python -m qte_mm.demo and python -m qte_mm.replay before publishing code changes.
- Report negative results and inherited model limitations. Replay P&L is not live profitability.
- Keep credentials, account state, deployment scripts, private diagnostics and application reports outside Git.
