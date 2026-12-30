# Project history

The reviewed current bot is the deploy/mm_bot.py blob a47e757ade006c3a32e9f63bed02f4c48634d021 from the user's operational repository. The client, recorder, markout study and sim_final.py are user-provided local sources. Published snapshot fingerprints and origins are recorded in history/provenance.json. The operational repositories and paused deployment were not modified.

## Later portfolio work

- Reverse the initial inventory-inset sign; allow the reducing quote to reach the midpoint under the existing band and uncrossed guards.
- Keep pending amendment size separate from confirmed size for primary and backup orders; commit it only on acceptance, retain actual remaining quantity on rejection, and clear completed request references.
- Extract importable quoting/order handlers with explicit state/client/configuration; remove implicit environment loading, log threads and persistence from the default path.
- Make recorder output and client inputs explicit, surface writer errors at shutdown, and load the optional network dependency lazily.
- Adapt the original replay's exchange/event mechanics to explicit inputs and isolated virtual time. Enforce the declared input horizon. Preserve the original script for comparison.
- Add exact lifecycle/accounting cases, recorder/client checks, source/data provenance checks, original-failure reproductions, recorded examples and offline CI.

These changes are later portfolio work, not retroactive live results. The quote-rule control restores only target_quotes; it shares the current adapter and lifecycle fixes, so it is not a complete replay of the historical deployed program.

The user confirms permission to share QTE source and recorded data. The bundled market-data excerpt contains anonymous price/size observations, not credentials, team identifiers or account positions. No new licence terms have been invented. A broader data archive and deployment configuration are unnecessary for the small public reproduction.

Historical live diagnostics contain losses. The portfolio presents implementation checks rather than performance claims; it does not attribute all historical losses to one issue.

**Contribution note:** Saim Khan self-coded the original quoting, recording, replay and deployment implementation. Later portfolio documentation was agent-assisted.
