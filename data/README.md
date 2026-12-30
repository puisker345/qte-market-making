# Recorded excerpt

sample/books_16.csv.gz and sample/trades_16.csv.gz contain 1,184 changed-book rows and 1,504 prints for AAPL, SPY and TSLA. Source: the user's 30 October 2026 recorder files.

The declared selection was 16:00:00–16:05:00 UTC. The chosen instruments have observations from 16:00:00.056 to 16:01:29.521 in that selection, an observed span of 89.465 seconds. This is not five minutes of continuous captured market state. Replay starts at the declared start and ends after the final observation plus two seconds to drain responses.

The selection was fixed before the portfolio's quote-rule comparisons. It is a development example from previously investigated data, not an untouched holdout. The bundled fixture supports deterministic execution checks rather than a strategy-performance benchmark.

metadata.json records full-source and subset fingerprints, times, row counts, selected instrument metadata and assumptions. Tick values are inferred from the first observed depth gaps. Round lots follow the historical replay convention. Caps are taken from a later learned local snapshot, not independently reconstructed official account limits at the tape time. Starting positions are flat and synthetic.

Student levels may include the original bot's quotes, which can bias counterfactual replay. No team/order identifiers, tokens, account state, obligation records or diagnostic session logs are included. The user confirms permission to share QTE code and recorded data.
