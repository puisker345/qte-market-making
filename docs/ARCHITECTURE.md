# Architecture and model boundaries

## From book to order

The protocol uses JSON envelopes with version, type and payload. Prices and money arrive as integer millionths of a dollar; the client serialises outbound price and size fields as strings. The client is an adapter to an observed gateway contract, not an independently verified exchange specification.

Bot.on_msg updates instruments, wall bands, marks, positions and obligations. Book changes feed an exponentially weighted movement estimate, which influences the cushion from the band. target_quotes computes a bid and ask strictly inside the band, applies inventory/net skew, rounds sizes to the configured convention and handles adding-side edge/pull decisions. Near-cap and close-time logic can make the reducing side more aggressive.

The strategy must balance presence against inventory: backing away can reduce fills but lose qualifying time; larger sizes preserve a minimum after partial fills but add exposure. A cap/lot estimate and an incomplete local order view can still be wrong. Target checks do not establish a bound on all pending, backup or simultaneously filled exposure.

The original implementation also includes capped trimming and ETF hedge logic. The offline extract retains those methods. The small default tape does not establish their live effectiveness.

## Order lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending_new: new sent
    pending_new --> live: accepted
    pending_new --> removed: rejected
    live --> pending_amend: amendment sent
    pending_amend --> live: accepted commits requested values
    pending_amend --> live: rejected retains confirmed values
    live --> pending_cancel: cancel sent
    pending_cancel --> removed: cancellation confirmed
    live --> stale: wall moves past quote
    live --> removed: fully filled
```

This shows selected transitions; stale replacements, backups and timeout/reconciliation paths also appear in source.

requote chooses new, amend or cancel requests. Pending operations wait for acknowledgements or reconciliation; the bot avoids crossing its own recognised opposite quote. Stale replacement can leave an old level temporarily alive, so zombie bookkeeping separates its later purge from the replacement. Optional backup orders maintain another level and can become the primary as targets move.

Order.price and Order.size now represent the confirmed view. new_price and new_size hold a pending amendment. Acceptance commits the requested values, rejection clears them, and an authoritative order-state message replaces the view. Partial executions update remaining quantity and inventory. Completed request references are released.

This separation fixes the demonstrated rejected-size error. It does not certify every possible out-of-order fill/ack/reconnect sequence or every gateway version. Tests cover defined traces; original pending-timeout assumptions and reconciliation limits remain visible in source.

The original supervisor, reconnect loops, persistence, status files and operating controls are preserved in history/originals/mm_bot.py. The portfolio core accepts an injected client, starts with explicit empty state and does not launch those services. Configuration is module-scoped; each replay loads an isolated module. Concurrent sessions should use separate instances of that module/process.

## Capture

Recorder.on_msg sorts depth levels, writes only changed book representations and records every supplied print. A queue moves compression and file writes to Writer's thread. Files rotate by recorder day and local hour, with headers for books, trades, marks, obligations and events. The synthetic example and tests cover duplicate suppression, queue draining, rotation and gzip closure.

The inherited queue is unbounded, and captured disk failures are raised at writer shutdown; this is not a complete production telemetry system. Capture timestamps are local receive times, rounded to milliseconds. Equal timestamps have an explicit stable merge order in replay, not a recovered exchange-wide causal ordering.

## Virtual-time replay

The replay is adapted from the original sim_final.py exchange model:

- CSV gzip streams are merged by receive timestamp. A heap holds order arrival, response, wake, sample and stale-purge events.
- Book observations reach the bot at recorded receive time. New/amend/cancel requests take the configured one-way delay to the model; responses take that delay again. There is no additional synthetic market-data delay.
- Quotes strictly inside the wall can rest. Marketable requests consume recorded student/wall depth under the inherited approximation; self-trade prevention cancels recognised own opposite levels.
- Selected matched-print types can fill a passive quote at least as good as the print: a strictly better price receives up to the full print size; an equal price receives up to half. There is no explicit queue model.
- Orders at or beyond a moved wall become stale and can be purged after 750 ms. Presence is sampled once per second using resting size, band placement and spread.
- Maker rebate is modelled as 0.20 basis points; taker fee as 0.30 basis points. Terminal P&L is cash + inventory marked at the final wall midpoint − fees. The internal ledger uses floating-point dollars; it is not forced liquidation.

Identical physics do not prove unbiased policy comparisons. Historical student depth includes our old quotes; trade and queue outcomes do not respond to the new policy; tick/lot conventions and caps are approximate; the replay does not enforce the full gateway's risk, message-rate and cure rules. Max net exposure is sampled once per second, and cap-breach counts are checked at fills rather than every possible market move.

The earlier replay_markout.py fits fill/markout behaviour on the tape it evaluates. It is retained as research history, not presented as an independent out-of-sample test.

## Cost

Most per-name arithmetic is bounded, but book_net_gross scans positions and some order operations scan local orders. For R recorded rows and E scheduled events, the event heap contributes approximately O(E log E); the CSV merge depends on the number of streams, while order matching adds work proportional to relevant resting levels. Input rows are streamed rather than loading the whole market tape into memory. The example is small enough to prioritise inspectability over speculative optimisation.
