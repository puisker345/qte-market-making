"""Original defaults with explicit configuration inputs; no automatic environment reads."""

def make_config(environ=None):
    environ = {} if environ is None else environ
    return {
        "STRAT_ID": environ.get("STRAT_ID", "mmq"),
        "DRY_RUN": environ.get("DRY_RUN", "1") == "1",
        "NAMES": environ.get("NAMES", "AAPL,SPY,XLF,XLK,GOOGL"),
        "QUOTE_NOTIONAL": float(environ.get("QUOTE_NOTIONAL", 25000)),
        "MIN_NOTIONAL": 6000.0,


        # that need 2 lots so a partial fill still leaves >= 1 lot at the best price
        "LOTS": {k.strip(): int(v) for k, v in (x.split(":") for x in environ.get("LOTS", "").split(",") if ":" in x)},
        "LOT2_NAMES": {n.strip() for n in environ.get("LOT2_NAMES", "").split(",") if n.strip()},
        "STALE_NEW": environ.get("STALE_NEW", "1") == "1",      # stale order -> fresh order at once (amend can't revive)
        "BACKUP": environ.get("BACKUP", "0") == "1",            # 1-lot backup quote 1 tick behind each primary (per name via experiment)
        "LOW_PRES": float(environ.get("LOW_PRES", 0.60)),        # session presence below this -> 2-lot buffer
        "UNWIND_SKIP": environ.get("UNWIND_SKIP", "0") == "1",
        "SKIP_NAMES": set(x.strip() for x in environ.get("SKIP_NAMES", "").split(",") if x.strip()),
        "LOT_MULT": float(environ.get("LOT_MULT", 1.0)),   # quote this many round lots per side (0 = old $ sizing)
        "OPEN_SKIP_S": float(environ.get("OPEN_SKIP_S", 300)),
        "MAX_NOTIONAL": float(environ.get("MAX_NOTIONAL", 110000)),
        "SPREAD_FRAC": float(environ.get("SPREAD_FRAC", 0.80)),
        "SPREAD_FRAC_MAX": 0.86,
        "CUSHION": int(environ.get("CUSHION", 1)),
        "CUSH_MAX_FRAC": float(environ.get("CUSH_MAX_FRAC", 0.20)),
        "FLAT_START_MIN": float(environ.get("FLAT_START_MIN", 30)),  # minutes before close: start flattening
        "FLAT_FULL_MIN": float(environ.get("FLAT_FULL_MIN", 5)),     # minutes before close: full flatten mode
        "SIZE_MULT": 1.0,
        "BUSY_SIZE_MULT": 1.0,  # size multiplier while the band is moving (vol cushion >= BUSY_VOL ticks)
        "BUSY_VOL": 2,      # per-name/experiment multiplier on quote size     # min ticks between each quote and the band edge   # keep a buffer under the 90% rule when holding old quotes
        "NET_SOFT": float(environ.get("NET_SOFT", 1_500_000)),
        "NET_HARD": float(environ.get("NET_HARD", 2_500_000)),
        "GROSS_HARD": float(environ.get("GROSS_HARD", 14_000_000)),
        "NAME_SOFT": float(environ.get("NAME_SOFT", 40000)),  # $ inventory per name before full skew
        "LOSS_STOP": float(environ.get("LOSS_STOP", 400_000)),
        "NAME_HARD": float(environ.get("NAME_HARD", 150_000)),
        "UNWIND": float(environ.get("UNWIND", 1.0)),
        "MIN_EDGE_FRAC": float(environ.get("MIN_EDGE_FRAC", 0.35)),  # reducing quote keeps >=35% of its distance from mid
        "HEDGE_AGGR": float(environ.get("HEDGE_AGGR", 3_000_000)),   # |net| above which hedges cross the spread   # 0 = off, 1 = reducing quote can reach mid-band   # $ per-name inventory: park adding side at the edge
        "NAME_PULL": float(environ.get("NAME_PULL", 450_000)),   # $ per-name inventory: drop adding side entirely
        "NET_PULL": float(environ.get("NET_PULL", 3_300_000)),   # $ book net: drop adding side entirely (limit 3.99M)
        "HEDGE": environ.get("HEDGE", "1") == "1",
        "HEDGE_ETFS": environ.get("HEDGE_ETFS", "SPY,XLK,XLF,XLV,XLE,XLC,XLP,XLU,XLB,XLRE,MTUM,USMV").split(","),
        "HEDGE_CLIP": float(environ.get("HEDGE_CLIP", 150_000)),  # $ per hedge order
        "HEDGE_MAX_PER_ETF": float(environ.get("HEDGE_MAX_PER_ETF", 500_000)),
        "HEDGE_EVERY_S": float(environ.get("HEDGE_EVERY_S", 10)),
        "HEDGE_TRIGGER": float(environ.get("HEDGE_TRIGGER", 2_000_000)),  # $ |net| at which hedging starts
        "HEDGE_TARGET": float(environ.get("HEDGE_TARGET", 1_800_000)),    # $ |net| hedging brings it back to
        "NEAR_CAP_MID": environ.get("NEAR_CAP_MID", "1") == "1",
        "CLOSE_REDUCE_S": float(environ.get("CLOSE_REDUCE_S", 120)),  # v17: final seconds: per-name reducing side only
        "HEDGE_ROOM_FRAC": float(environ.get("HEDGE_ROOM_FRAC", 0.5)),    # v18: hedge an ETF up to this fraction of its cap
        "CLOSE_TRIM_MIN": float(environ.get("CLOSE_TRIM_MIN", 60_000)),   # v18: in the flatten window, trim names above this ($)
        "CLOSE_TRIM_FLOOR": float(environ.get("CLOSE_TRIM_FLOOR", 40_000)), # v18: ...down to this ($)
        "STALE_CANCEL": environ.get("STALE_CANCEL", "1") == "1",   # v17f: cancel a stale order at once (don't wait 750 ms)
        "TRIM_CROSS": float(environ.get("TRIM_CROSS", 0.72)),     # v17: above this fraction of cap a trim may cross our own quote
        "TRIM_CANCEL_S": float(environ.get("TRIM_CANCEL_S", 1.5)),  # v17: cancel an unfilled capped trim/hedge after this
        "HEDGE_CROSS": float(environ.get("HEDGE_CROSS", 2_500_000)),  # v17: |net| above this -> hedge may cross our own ETF quote   # v16c: 0 = no mid/5x reducing quote near the cap
        "KEEP_TOL": 0,                                               # v16b: per-group override via experiment.json (ticks)
        "TRIM_START": float(environ.get("TRIM_START", 0.55)),     # v16a: cross the spread above this fraction of cap
        "TRIM_TARGET": float(environ.get("TRIM_TARGET", 0.40)),   # ...down to this fraction
        "CAP_SIZE1": float(environ.get("CAP_SIZE1", 0.40)),       # v16a: quote 1 lot only once inventory > this fraction of cap
        "MIN_REQUOTE_S": float(environ.get("MIN_REQUOTE_S", 0.5)),   # per name throttle
        "MIN_REST_S": 0.20,     # 150 ms delay + 50 ms min rest
        "PENDING_TIMEOUT_S": 3.0,
    }
