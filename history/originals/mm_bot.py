"""
QTE equity market-making quoter (v1 - conservative).

    python mm_bot.py            # uses settings from .env
    Ctrl+C                      # stops: sends Mass Cancel, then exits

What it does
  * Connects, Mass-Cancels anything left over, subscribes to the chosen names.
  * For each name, reads the wall (band edges) from the book and rests ONE bid
    and ONE offer strictly inside it, with spread <= SPREAD_FRAC x band width
    (rule: <= 90%), and size >= the presence minimum (adapts if rejected).
  * Skews quotes against inventory; pulls the side that adds risk when book
    net/gross get near the limits (to avoid a book-level cure, which cancels
    everything and does NOT excuse presence).
  * Stops itself (Mass Cancel) if daily P&L falls below -LOSS_STOP.
  * DRY_RUN=1 computes and prints quotes without sending any orders.

Settings (.env):
  STRAT_ID=mmq            registered strategy id (must be live in the console)
  DRY_RUN=1               1 = no orders, 0 = live
  NAMES=AAPL,SPY,...      or "ALL" for every tradable assigned name
  QUOTE_NOTIONAL=80000    starting $ per side per name (auto-reduced on reject)
  SPREAD_FRAC=0.80        quoted spread as a fraction of band width (must be < 0.90)
  NET_SOFT=1500000  NET_HARD=2500000  GROSS_HARD=14000000   ($)
  LOSS_STOP=400000        $ daily loss at which the bot cancels and exits
"""
import asyncio
import collections
import logging
import math
import os
import signal
import sys
import time
from collections import defaultdict, deque

from qte_client import PX, QTEClient, load_env

load_env()
CFG = {
    "STRAT_ID": os.environ.get("STRAT_ID", "mmq"),
    "DRY_RUN": os.environ.get("DRY_RUN", "1") == "1",
    "NAMES": os.environ.get("NAMES", "AAPL,SPY,XLF,XLK,GOOGL"),
    "QUOTE_NOTIONAL": float(os.environ.get("QUOTE_NOTIONAL", 25000)),
    "MIN_NOTIONAL": 6000.0,


    # that need 2 lots so a partial fill still leaves >= 1 lot at the best price
    "LOTS": {k.strip(): int(v) for k, v in (x.split(":") for x in os.environ.get("LOTS", "").split(",") if ":" in x)},
    "LOT2_NAMES": {n.strip() for n in os.environ.get("LOT2_NAMES", "").split(",") if n.strip()},
    "STALE_NEW": os.environ.get("STALE_NEW", "1") == "1",      # stale order -> fresh order at once (amend can't revive)
    "BACKUP": os.environ.get("BACKUP", "0") == "1",            # 1-lot backup quote 1 tick behind each primary (per name via experiment)
    "LOW_PRES": float(os.environ.get("LOW_PRES", 0.60)),        # session presence below this -> 2-lot buffer
    "UNWIND_SKIP": os.environ.get("UNWIND_SKIP", "0") == "1",
    "SKIP_NAMES": set(x.strip() for x in os.environ.get("SKIP_NAMES", "").split(",") if x.strip()),
    "LOT_MULT": float(os.environ.get("LOT_MULT", 1.0)),   # quote this many round lots per side (0 = old $ sizing)
    "OPEN_SKIP_S": float(os.environ.get("OPEN_SKIP_S", 300)),
    "MAX_NOTIONAL": float(os.environ.get("MAX_NOTIONAL", 110000)),
    "SPREAD_FRAC": float(os.environ.get("SPREAD_FRAC", 0.80)),
    "SPREAD_FRAC_MAX": 0.86,
    "CUSHION": int(os.environ.get("CUSHION", 1)),
    "CUSH_MAX_FRAC": float(os.environ.get("CUSH_MAX_FRAC", 0.20)),
    "FLAT_START_MIN": float(os.environ.get("FLAT_START_MIN", 30)),  # minutes before close: start flattening
    "FLAT_FULL_MIN": float(os.environ.get("FLAT_FULL_MIN", 5)),     # minutes before close: full flatten mode
    "SIZE_MULT": 1.0,
    "BUSY_SIZE_MULT": 1.0,  # size multiplier while the band is moving (vol cushion >= BUSY_VOL ticks)
    "BUSY_VOL": 2,      # per-name/experiment multiplier on quote size     # min ticks between each quote and the band edge   # keep a buffer under the 90% rule when holding old quotes
    "NET_SOFT": float(os.environ.get("NET_SOFT", 1_500_000)),
    "NET_HARD": float(os.environ.get("NET_HARD", 2_500_000)),
    "GROSS_HARD": float(os.environ.get("GROSS_HARD", 14_000_000)),
    "NAME_SOFT": float(os.environ.get("NAME_SOFT", 40000)),  # $ inventory per name before full skew
    "LOSS_STOP": float(os.environ.get("LOSS_STOP", 400_000)),
    "NAME_HARD": float(os.environ.get("NAME_HARD", 150_000)),
    "UNWIND": float(os.environ.get("UNWIND", 1.0)),
    "MIN_EDGE_FRAC": float(os.environ.get("MIN_EDGE_FRAC", 0.35)),  # reducing quote keeps >=35% of its distance from mid
    "HEDGE_AGGR": float(os.environ.get("HEDGE_AGGR", 3_000_000)),   # |net| above which hedges cross the spread   # 0 = off, 1 = reducing quote can reach mid-band   # $ per-name inventory: park adding side at the edge
    "NAME_PULL": float(os.environ.get("NAME_PULL", 450_000)),   # $ per-name inventory: drop adding side entirely
    "NET_PULL": float(os.environ.get("NET_PULL", 3_300_000)),   # $ book net: drop adding side entirely (limit 3.99M)
    "HEDGE": os.environ.get("HEDGE", "1") == "1",
    "HEDGE_ETFS": os.environ.get("HEDGE_ETFS", "SPY,XLK,XLF,XLV,XLE,XLC,XLP,XLU,XLB,XLRE,MTUM,USMV").split(","),
    "HEDGE_CLIP": float(os.environ.get("HEDGE_CLIP", 150_000)),  # $ per hedge order
    "HEDGE_MAX_PER_ETF": float(os.environ.get("HEDGE_MAX_PER_ETF", 500_000)),
    "HEDGE_EVERY_S": float(os.environ.get("HEDGE_EVERY_S", 10)),
    "HEDGE_TRIGGER": float(os.environ.get("HEDGE_TRIGGER", 2_000_000)),  # $ |net| at which hedging starts
    "HEDGE_TARGET": float(os.environ.get("HEDGE_TARGET", 1_800_000)),    # $ |net| hedging brings it back to
    "NEAR_CAP_MID": os.environ.get("NEAR_CAP_MID", "1") == "1",
    "CLOSE_REDUCE_S": float(os.environ.get("CLOSE_REDUCE_S", 120)),  # v17: final seconds: per-name reducing side only
    "HEDGE_ROOM_FRAC": float(os.environ.get("HEDGE_ROOM_FRAC", 0.5)),    # v18: hedge an ETF up to this fraction of its cap
    "CLOSE_TRIM_MIN": float(os.environ.get("CLOSE_TRIM_MIN", 60_000)),   # v18: in the flatten window, trim names above this ($)
    "CLOSE_TRIM_FLOOR": float(os.environ.get("CLOSE_TRIM_FLOOR", 40_000)), # v18: ...down to this ($)
    "STALE_CANCEL": os.environ.get("STALE_CANCEL", "1") == "1",   # v17f: cancel a stale order at once (don't wait 750 ms)
    "TRIM_CROSS": float(os.environ.get("TRIM_CROSS", 0.72)),     # v17: above this fraction of cap a trim may cross our own quote
    "TRIM_CANCEL_S": float(os.environ.get("TRIM_CANCEL_S", 1.5)),  # v17: cancel an unfilled capped trim/hedge after this
    "HEDGE_CROSS": float(os.environ.get("HEDGE_CROSS", 2_500_000)),  # v17: |net| above this -> hedge may cross our own ETF quote   # v16c: 0 = no mid/5x reducing quote near the cap
    "KEEP_TOL": 0,                                               # v16b: per-group override via experiment.json (ticks)
    "TRIM_START": float(os.environ.get("TRIM_START", 0.55)),     # v16a: cross the spread above this fraction of cap
    "TRIM_TARGET": float(os.environ.get("TRIM_TARGET", 0.40)),   # ...down to this fraction
    "CAP_SIZE1": float(os.environ.get("CAP_SIZE1", 0.40)),       # v16a: quote 1 lot only once inventory > this fraction of cap
    "MIN_REQUOTE_S": float(os.environ.get("MIN_REQUOTE_S", 0.5)),   # per name throttle
    "MIN_REST_S": 0.20,     # 150 ms delay + 50 ms min rest
    "PENDING_TIMEOUT_S": 3.0,
}
assert CFG["SPREAD_FRAC"] < 0.9, "SPREAD_FRAC must be below 0.90 (presence rule)"

import logging.handlers
import queue as _queue
_fmt = logging.Formatter("%(asctime)s %(message)s")
_fh = logging.FileHandler("mm_bot.log"); _fh.setFormatter(_fmt)
_sh = logging.StreamHandler(sys.stdout); _sh.setFormatter(_fmt)
_q = _queue.SimpleQueue()
# all writes (file + terminal) happen on a background thread, so a stalled/paused terminal can
# never freeze the trading loop (suspected cause of the 14:41-14:47 freeze on 26 Oct)
_listener = logging.handlers.QueueListener(_q, _fh, _sh, respect_handler_level=True)
_listener.start()
_qh = logging.handlers.QueueHandler(_q); _qh.setFormatter(logging.Formatter("%(message)s"))
logging.basicConfig(level=logging.INFO, handlers=[_qh])
import atexit
atexit.register(_listener.stop)
log = logging.getLogger("mm")
SIDES = ("BUY", "SELL")


def keep_awake(on=True):
    """v15: stop Windows sleeping while the bot runs (laptop sleeps cost presence on 26/27 Oct)."""
    if sys.platform != "win32":
        return
    try:
        import ctypes
        ctypes.windll.kernel32.SetThreadExecutionState(0x80000000 | (0x00000001 if on else 0))
    except Exception:
        pass


class Order:
    __slots__ = ("price", "size", "state", "sent", "ref", "new_price")

    def __init__(self, price, size, state, ref):
        self.price, self.size, self.state, self.ref = price, size, state, ref
        self.sent, self.new_price = time.monotonic(), None


class Bot:
    def __init__(self):
        self.client = None
        self.tick = {}                 # inst -> tick size (int units)
        self.lot = {}
        self.names = []
        self.wall = {}                 # inst -> (bid, ask) int units
        self.mark = {}                 # inst -> int units
        self.pos = defaultdict(int)    # inst -> shares
        self.orders = {}               # (inst, side) -> Order
        self.refs = {}                 # request_ref -> (inst, side)
        self.notional = defaultdict(lambda: CFG["QUOTE_NOTIONAL"])
        self.last_quote = defaultdict(float)
        self.last_grow = defaultdict(float)
        self.cap_est = {}              # inst -> $ per-name cap learned from limit breaches / notices
        self.hedge_rr = 0
        self.exit_code = 0
        self.fill_buf = []
        self.last_pres_log = 0.0
        self.last_decay = 0.0
        self.last_book_mono = time.monotonic()
        self.wb_hist = {}
        self.stale_cnt = defaultdict(int)
        self.exp_assign, self.exp_params, self.exp_mtime = {}, {}, None
        self.vol_ew = {}
        self.sessions = []            # [(open_ms, close_ms)] from the exchange calendar
        self.hedge_pos = defaultdict(int)   # shares held as hedge (taker fills); quoting skews around this
        self.backups = {}                   # v15: (inst, side) -> Order, 1-lot backup quote behind the primary
        self.brefs = {}                     # v15: request_ref -> (inst, side) for backup messages
        self.zombies = {}                   # v15: (inst, side) -> {price: t} replaced stale orders not yet purged
        self.cush_used = {}                 # v15: inst -> cushion (ticks) of its current target
        try:
            import json as _j
            st = _j.load(open("bot_state.json"))
            for k, v in st.get("notional", {}).items():
                self.notional[k] = float(v)
            self.cap_est.update({k: float(v) for k, v in st.get("cap_est", {}).items()})
            for k, v in st.get("hedge_pos", {}).items():
                self.hedge_pos[k] = int(v)
            log.info(f"Loaded learned sizes for {len(st.get('notional', {}))} names")
            if os.path.exists("size_overrides.json"):
                ov = _j.load(open("size_overrides.json"))
                for k, v in ov.items():
                    self.notional[k] = min(self.notional[k], float(v))
                os.replace("size_overrides.json", "size_overrides.applied.json")
                log.info(f"Applied size cuts for {len(ov)} names from the review")
        except Exception:
            pass
        self.last_hedge = 0.0
        self.obligation = {}
        self.ex_net = self.ex_gross = None
        self.pnl = 0
        self.ready = False
        self.stopping = False
        self.market_open = False
        self.counts = defaultdict(int)

    # ---------------- risk ----------------
    def px(self, inst):
        m = self.mark.get(inst)
        if m:
            return m
        w = self.wall.get(inst)
        return (w[0] + w[1]) // 2 if w else None

    def book_net_gross(self):
        net = gross = 0.0
        for inst, q in self.pos.items():
            p = self.px(inst)
            if q and p:
                v = q * p / PX
                net += v
                gross += abs(v)
        # prefer the exchange's own numbers when we have them
        if self.ex_net is not None:
            # 29 Oct: the exchange's "used" figure is a magnitude. Before prices arrive our own net is 0, and the
            # old fallback took the sign from it (+$2.13M shown while we were really short -$2.10M). No own
            # estimate -> no direction.
            # 28 Oct 19:58-20:00: mixing our sign with the exchange's magnitude made net flip between +3.9M and
            # -3.9M whenever our own net crossed zero, and the close hedge whipsawed SELL/BUY ETFs. Our own
            # position-based net matched the exchange within 1.5%, so use it as is (the exchange enforces the
            # hard limit itself; NET_PULL keeps a $0.7M buffer).
            pass
        if self.ex_gross is not None:
            gross = max(gross, self.ex_gross)
        return net, gross

    # ---------------- quoting ----------------
    def target_quotes(self, inst):
        if inst in CFG["SKIP_NAMES"]:
            return {}
        w = self.wall.get(inst)
        t = self.tick.get(inst)
        if not w or not t:
            return None
        wb, wa = w
        width = (wa - wb) // t                     # band width in ticks
        if width < 3:
            return None                            # cannot sit strictly inside with a gap
        # Each quote sits at least `cush` ticks inside the band. With only 1 tick of cushion (26 Oct) any
        # 1-tick band move made a quote stale -> no presence; narrow-band names (NVDA, INTC, SPY...) ended
        # the day at 26-37% presence. Spread = band minus both cushions, never above SPREAD_FRAC of band.
        # cushion >= typical band move over our reaction time (mean + 1 sd, EWMA), so the band moving doesn't
        # make our quote stale before we can move it. 27 Oct recorder: NVDA/INTC/TSLA/SPY band moves >=2 ticks
        # within 0.5 s in 44-59% of seconds; calm names (PG, VZ) <10%.
        m1, m2 = self.vol_ew.get(inst, (0.0, 0.0))
        vol_c = math.ceil(m1 + math.sqrt(max(0.0, m2 - m1 * m1)))
        # 27 Oct 14:07: a 2-tick floor + 15%-of-band cushion pulled calm names toward mid -> 4-11x the fills and
        # -$25k/hr (vs +$1.4k/hr on 26 Oct). Floor is 1 tick again; only names whose band actually moves get
        # more, capped at CUSH_MAX_FRAC of the band so the spread never collapses.
        cush = max(1, min(max(self.P(inst, "CUSHION"), vol_c), int(self.P(inst, "CUSH_MAX_FRAC") * width), (width - 1) // 2))
        self.cush_used[inst] = cush
        spread = max(1, min(width - 2 * cush, int(math.floor(self.P(inst, "SPREAD_FRAC") * width))))
        inset_total = width - spread               # ticks to split between both sides
        mid_px = self.px(inst) or (wb + wa) // 2

        # inventory skew: long -> shift quotes down, short -> up
        inv_usd = (self.pos[inst] - self.hedge_pos.get(inst, 0)) * mid_px / PX   # market-making inventory
        tot_usd = self.pos[inst] * mid_px / PX                                    # total (exchange cap)
        net, gross = self.book_net_gross()
        fz = self.close_phase()                    # into the close: stronger skew, earlier parking, tighter hedge
        skew_frac = max(-1.0, min(1.0, inv_usd / (CFG["NAME_SOFT"] * (1 - 0.75 * fz))))
        skew_frac += max(-0.5, min(0.5, net / (2 * CFG["NET_SOFT"] * (1 - 0.6 * fz))))
        skew_frac = max(-1.0, min(1.0, skew_frac))
        room = inset_total - 2 * cush              # ticks available for skew beyond the cushions
        bid_inset = cush + round(room / 2 + skew_frac * room / 2)
        bid_inset = max(cush, min(inset_total - cush, bid_inset))
        ask_inset = inset_total - bid_inset
        bid = wb + bid_inset * t
        ask = wa - ask_inset * t
        if not (wb < bid < ask < wa):
            return None

        # per-name exchange cap Ci: exact if the exchange told us (risk notice), an upper bound if we were
        # rejected for it, else a guess from the learned presence size (presence min = 10% of Ci)
        known_cap = inst in self.cap_est
        cap = self.cap_est.get(inst) or self.guess_cap(inst)
        lot = self.lot.get(inst, 1)
        size_mult = self.P(inst, "SIZE_MULT")
        if vol_c >= self.P(inst, "BUSY_VOL"):       # 28 Oct replay: sweeps (~70% of busy-hour losses) fill our full size
            size_mult *= self.P(inst, "BUSY_SIZE_MULT")
        # 29 Oct: MTUM/NUE/LOW/PSX never met the presence size minimum at 30% of cap. Allow 36% while the
        # name's inventory is under 40% of cap (worst case after a full fill: 76% of cap, no breach).
        _inv = abs(self.pos[inst] * mid_px / PX)
        size_cap = 0.45 if _inv < 0.30 * cap else (0.36 if _inv < 0.40 * cap else 0.30)   # worst case after a fill: 75-76% of cap
        quote_usd = min(self.notional[inst] * size_mult, size_cap * cap)
        size = max(lot, int(math.ceil(quote_usd * PX / mid_px / lot)) * lot)
        if CFG["LOT_MULT"] > 0:
            # Rulebook Rev 4 (from 28 Oct): the presence minimum is ONE round lot per side (100 shares <= $250,
            # 40 shares $250-1000, 10 shares $1000-10000), not 10% of the cap. Every extra share we show is just
            # more inventory for the sweeps to fill. Bigger lot near each price boundary to stay compliant.
            px_d = mid_px / PX
            rl = 100 if px_d <= 275 else (40 if px_d <= 1100 else (10 if px_d <= 11000 else 1))
            # 30 Oct: the exchange assigns Li from the US source market's historical price, which can differ from
            # the QTE price (CAT, PSX, UNP, MTUM, BLK failed size at our guess) -> learned override per name.
            rl = max(rl, getattr(self, "lot_rl", {}).get(inst, 0), CFG["LOTS"].get(inst, 0))
            # 30 Oct: 96% of fills are partial (median 0.1 lot). A side below one lot doesn't count, and busy names are
            # nibbled several times a second -> show 2-3 lots where our maker fill rate is high, 1 lot elsewhere.
            ft = getattr(self, "fill_times", {}).get(inst)
            rate = sum(1 for x in ft if x > time.monotonic() - 60) / 60.0 if ft else 0.0
            mult = CFG["LOT_MULT"] * (1 if rate < 0.1 else (2 if rate < 0.5 else 3))
            if inst in CFG["LOT2_NAMES"]:
                mult = max(mult, 2 * CFG["LOT_MULT"])
            e_ = self.obligation.get(inst)
            if e_ and int(e_.get("session_eligible_seconds") or 0) > 600 and \
                    int(e_.get("session_qualifying_seconds") or 0) / int(e_["session_eligible_seconds"]) < CFG["LOW_PRES"]:
                mult = max(mult, 2 * CFG["LOT_MULT"])   # v15: protect names heading for the <50% ban   # 30 Oct 14:42: full fills -> pending_new gaps; buffer sooner
            if _inv > CFG["CAP_SIZE1"] * cap:
                mult = CFG["LOT_MULT"]   # v16a 2 Nov: GOOGL/NVDA/INTC/TSLA hit 77-92% of cap on 3-lot quotes -> 1 lot once inventory is big
            size = max(lot, int(math.ceil(rl * mult / lot)) * lot)
            if not hasattr(self, "lot_usd"):
                self.lot_usd = {}
            self.lot_usd[inst] = size * mid_px / PX

        want = {"BUY": (bid, size), "SELL": (ask, size)}
        # Risk handling that PRESERVES PRESENCE:
        #   "edge"  -> the risk-adding side is parked 1 tick inside the wall (still counts for presence,
        #              rarely fills) and the reducing side is made aggressive enough to keep spread compliant.
        #   "pull"  -> only near hard exchange limits do we drop the adding side completely.
        # ANY single-name cap breach puts the WHOLE BOOK into risk-reducing-only (observed 26 Oct),
        # so per-name limits are set well inside Ci.
        name_edge = min(CFG["NAME_HARD"], 0.30 * cap) * (1 - 0.7 * fz)
        # 27 Oct: with guessed caps at 6x size and pulls at 55%, small names (MOS, SKYD) lost a whole side and
        # sat at 0% presence (penalty + suspension risk). Pull later; edge mode still backs the adding side away.
        name_pull = min(CFG["NAME_PULL"], (0.70 if known_cap else 0.80) * cap)
        edge, pull = set(), set()
        if max(inv_usd, tot_usd) > name_edge or net > CFG["NET_HARD"] or (gross > CFG["GROSS_HARD"] and inv_usd >= 0):
            edge.add("BUY")
        if min(inv_usd, tot_usd) < -name_edge or net < -CFG["NET_HARD"] or (gross > CFG["GROSS_HARD"] and inv_usd <= 0):
            edge.add("SELL")
        # Near the cap, keep the adding side at the band edge with only the presence-minimum size (~10% of Ci)
        # instead of removing it (27 Oct: LMT/UPS/OXY lost a whole side -> <50% presence). Only pull when
        # even a minimum-size fill would take the name past 85% of its cap.
        min_usd = 0.11 * cap
        if CFG["LOT_MULT"] > 0:
            # 30 Oct: UGA (cap $52.7k) - a 2-lot bid ($29k) on a $25k position breached the cap, every BUY was
            # rejected and the name sat one-sided at 0%. Use the real order size for the cap checks.
            # 30 Oct 14:31: the old 0.11*cap "minimum size" margin no longer applies (minimum is one round lot), and it
            # pulled the adding side far too early (AVGO one-sided at 76% of cap). Use the real order size only.
            min_usd = size * mid_px / PX
            if self.P(inst, "BACKUP"):
                min_usd *= 2      # v17 2 Nov: UGA/APD breached caps - the backup is a 2nd lot on the adding side
        soft = set()
        # v17c 3 Nov: FDX/APD/MTUM sat one-sided at 0% for 10-40 min on $16-26k positions: the low-presence boost
        # (2-3 lots of 100 sh at ~$300) made the cap check pull the adding side. Shrink that side to ONE lot
        # before pulling it; pull only if even one lot would cross 85% of the cap.
        one_usd = min_usd
        one_sz = size
        if CFG["LOT_MULT"] > 0 and "rl" in locals():
            one_sz = max(lot, int(math.ceil(rl * CFG["LOT_MULT"] / lot)) * lot)
            one_usd = one_sz * mid_px / PX * (2 if self.P(inst, "BACKUP") else 1)
        # v17g 18 Nov: remember the one-lot size so trim_near_cap can keep big-lot names out of the one-sided zone
        if not hasattr(self, "one_usd_m"):
            self.one_usd_m = {}
        self.one_usd_m[inst] = one_usd
        shrink1 = set()
        if tot_usd > 0.80 * cap or tot_usd + one_usd > 0.85 * cap or net > CFG["NET_PULL"]:
            pull.add("BUY")
        elif tot_usd + min_usd > 0.85 * cap:
            shrink1.add("BUY")
        elif tot_usd + quote_usd > 0.85 * cap:
            soft.add("BUY")
        if tot_usd < -0.80 * cap or tot_usd - one_usd < -0.85 * cap or net < -CFG["NET_PULL"]:
            pull.add("SELL")
        elif tot_usd - min_usd < -0.85 * cap:
            shrink1.add("SELL")
        # 30 Oct: on 29 Oct net swung -$0.06M -> -$1.26M in the last 30 s. In the final 90 s, stop quoting the side
        # that adds to book net (costs <0.5% of the day's presence).
        if self.close_phase() > 0 and any(o_ <= time.time() * 1000 <= c_ and c_ - time.time() * 1000 < 90_000 for o_, c_ in self.sessions):
            if net > 250_000:
                pull.add("BUY")
            elif net < -250_000:
                pull.add("SELL")
        elif tot_usd - quote_usd < -0.85 * cap:
            soft.add("SELL")
        # v17 2 Nov: ~$90M of trade-based fills in the last 3 min (both ways) swung single names by $200-370k and
        # took gross from $4.0M to $6.2M at the close. In the final CLOSE_REDUCE_S, each name quotes only the side
        # that reduces ITS OWN position (flat names keep both). Costs <1% of the session's presence.
        if CFG["CLOSE_REDUCE_S"] > 0 and any(o_ <= time.time() * 1000 <= c_ and c_ - time.time() * 1000 < CFG["CLOSE_REDUCE_S"] * 1000
                                              for o_, c_ in self.sessions) and abs(tot_usd) > 0.5 * min_usd:
            pull.add("BUY" if tot_usd > 0 else "SELL")
        max_spread = int(0.86 * (wa - wb)) // t * t
        # 29 Oct: with near-mid quoting in fast names (big cushion) the parked side stayed near mid and inventory
        # grew to $0.4-0.5M per name; park the adding side 1-2 ticks inside the wall instead.
        ecush = max(1, min(cush, 2))
        if "BUY" in edge and "SELL" not in edge:
            b = wb + ecush * t
            a = min(want["SELL"][0], b + max_spread)
            if b < a < wa:
                want = {"BUY": (b, size), "SELL": (a, size)}
        elif "SELL" in edge and "BUY" not in edge:
            a = wa - ecush * t
            b = max(want["BUY"][0], a - max_spread)
            if wb < b < a:
                want = {"BUY": (b, size), "SELL": (a, size)}
        # GLFT / Avellaneda-Stoikov-style inventory skew: shift BOTH quotes by the same number of ticks,
        # linear in the position, so the spread is kept and the adding side backs away. The reducing quote
        # never gets closer to mid than MIN_EDGE_FRAC of its normal distance. (26 Oct: the old unwind put the
        # reducing quote 1 tick from mid; reducing fills lost -$10.7k / -0.38bp vs -$1.3k for adding fills.)
        inv_q = inv_usd if inst in CFG["HEDGE_ETFS"] else tot_usd   # ETFs skew around their hedge target
        frac = max(-1.0, min(1.0, inv_q / max(name_edge, 1.0))) * self.P(inst, "UNWIND")
        midb = (wb + wa) / 2
        keep = self.P(inst, "MIN_EDGE_FRAC") * (1 - 0.5 * fz)
        near_cap = CFG["LOT_MULT"] > 0 and abs(tot_usd) > 0.70 * cap
        # v16c 2 Nov: the near-cap "reducing quote at mid, 5x size" lost -3.8bp on $17M in 23 min (students pick it off
        # in a trend); trims (from TRIM_START) now do the reducing at ~-0.4bp. NEAR_CAP_MID=0 keeps the normal skew.
        near_cap = near_cap and self.P(inst, "NEAR_CAP_MID")   # v16d: per-group override (experiment.json)
        if near_cap:
            keep = 0.0   # 30 Oct: AVGO stuck at 80% of cap; let the reducing quote go to mid to attract fills
        if frac > 0 and "SELL" in want:            # long: move quotes down
            a0 = want["SELL"][0]
            shift = int(frac * max(0.0, (a0 - midb) * (1 - keep)) / t)
            a_ = a0 - shift * t
            if "BUY" in want:
                b_ = max(wb + cush * t, want["BUY"][0] - shift * t)
                if b_ < a_:
                    want["BUY"] = (b_, want["BUY"][1])
            if a_ > midb and a_ < wa and (("BUY" not in want) or want["BUY"][0] < a_):
                want["SELL"] = (a_, want["SELL"][1])
        elif frac < 0 and "BUY" in want:           # short: move quotes up
            b0 = want["BUY"][0]
            shift = int(-frac * max(0.0, (midb - b0) * (1 - keep)) / t)
            b_ = b0 + shift * t
            if "SELL" in want:
                a_ = min(wa - cush * t, want["SELL"][0] + shift * t)
                if a_ > b_:
                    want["SELL"] = (a_, want["SELL"][1])
            if b_ < midb and b_ > wb and (("SELL" not in want) or want["SELL"][0] > b_):
                want["BUY"] = (b_, want["BUY"][1])
        if near_cap:
            # ...and show 5x size on the reducing side (the wall is too thin for trims to do it)
            rs_ = "BUY" if tot_usd < 0 else "SELL"
            if rs_ in want:
                want[rs_] = (want[rs_][0], want[rs_][1] * 5)
        if soft:
            msz = max(lot, int(math.ceil(min_usd * PX / mid_px / lot)) * lot)
            for s_ in soft:
                if s_ in want:
                    want[s_] = (want[s_][0], min(want[s_][1], msz if CFG["LOT_MULT"] <= 0 else max(msz, want[s_][1])))
        for s_ in shrink1:
            if s_ in want and s_ not in pull:
                want[s_] = (want[s_][0], min(want[s_][1], one_sz))
                if not hasattr(self, "_shrink_log"):
                    self._shrink_log = defaultdict(float)
                if time.monotonic() - self._shrink_log[inst] > 60:
                    self._shrink_log[inst] = time.monotonic()
                    log.info(f"SHRINK1 {inst} {s_}: 1 lot ({one_sz}) instead of pull (inv ${tot_usd:,.0f} vs cap ${cap:,.0f})")
        for s in pull:
            want.pop(s, None)
        return want

    async def requote(self, inst, force=False):
        if self.stopping or not self.ready or not self.market_open:
            return
        now = time.monotonic()
        if not force and now - self.last_quote[inst] < CFG["MIN_REQUOTE_S"]:
            return
        now_ms = time.time() * 1000
        if any(o_ <= now_ms < o_ + CFG["OPEN_SKIP_S"] * 1000 for o_, c_ in self.sessions):
            for side in SIDES:          # opening 5 min don't count for presence and are the most volatile
                o = self.orders.get((inst, side))
                if o and o.state in ("live", "stale") and now - o.sent > CFG["MIN_REST_S"]:
                    await self.do_cancel(inst, side, o)
            return
        want = self.target_quotes(inst)
        if want is None:
            return
        self.last_quote[inst] = now
        for side in SIDES:
            o = self.orders.get((inst, side))
            tgt = want.get(side)
            bk = self.backups.get((inst, side))
            if self.P(inst, "BACKUP") and tgt and bk and bk.state == "live" and bk.price == tgt[0] and \
                    not (o and o.state.startswith("pending")):
                # v15: the target moved onto our backup: it becomes the primary, the old primary the backup
                if o and o.state == "live":
                    self.backups[(inst, side)] = o
                else:
                    self.backups.pop((inst, side), None)
                self.orders[(inst, side)] = o = bk
            if o and o.state.startswith("pending"):
                if now - o.sent > CFG["PENDING_TIMEOUT_S"]:
                    o.state = "live"      # assume it landed; order_state will correct us
                else:
                    continue
            if tgt is None:
                if o and o.state in ("live", "stale") and now - o.sent > CFG["MIN_REST_S"]:
                    await self.do_cancel(inst, side, o)
                continue
            price, size = tgt
            # never let our own bid meet our own offer (self-trade prevention cancels the resting one)
            other = self.orders.get((inst, "SELL" if side == "BUY" else "BUY"))
            if other and other.state != "stale":   # v15: a stale order is being purged anyway
                prices = [other.price] + ([other.new_price] if other.new_price else [])
                if (side == "BUY" and price >= min(prices)) or (side == "SELL" and price <= max(prices)):
                    continue
            if o is not None and o.state == "stale" and CFG["STALE_NEW"]:
                # v15: rules 2004/2006 - a stale order can't be revived by amend. Rest a fresh order now and let
                # the exchange purge the old one (750 ms); avoid its price level (would be a duplicate).
                self.zombies.setdefault((inst, side), {})[o.price] = now
                old_px = o.price
                price = self.free_price(inst, side, price)
                if price is None:
                    continue
                self.counts["stale_new"] += 1
                await self.do_new(inst, side, price, size)
                # v17f 17 Nov: a stale order can only be filled by direct student aggression (rule 2006) - i.e. picked
                # off - until the exchange purges it 750 ms later. 16 Nov: stale pick-offs were ~15% of our
                # student-to-student maker volume but ~half of its loss (~$48k). Cancel it now (~150 ms) instead.
                if CFG["STALE_CANCEL"] and not CFG["DRY_RUN"]:
                    self.counts["stale_cancel"] += 1
                    asyncio.create_task(self.cancel_later(inst, side, old_px, 0.0))
                continue
            if o is None or o.state in ("dead",):
                price = self.free_price(inst, side, price)
                if price is None:
                    continue
                await self.do_new(inst, side, price, size)
            elif o.state == "stale" or o.size < size or o.size > 1.5 * size or not self.still_good(inst, side, o, price):
                if now - o.sent < CFG["MIN_REST_S"]:
                    continue
                await self.do_amend(inst, side, o, price, size)
        if self.P(inst, "BACKUP") or self.backups.get((inst, "BUY")) or self.backups.get((inst, "SELL")):
            for side in SIDES:
                await self.manage_backup(inst, side, want.get(side) if self.P(inst, "BACKUP") else None)


    def free_price(self, inst, side, price):
        """Step a new order's price inward past any level where our replaced (stale) order may still rest;
        None if no free level is strictly inside the band."""
        z = self.zombies.get((inst, side), {})
        now = time.monotonic()
        for k in [k for k, t0 in z.items() if now - t0 > 2.0]:
            z.pop(k, None)
        t_ = self.tick[inst]
        w_ = self.wall.get(inst)
        for _ in range(4):
            if price not in z:
                return price if (w_ and w_[0] < price < w_[1]) else None
            price = price + t_ if side == "BUY" else price - t_
        return None

    async def manage_backup(self, inst, side, tgt):
        """One round lot, 1 tick behind the primary, strictly inside the band. It is the best quote while the
        primary is filled, self-trade-cancelled or being replaced, so presence survives those gaps."""
        key = (inst, side)
        b = self.backups.get(key)
        now = time.monotonic()
        if b and b.state.startswith("pending"):
            if now - b.sent > CFG["PENDING_TIMEOUT_S"]:
                b.state = "live"
            else:
                return
        w = self.wall.get(inst)
        t = self.tick.get(inst)
        prim = self.orders.get(key)
        if prim and prim.state in ("live", "pending_new", "pending_amend"):
            anchor = prim.new_price or prim.price
        elif tgt:
            anchor = tgt[0]
        else:
            anchor = None
        mid_ = self.px(inst) or ((w[0] + w[1]) // 2 if w else 0)
        pd_ = mid_ / PX if mid_ else 0
        size = 100 if pd_ <= 275 else (40 if pd_ <= 1100 else 10)
        size = max(size, getattr(self, "lot_rl", {}).get(inst, 0))
        bp = None if (anchor is None or not t) else (anchor - t if side == "BUY" else anchor + t)
        ok = bool(w and t and bp and w[0] < bp < w[1] and tgt is not None and bp not in self.zombies.get(key, {}))
        if ok:
            # the pair must still meet the 90% spread rule if the backup becomes the best quote
            opp = self.orders.get((inst, "SELL" if side == "BUY" else "BUY"))
            if opp and abs(opp.price - bp) > 0.88 * (w[1] - w[0]):
                ok = False
            for o in (opp, self.backups.get((inst, "SELL" if side == "BUY" else "BUY"))):
                if o and ((side == "BUY" and bp >= o.price) or (side == "SELL" and bp <= o.price)):
                    ok = False
        if not ok:
            if b and b.state == "live" and now - b.sent > CFG["MIN_REST_S"]:
                await self.backup_send("cancel", inst, side, b.price, 0, b)
            return
        if b is None:
            await self.backup_send("new", inst, side, bp, size, None)
            return
        behind_ok = (b.price < anchor and anchor - b.price <= 2 * t) if side == "BUY" else \
                    (b.price > anchor and b.price - anchor <= 2 * t)
        if b.state == "live" and (not behind_ok or b.size < size) and now - b.sent > CFG["MIN_REST_S"]:
            await self.backup_send("amend", inst, side, bp, size, b)

    async def backup_send(self, kind, inst, side, price, size, b):
        key = (inst, side)
        if CFG["DRY_RUN"]:
            if kind == "new":
                self.backups[key] = Order(price, size, "live", None)
            elif kind == "amend":
                b.price, b.size = price, size
            else:
                self.backups.pop(key, None)
            return
        ref = self.client.next_ref("b")
        if kind == "new":
            ok = await self.client.send("new", {"request_ref": ref, "strat_id": CFG["STRAT_ID"], "instrument": inst,
                                                "side": side, "order_type": "LIMIT", "price": str(price), "size": str(size)})
            if ok:
                self.backups[key] = Order(price, size, "pending_new", ref)
        elif kind == "amend":
            ok = await self.client.send("amend", {"request_ref": ref, "instrument": inst, "side": side,
                                                  "price": str(b.price), "new_price": str(price), "new_size": str(size)})
            if ok:
                b.state, b.sent, b.ref, b.new_price, b.size = "pending_amend", time.monotonic(), ref, price, size
        else:
            ok = await self.client.send("cancel", {"request_ref": ref, "instrument": inst, "side": side, "price": str(price)})
            if ok:
                b.state, b.sent, b.ref = "pending_cancel", time.monotonic(), ref
        if ok:
            self.brefs[ref] = key
            self.counts["b_" + kind] += 1

    async def backup_event(self, t, p):
        """Apply an event to a backup quote. True if it was the backup's alone (stop there)."""
        if t in ("accepted", "reject"):
            ref = p.get("request_ref")
            key = self.brefs.get(ref)
            if key is None:
                return False
            b = self.backups.get(key)
            if t == "accepted":
                if b and b.ref == ref:
                    if b.state == "pending_new":
                        b.state = "live"
                    elif b.state == "pending_amend" and b.new_price:
                        b.price, b.new_price, b.state = b.new_price, None, "live"
                return True
            self.brefs.pop(ref, None)
            code = p.get("reason_code")
            self.counts["brej:" + str(code)] += 1
            if b and b.ref == ref:
                if b.state == "pending_new" or code in ("NO_ORDER_AT_LEVEL", "AMEND_WOULD_MAKE_STALE_MARKETABLE",
                                                         "AMEND_PRICE_AT_OR_BEYOND_WALL"):
                    if b.state != "pending_new":
                        self.zombies.setdefault(key, {})[b.price] = time.monotonic()
                    self.backups.pop(key, None)
                else:
                    b.state, b.new_price = "live", None
            return True
        if t not in ("execution", "order_cancelled", "order_state"):
            return False
        key = (p.get("instrument"), p.get("side"))
        b = self.backups.get(key)
        if not b:
            return False
        if t == "execution":
            op = p.get("order_price")
            if op is not None and int(op) in (b.price, b.new_price):
                rem = int(p.get("remaining_size", 0))
                if rem <= 0:
                    self.backups.pop(key, None)
                else:
                    b.size = rem
            return False                        # the normal handler still books the position
        if p.get("price") is None:
            return False
        price = int(p["price"])
        prim = self.orders.get(key)
        if prim and price in (prim.price, prim.new_price):
            return False                        # it's the primary's event
        if t == "order_cancelled":
            if price in (b.price, b.new_price):
                self.backups.pop(key, None)
                self.zombies.get(key, {}).pop(price, None)
                await self.requote(key[0], force=True)
                return True
            return False
        if t == "order_state":
            old = p.get("old_price")
            if price in (b.price, b.new_price) or (old is not None and int(old) == b.price):
                st = p.get("state")
                if st in ("FILLED", "CANCELLED", "PURGED"):
                    self.backups.pop(key, None)
                else:
                    b.price, b.size, b.new_price = price, int(p["remaining_size"]), None
                    b.state = "stale" if st == "STALE" else "live"
                return True
        return False

    def track_vol(self, inst, p):
        """EWMA of |band move| over the last ~0.5 s, in ticks (first and second moments)."""
        try:
            wb = max(int(l["price"]) for l in p.get("bid_levels", []))
        except ValueError:
            return
        t_ = self.tick.get(inst)
        if not t_:
            return
        now = time.monotonic()
        dq = self.wb_hist.setdefault(inst, collections.deque(maxlen=40))
        dq.append((now, wb))
        old = None
        for ts_, v in dq:
            if now - ts_ <= 0.6:
                break
            old = v
        if old is None:
            return
        d = abs(wb - old) / t_
        m1, m2 = self.vol_ew.get(inst, (0.0, 0.0))
        a = 0.02
        self.vol_ew[inst] = ((1 - a) * m1 + a * d, (1 - a) * m2 + a * d * d)

    def still_good(self, inst, side, o, target):
        """Keep a resting quote (saves messages + queue priority) if it is still strictly
        inside the band, within TOL ticks of target, and the pair still meets the spread rule."""
        wb, wa = self.wall[inst]
        t = self.tick[inst]
        width = (wa - wb) // t
        if not (wb + t <= o.price <= wa - t):     # 1 tick from the edge = about to go stale: move it
            return False
        c_ = self.cush_used.get(inst, 1)          # v15: closer to the wall than its cushion -> move it now
        if (side == "BUY" and o.price < wb + c_ * t) or (side == "SELL" and o.price > wa - c_ * t):
            return False
        tol = 1 if width < 15 else 2
        kt_ = self.P(inst, "KEEP_TOL")      # v16b: fast names - keep a resting quote up to KEEP_TOL ticks from target
        if kt_:                             # (each move = a pending_amend gap; churn is NVDA/GOOGL/INTC's top failure)
            tol = max(tol, int(kt_))
        if abs(o.price - target) > tol * t:
            return False
        other = self.orders.get((inst, "SELL" if side == "BUY" else "BUY"))
        if other and other.state in ("live", "pending_new", "pending_amend"):
            b, a = (o.price, other.price) if side == "BUY" else (other.price, o.price)
            if (a - b) > max(self.P(inst, "SPREAD_FRAC_MAX"), self.P(inst, "SPREAD_FRAC") + 0.03) * (wa - wb):
                return False
        return True

    def size_feedback(self, e):
        """Grow a name's quote size only while the exchange says size is NOT compliant."""
        inst = e["instrument"]
        if not hasattr(self, "fail_n"):
            self.fail_n, self.last_shrink = defaultdict(float), defaultdict(float)
        if e.get("eligible") and e.get("size_compliant") is True and e.get("spread_compliant") is True:
            # 29 Oct: losses scale with $ filled and 1.5x growth overshoots the minimum by up to 50%.
            # While compliant, shrink 7% every 90 s, but never below 1.10x a size that was seen to fail.
            now = time.monotonic()
            if now - self.last_shrink[inst] > 90:
                self.last_shrink[inst] = now
                self.notional[inst] = max(CFG["MIN_NOTIONAL"], 1.10 * self.fail_n[inst], 0.93 * self.notional[inst])
            return
        if not e.get("eligible") or e.get("size_compliant") is not False:
            return
        if CFG["LOT_MULT"] > 0 and e.get("spread_compliant") is True:
            # size really is short: move this name up one round-lot class (10 -> 40 -> 100 -> 200 shares)
            if not hasattr(self, "lot_rl"):
                self.lot_rl, self.last_lotup = {}, defaultdict(float)
            b_, a_ = self.orders.get((inst, "BUY")), self.orders.get((inst, "SELL"))
            px_d0 = (self.px(inst) or 0) / PX
            want_sh = CFG["LOT_MULT"] * max(self.lot_rl.get(inst, 0), 100 if px_d0 <= 275 else (40 if px_d0 <= 1100 else 10))
            full = b_ and a_ and b_.state == "live" and a_.state == "live" and b_.size >= want_sh and a_.size >= want_sh
            if full and time.monotonic() - self.last_lotup[inst] > 20:   # not just a partial fill nibbling one side
                self.last_lotup[inst] = time.monotonic()
                px_d = (self.px(inst) or 0) / PX
                cur = max(self.lot_rl.get(inst, 0), 100 if px_d <= 275 else (40 if px_d <= 1100 else 10),
                          CFG["LOTS"].get(inst, 0))
                base = 100 if px_d <= 275 else (40 if px_d <= 1100 else 10)
                # v17e 17 Nov (Rulebook Rev 6): QTE round lots are 10/40/100 sh, and Rev 6 grace forgives up to two
                # failing seconds after a partial fill nibbles a side below one lot. The old 100 -> 200 step (67 names
                # every day) only doubled inventory; cap the buffer at 1.5 lots (150 sh) instead.
                nxt = min({1: 10, 10: 40, 40: 100}.get(cur, int(cur * 1.5)), 150)
                if nxt <= cur:
                    return
                # v17d 4 Nov: UGA ($132, cap $50k) went 100 -> 200 sh at the 14:35 open; one lot was then $26k, so the
                # cap check pulled its adding side all day (UGA 2%, MTUM 18%, NUE 30% session). Never let one lot
                # exceed 25% of the name's cap - a lot that big can't be quoted two-sided once there's any inventory.
                # Rulebook lots are 10/40/100 sh, so steps up to 100 (price-band corrections, e.g. MTUM 40 -> 100)
                # stay allowed; only the 2x step above 100 is capped.
                cap_ = self.cap_est.get(inst) or self.guess_cap(inst)
                if nxt > 100 and nxt * px_d > 0.25 * cap_:
                    if not hasattr(self, "_lotcap_log"):
                        self._lotcap_log = set()
                    if inst not in self._lotcap_log:
                        self._lotcap_log.add(inst)
                        log.info(f"LOT UP {inst} blocked: {nxt} sh = ${nxt * px_d:,.0f} > 25% of cap ${cap_:,.0f}")
                    return
                self.lot_rl[inst] = nxt
                log.info(f"LOT UP {inst}: round lot {cur} -> {nxt} shares (size not compliant at {cur * CFG['LOT_MULT']:.0f})")
            return
        # 29 Oct: size_compliant is also False whenever a side is stale/missing (it tracked spread_compliant
        # in 100 of 108 names), so sizes ratcheted to the $110k max (8,318 "size-ups" on 28 Oct). Only grow
        # when the quote pair is otherwise compliant, i.e. size really is the problem.
        if e.get("spread_compliant") is not True:
            return
        if self.notional[inst] >= CFG["MAX_NOTIONAL"]:
            return
        b, a = self.orders.get((inst, "BUY")), self.orders.get((inst, "SELL"))
        if not (b and a and b.state == "live" and a.state == "live"):
            return
        now = time.monotonic()
        if now - self.last_grow[inst] < 5:
            return
        self.last_grow[inst] = now
        self.fail_n[inst] = max(self.fail_n[inst], self.notional[inst])
        self.notional[inst] = min(CFG["MAX_NOTIONAL"], self.notional[inst] * 1.5)
        self.counts["grow"] += 1

    async def do_new(self, inst, side, price, size):
        if CFG["DRY_RUN"]:
            if self.counts["dry"] < 40:
                log.info(f"[DRY] NEW {inst} {side} {size} @ {price / PX:.2f}")
            self.counts["dry"] += 1
            self.orders[(inst, side)] = Order(price, size, "live", None)
            return
        ref = self.client.next_ref("n")
        ok = await self.client.send("new", {
            "request_ref": ref, "strat_id": CFG["STRAT_ID"], "instrument": inst, "side": side,
            "order_type": "LIMIT", "price": str(price), "size": str(size)})
        if ok:
            self.orders[(inst, side)] = Order(price, size, "pending_new", ref)
            self.refs[ref] = (inst, side)
            self.counts["new"] += 1

    async def do_amend(self, inst, side, o, price, size):
        if CFG["DRY_RUN"]:
            o.price, o.size = price, size
            return
        ref = self.client.next_ref("a")
        ok = await self.client.send("amend", {
            "request_ref": ref, "instrument": inst, "side": side, "price": str(o.price),
            "new_price": str(price), "new_size": str(size)})
        if ok:
            o.state, o.sent, o.ref, o.new_price = "pending_amend", time.monotonic(), ref, price
            o.size = size
            self.refs[ref] = (inst, side)
            self.counts["amend"] += 1

    async def do_cancel(self, inst, side, o):
        if CFG["DRY_RUN"]:
            self.orders.pop((inst, side), None)
            return
        ref = self.client.next_ref("c")
        ok = await self.client.send("cancel", {
            "request_ref": ref, "instrument": inst, "side": side, "price": str(o.price)})
        if ok:
            o.state, o.sent, o.ref = "pending_cancel", time.monotonic(), ref
            self.refs[ref] = (inst, side)

    async def stop(self, why):
        if self.stopping:
            return
        self.stopping = True
        log.warning(f"STOPPING: {why} -> cancelling OUR orders only (team shares the token with another strategy)")
        if self.client and self.client.ws and not CFG["DRY_RUN"]:

            for (inst, side), o in list(self.orders.items()) + list(self.backups.items()):
                await self.client.send("cancel", {"request_ref": self.client.next_ref("c"), "instrument": inst,
                                                  "side": side, "price": str(o.price)}, force=True)
            self.save_own_orders(clear=True)
            await asyncio.sleep(1.0)
        try:
            if self.client and self.client.ws:
                await self.client.ws.close()
        except Exception:
            pass

    # ---------------- inbound ----------------
    async def on_msg(self, t, p, raw):
        self.counts["msg:" + t] += 1
        if t == "resume_ack":
            log.info(f"Snapshot: {p.get('snapshot_count', 0)} team orders resting")
            return
        if t == "order_snapshot":
            # v15: cancel only OUR leftovers (strat_id), never other team strategies' orders
            if p.get("strat_id") == CFG["STRAT_ID"] and not CFG["DRY_RUN"]:
                await self.client.send("cancel", {"request_ref": self.client.next_ref("c"), "instrument": p["instrument"],
                                                  "side": p["side"], "price": str(p["price"])}, force=True)
                self.counts["leftover_cancel"] += 1
            return
        if t in ("execution", "order_state", "order_cancelled") and p.get("strat_id") not in (None, "", CFG["STRAT_ID"]):
            if t == "execution":       # another team strategy's fill: book the team position, nothing else
                q_ = int(p["fill_size"])
                self.pos[p["instrument"]] += q_ if p["side"] == "BUY" else -q_
            return
        if await self.backup_event(t, p):
            return
        if t == "session_ack":
            log.info(f"Connected: team {p.get('team')} session {p.get('session_id')} "
                     f"{'(DRY RUN - no orders)' if CFG['DRY_RUN'] else '(LIVE)'}")
            if not CFG["DRY_RUN"]:

                try:
                    import json as _j
                    left = _j.load(open("own_orders.json"))
                except Exception:
                    left = []
                for inst_, side_, price_ in left:
                    await self.client.send("cancel", {"request_ref": self.client.next_ref("c"), "instrument": inst_,
                                                      "side": side_, "price": str(price_)}, force=True)
                log.info(f"Startup: cancelled {len(left)} of our leftover orders (no mass cancel)")
                # v15: plus an exchange snapshot of the team's resting orders -> cancel ours (strat_id) only
                await self.client.send("resume", {"last_report_seq": "0"}, force=True)
            self.orders.clear()
            self.backups.clear()
        elif t == "calendar":
            self.sessions = [(int(x["open_time"]), int(x["close_time"])) for x in p.get("sessions", [])]
        elif t == "session_reject":
            log.error(f"Session rejected: {p}")
            await self.stop("session rejected")
        elif t == "instruments":
            for i in p.get("instruments", []):
                if i.get("kind") == "EQUITY" and i.get("tradable") and i.get("status") == "INSTRUMENT_TRADING":
                    self.tick[i["instrument"]] = int(i["tick_size"])
                    self.lot[i["instrument"]] = int(i.get("lot_size", 1))
            names = list(self.tick) if CFG["NAMES"].upper() == "ALL" else \
                [n.strip() for n in CFG["NAMES"].split(",") if n.strip() in self.tick]
            self.names = names
            log.info(f"Quoting {len(names)} names: {', '.join(names[:20])}{' ...' if len(names) > 20 else ''}")
            await self.client.subscribe(names)
            await self.client.account_query()
            self.ready = True
        elif t == "session_state":
            was = self.market_open
            self.market_open = p.get("state") == "OPEN"
            if self.market_open != was or self.counts["msg:session_state"] == 1:
                log.info(f"Market {p.get('state')} ({p.get('session_date')})")
            if not self.market_open:
                self.orders.clear()
                self.backups.clear()
        elif t == "book":
            self.last_book_mono = time.monotonic()
            inst = p["instrument"]
            self.track_vol(inst, p)
            bids = [int(l["price"]) for l in p.get("bid_levels", [])]
            asks = [int(l["price"]) for l in p.get("ask_levels", [])]
            if bids and asks:
                self.wall[inst] = (max(bids), min(asks))
                self.market_open = True if p.get("condition") == "LIVE" or self.market_open else False
                o_b, o_a = self.orders.get((inst, "BUY")), self.orders.get((inst, "SELL"))
                wb, wa = self.wall[inst]
                tk = self.tick.get(inst, 0)
                if CFG["STALE_NEW"]:                       # v15: infer staleness from the book (rule 2006)
                    for o_ in (o_b, o_a):
                        if o_ and o_.state == "live" and (o_.price <= wb or o_.price >= wa):
                            o_.state = "stale"
                for s_ in SIDES:
                    b_ = self.backups.get((inst, s_))
                    if b_ and b_.state == "live" and (b_.price <= wb or b_.price >= wa):
                        self.zombies.setdefault((inst, s_), {})[b_.price] = time.monotonic()
                        self.backups.pop((inst, s_), None)
                stale = (o_b and o_b.price <= wb + tk) or (o_a and o_a.price >= wa - tk)
                # 30 Oct: fast names (experiment groups *_fast) go stale because the band jumps past us between
                # throttled requotes -> re-centre on every wall change for them.
                moved = self.exp_assign.get(inst, "").endswith("_fast") and getattr(self, "_last_wall", {}).get(inst) != (wb, wa)
                if not hasattr(self, "_last_wall"):
                    self._last_wall = {}
                self._last_wall[inst] = (wb, wa)
                await self.requote(inst, force=bool(stale))   # 30 Oct 14:13: re-centre-on-every-move made fast names WORSE (INTC/SPY ~1%) -> off
            else:
                self.wall.pop(inst, None)
        elif t == "mark":
            self.mark[p["instrument"]] = int(p["value"])
        elif t == "accepted":
            key = self.refs.get(p.get("request_ref"))
            o = self.orders.get(key) if key else None
            if o and o.ref == p.get("request_ref"):
                if o.state == "pending_new":
                    o.state = "live"
                elif o.state == "pending_amend" and o.new_price:
                    o.price, o.new_price, o.state = o.new_price, None, "live"
        elif t == "reject":
            await self.on_reject(p)
        elif t == "execution":
            inst, side = p["instrument"], p["side"]
            q = int(p["fill_size"])
            self.pos[inst] += q if side == "BUY" else -q
            if p.get("liquidity") == "MAKER":
                if not hasattr(self, "fill_times"):
                    self.fill_times = defaultdict(lambda: deque(maxlen=400))
                self.fill_times[inst].append(time.monotonic())
            if p.get("liquidity") == "TAKER" and inst in CFG["HEDGE_ETFS"]:
                self.hedge_pos[inst] += q if side == "BUY" else -q
            o = self.orders.get((inst, side))
            op = p.get("order_price")
            if o and (op is None or int(op) in (o.price, o.new_price)):
                rem = int(p.get("remaining_size", 0))
                if rem <= 0:
                    self.orders.pop((inst, side), None)
                else:
                    o.size = rem
            self.counts["fills"] += 1
            try:
                w = self.wall.get(inst)
                mid = (w[0] + w[1]) / 2 / PX if w else ""
                self.fill_buf.append(f"{time.time():.3f},{inst},{side},{q},{int(p['fill_price']) / PX},"
                                     f"{mid},{p.get('fill_kind')},{p.get('liquidity')},{self.pos[inst]}\n")
            except Exception:
                pass
            if os.environ.get("LOG_FILLS", "0") == "1":
                log.info(f"FILL {inst} {side} {q} @ {int(p['fill_price']) / PX:.2f} "
                         f"({p.get('fill_kind')}/{p.get('liquidity')}) pos={self.pos[inst]}")
            await self.requote(inst, force=True)
        elif t == "order_state":
            await self.on_order_state(p)
        elif t == "order_cancelled":
            key = (p["instrument"], p["side"])
            o = self.orders.get(key)
            if p.get("price") is not None and int(p["price"]) in self.zombies.get(key, {}) and \
                    not (o and int(p["price"]) in (o.price, o.new_price)):
                self.zombies[key].pop(int(p["price"]), None)    # v15: a replaced stale order was purged - fine
                return
            if o and (p.get("price") is None or int(p["price"]) == o.price or o.state == "pending_cancel"):
                self.orders.pop(key, None)
            rc = p.get("reason_code")
            self.counts["cxl:" + str(rc)] += 1
            if rc == "SELF_TRADE" or self.counts["cxl:" + str(rc)] <= 3:
                log.info(f"Cancelled {key} reason {rc}")
            await self.requote(key[0], force=True)
        elif t in ("account_state", "account_summary"):
            s = p.get("summary", p)
            if "positions" in p:
                for pv in p["positions"]:
                    self.pos[pv["instrument"]] = int(pv["quantity"])
            self.pnl = int(s.get("daily_pnl", 0)) / PX
            for l in s.get("limits", []):
                if l.get("kind") == "LIMIT_INSTRUMENT" and l.get("scope") and int(l.get("cap", 0) or 0) > 0:
                    c_ = int(l["cap"]) / PX              # v15: the exchange's own Ci for this name (exact)
                    if self.cap_est.get(l["scope"]) != c_:
                        self.counts["cap_exact"] += 1
                    self.cap_est[l["scope"]] = c_
                if l["kind"] == "LIMIT_NET":
                    self.ex_net = int(l["used"]) / PX
                elif l["kind"] == "LIMIT_GROSS":
                    self.ex_gross = int(l["used"]) / PX
            if s.get("in_cure"):
                log.warning("BOOK IN CURE - only risk-reducing orders allowed")
            if self.pnl < -CFG["LOSS_STOP"]:
                await self.stop(f"daily P&L {self.pnl:,.0f} below -{CFG['LOSS_STOP']:,.0f}")
        elif t == "obligation_state":
            for e in p.get("entries", []):
                self.obligation[e["instrument"]] = e
                self.size_feedback(e)
        elif t == "risk_notice":
            log.warning(f"RISK NOTICE: {p}")
            for l in p.get("breached_limits", []):
                if l.get("kind") == "LIMIT_INSTRUMENT" and l.get("scope"):
                    inst = l["scope"]
                    cap = int(l["cap"]) / PX
                    self.cap_est[inst] = cap
                    # cure it ourselves straight away (the whole book is reducing-only until it's cured)
                    if p.get("kind") == "CURE_WINDOW_OPENED" and inst in self.wall and not CFG["DRY_RUN"]:
                        q = self.pos[inst]
                        px_ = self.px(inst)
                        excess = abs(q) * px_ / PX - 0.45 * cap
                        if q and excess > 0:
                            side = "SELL" if q > 0 else "BUY"
                            wb, wa = self.wall[inst]
                            price = wb if side == "SELL" else wa
                            shares = min(abs(q), int(excess * PX / px_) + self.lot.get(inst, 1))
                            await self.client.send("new", {
                                "request_ref": self.client.next_ref("cure"), "strat_id": CFG["STRAT_ID"],
                                "instrument": inst, "side": side, "order_type": "LIMIT",
                                "price": str(price), "size": str(shares)}, force=True)
                            log.warning(f"CURE TRADE {side} {shares} {inst} @ {price / PX:.2f}")

    async def on_reject(self, p):
        ref = p.get("request_ref")
        code = p.get("reason_code")
        key = self.refs.pop(ref, None)
        self.counts["rej:" + str(code)] += 1
        if self.counts["rej:" + str(code)] <= 5:
            log.warning(f"REJECT {key} {p.get('request_type')} {code} {p.get('reason_detail', '')}")
        if key is None:
            return
        inst, side = key
        o = self.orders.get(key)
        if code == "RISK_LIMIT_BREACH" and o and o.state == "pending_new":
            # inventory + this order exceeded a limit: for a single name that bounds its cap Ci from above
            p_ = self.px(inst) or o.price
            bound = abs(self.pos[inst]) * p_ / PX + o.size * o.price / PX
            net, _ = self.book_net_gross()
            if abs(net) < 0.8 * CFG["NET_PULL"] and bound < self.cap_est.get(inst, 1e12):
                self.cap_est[inst] = max(50_000, bound)
                log.info(f"{inst}: per-name cap is at most ${bound:,.0f} - tightening limits")
        if code in ("SIZE_OUT_OF_RANGE", "RISK_LIMIT_BREACH", "INVALID_SIZE"):
            self.notional[inst] = max(CFG["MIN_NOTIONAL"], self.notional[inst] * 0.6)
        if code in ("STRATEGY_NOT_REGISTERED", "OUTSIDE_DECLARED_SCOPE", "NOT_AUTHENTICATED",
                    "TEAM_DISABLED", "NO_MARKET_ACCESS"):
            await self.stop(f"fatal reject {code}")
            return
        if o and o.ref == ref:
            if o.state == "pending_new":
                self.orders.pop(key, None)
            elif o.state in ("pending_amend", "pending_cancel"):
                if code == "NO_ORDER_AT_LEVEL":
                    self.orders.pop(key, None)
                elif code in ("AMEND_WOULD_MAKE_STALE_MARKETABLE", "AMEND_PRICE_AT_OR_BEYOND_WALL") \
                        and o.state == "pending_amend" and CFG["STALE_NEW"]:
                    o.state, o.new_price = "stale", None      # v15: replace with a fresh order at once
                    await self.requote(inst, force=True)
                elif code in ("AMEND_WOULD_MAKE_STALE_MARKETABLE", "AMEND_PRICE_AT_OR_BEYOND_WALL") \
                        and o.state == "pending_amend":
                    # can't amend this one: cancel it; a fresh order goes in once the cancel lands
                    o.state, o.new_price = "live", None
                    o.sent = 0
                    await self.do_cancel(inst, side, o)
                else:
                    o.state = "live"
                    o.new_price = None

    async def on_order_state(self, p):
        if p.get("strat_id") not in (None, CFG["STRAT_ID"]):
            return
        key = (p["instrument"], p["side"])
        st = p.get("state")
        price = int(p["price"])
        if st in ("STALE", "PURGED"):
            self.stale_cnt[(key[0], st)] += 1
        o = self.orders.get(key)
        zp = self.zombies.get(key, {})
        if price in zp and not (o and price in (o.price, o.new_price)):
            if st in ("FILLED", "CANCELLED", "PURGED"):
                zp.pop(price, None)
            return                                   # v15: our replaced stale order, not the live one
        if st in ("FILLED", "CANCELLED", "PURGED"):
            if o and (o.price == price or o.new_price == price):
                self.orders.pop(key, None)
                if st == "PURGED":
                    await self.requote(key[0], force=True)
            return
        if o is None:
            # an order we don't know about (e.g. after reconnect): adopt it
            o = self.orders[key] = Order(price, int(p["remaining_size"]), "live", None)
        o.price = price
        o.size = int(p["remaining_size"])
        o.new_price = None
        o.state = "stale" if st == "STALE" else "live"

    async def _supervise(self, fn):
        """Keep a background loop alive: if it crashes (e.g. sending on a socket that just dropped),
        log it and restart it. On 26 Oct a dropped connection killed the status loop at 18:25."""
        while not self.stopping:
            try:
                await fn()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning(f"{fn.__name__} error: {e!r} - restarting it")
                await asyncio.sleep(1)

    def guess_cap(self, inst):
        """Guessed per-name cap when the exchange hasn't told us: 10x the LARGEST quote notional seen, not the
        current one. 29 Oct: shrinking sizes towards the presence minimum also shrank the guessed caps, so names
        like WFC ($129k long, guess fell to $169k) were pulled and trimmed for no reason."""
        if not hasattr(self, "max_notional"):
            self.max_notional = defaultdict(float)
        self.max_notional[inst] = max(self.max_notional[inst], self.notional[inst], CFG["QUOTE_NOTIONAL"])   # >= 10x the 25k start size, as on 28-29 Oct
        return min(750_000, max(50_000, 10 * self.max_notional[inst]))

    def close_phase(self):
        """0 normally; ramps 0 -> 1 from FLAT_START_MIN to FLAT_FULL_MIN minutes before the session close.
        27 Oct: the last 5 min cost ~$7k and we carried +$1.2M net / $9.1M gross overnight."""
        now_ms = time.time() * 1000
        for o, c in self.sessions:
            if o <= now_ms <= c:
                left = (c - now_ms) / 60000.0
                st, fu = CFG["FLAT_START_MIN"], CFG["FLAT_FULL_MIN"]
                if left >= st:
                    return 0.0
                fz = min(1.0, (st - left) / max(1e-9, st - fu))
                if not getattr(self, "_flat_logged", False):
                    self._flat_logged = True
                    log.info(f"CLOSE FLATTEN: {left:.1f} min to close - skewing to reduce inventory and net")
                return fz
        self._flat_logged = False
        return 0.0

    def P(self, inst, key):
        """Parameter for this name: experiment-group override if any, else the global config."""
        g = self.exp_assign.get(inst)
        if g is not None:
            v = self.exp_params.get(g, {}).get(key)
            if v is not None:
                return v
        return CFG[key]

    def load_experiment(self):
        try:
            mt = os.path.getmtime("experiment.json")
        except OSError:
            if self.exp_mtime is not None:
                self.exp_assign, self.exp_params, self.exp_mtime = {}, {}, None
                log.warning("EXPERIMENT: experiment.json removed - all names back on global config")
            return
        if mt == self.exp_mtime:
            return
        try:
            import json as _j
            e = _j.load(open("experiment.json"))
            self.exp_assign = e.get("assign", {})
            self.exp_params = e.get("groups", {})
            self.exp_mtime = mt
            with open("exp_history.jsonl", "a") as f:
                f.write(_j.dumps({"loaded_at": time.time(), **e}) + "\n")
            counts = {g: sum(1 for v in self.exp_assign.values() if v == g) for g in self.exp_params}
            log.warning(f"EXPERIMENT {e.get('name')}: {counts} params {self.exp_params}")
            for i in self.names:
                self.last_quote[i] = 0.0
        except Exception as ex:
            log.warning(f"EXPERIMENT load failed: {ex!r}")

    # ---------------- remote control via control.txt ----------------
    def capped_px(self, inst, side, aggressive_px):
        """v17 (2 Nov): 1,113 trims vs 1,135 SELF_TRADE cancels - a marketable order crosses our OWN opposite
        quote first and STP cancels it (pending_new gap). Cap the limit 1 tick inside our own opposite quote so it can
        only fill against other makers. Returns None if there is no room (our quotes 1 tick apart)."""
        t = self.tick.get(inst, 0)
        opp = self.orders.get((inst, "BUY" if side == "SELL" else "SELL"))
        bk = self.backups.get((inst, "BUY" if side == "SELL" else "SELL"))
        lvls = [o.price for o in (opp, bk) if o and o.state in ("live", "pending_amend", "pending_new")]
        if not lvls or not t:
            return aggressive_px
        if side == "SELL":                       # a SELL crosses our bids: stay above the highest one
            px = max(aggressive_px, max(lvls) + t)
            mine = self.orders.get((inst, "SELL"))
            if mine and mine.state == "live" and px >= mine.price:
                return None
        else:                                    # a BUY crosses our asks: stay below the lowest one
            px = min(aggressive_px, min(lvls) - t)
            mine = self.orders.get((inst, "BUY"))
            if mine and mine.state == "live" and px <= mine.price:
                return None
        return px

    async def cancel_later(self, inst, side, price, delay):
        """v17: a capped trim/hedge may rest inside the spread; cancel whatever is left of it after `delay` s
        (never our own quote's level: capped_px keeps it strictly between our bid and ask)."""
        await asyncio.sleep(delay)
        for o in (self.orders.get((inst, "BUY")), self.orders.get((inst, "SELL")),
                  self.backups.get((inst, "BUY")), self.backups.get((inst, "SELL"))):
            if o and price in (o.price, o.new_price):
                return
        try:
            await self.client.send("cancel", {"request_ref": self.client.next_ref("tc"), "instrument": inst,
                                              "side": side, "price": str(price)})
        except Exception as e_:
            log.info(f"cancel_later {inst} failed: {e_}")

    async def trim_near_cap(self):
        """29 Oct: names holding inventory above ~70% of their cap have their adding side pulled, so they show
        one side only and score 0% presence (MTUM, NUE, SKYD, UGA). Cross the spread to bring them back to 50%
        of the cap, at most once every 30 s per name."""
        if not (self.ready and self.market_open) or CFG["DRY_RUN"]:
            return
        now = time.monotonic()
        if not hasattr(self, "last_trim"):
            self.last_trim = defaultdict(float)
        for inst in self.names:
            if inst in CFG["SKIP_NAMES"] and not CFG["UNWIND_SKIP"]:
                continue
            if inst in CFG["SKIP_NAMES"]:

                # them any more, so unwind it with small marketable clips (<= $75k every 30 s) down to ~$10k.
                q_ = self.pos[inst]; p_ = self.px(inst)
                if not (q_ and p_ and inst in self.wall) or now - self.last_trim[inst] < 30:
                    continue
                tot_ = abs(q_) * p_ / PX
                if tot_ <= 20_000:
                    continue
                side_ = "SELL" if q_ > 0 else "BUY"
                wb_, wa_ = self.wall[inst]
                sh_ = min(abs(q_), max(self.lot.get(inst, 1), int(min(tot_ - 10_000, 75_000) * PX / p_)))
                self.last_trim[inst] = now
                ok_ = await self.client.send("new", {
                    "request_ref": self.client.next_ref("trim"), "strat_id": CFG["STRAT_ID"],
                    "instrument": inst, "side": side_, "order_type": "LIMIT",
                    "price": str(wb_ if side_ == "SELL" else wa_), "size": str(sh_)})
                log.info(f"UNWIND {side_} {sh_} {inst} (handed-over name, inv ${tot_:,.0f})" if ok_ else f"UNWIND throttled {inst}")
                continue
            known = inst in self.cap_est
            cap = self.cap_est.get(inst) or self.guess_cap(inst)
            q = self.pos[inst]
            px_ = self.px(inst)
            if not (cap and q and px_ and inst in self.wall):
                continue
            tot = abs(q) * px_ / PX
            # 30 Oct: names in the pull zone (>= ~75% of cap) sit one-sided -> trim them every 20 s, others every 90 s
            # v17g 18 Nov: BLK (1 lot = 100 sh = $118k vs cap $201k) had its ask pulled at -$53k (0.85 cap - 1 lot) but trims
            # only started at 50% of cap -> one-sided ~16:50-19:00, 41% presence. Trim names in that zone back to two-sided.
            ou_ = getattr(self, "one_usd_m", {}).get(inst, 0.0)
            pa_ = 0.85 * cap - ou_ if (cap and ou_ > 0.10 * cap) else None
            if now - self.last_trim[inst] < (20 if (self.close_phase() > 0 or tot > CFG["TRIM_START"] * cap
                                                    or (pa_ is not None and tot > pa_ - 1_000)) else 90):
                continue
            # pulls start at 0.70 (known cap) / 0.80 (guessed) incl. the min-size margin -> trim a bit earlier
            fzc = self.close_phase()
            if fzc > 0:          # 29 Oct 19:34: 1-lot quotes can't unwind $10M gross in 30 min -> actively trim into the close
                # v18 19 Nov: closes at $3.5-3.6M gross carried a -$26-50k opening gap (17/18 Nov) -> floor configurable
                if tot <= CFG["CLOSE_TRIM_MIN"] or inst in CFG["HEDGE_ETFS"]:   # 30 Oct 19:36: below ~$60k/name the spread paid exceeds the overnight risk saved   # never trim the hedge ETFs we are buying/selling to fix net
                    continue
                big = True
                excess = tot - CFG["CLOSE_TRIM_FLOOR"]
            else:
                big = False   # 30 Oct 17:25: the >$300k trims crossed $42M/hr for -$7k/hr; near-cap names now unwind passively (5x at mid)
                excess = tot - 200_000
                pass  # (was: no daytime size trims) 29 Oct 19:00: with 1-lot quotes positions build slowly; crossing the spread to trim >$225k cost ~$5.7k/hr (taker -2.2bp). Cap-based trims only.
            lu = getattr(self, "lot_usd", {}).get(inst, 0)
            if not big:
                # v16a 2 Nov: start crossing at TRIM_START (0.55) of cap, back down to TRIM_TARGET (0.40); was 0.80 -> 0.50,
                # which left GOOGL/NVDA/INTC one-sided at 77-92% of cap and TSLA at the cap (RISK_LIMIT_BREACH).
                ts_, tt_ = (CFG["TRIM_START"], CFG["TRIM_TARGET"])
                if inst in CFG["HEDGE_ETFS"]:
                    # v17: ETFs trim early only in the direction the net hedge wants (SPY sat at its cap on 2 Nov)
                    net_, _g = self.book_net_gross()
                    if not ((q > 0 and net_ > 0) or (q < 0 and net_ < 0)):
                        ts_, tt_ = 0.80, 0.50
                if cap and lu > 0.10 * cap:
                    # v17: small caps (UGA: 1 lot = 27% of a $50k cap) - start early enough that 2 lots can't breach
                    ts_ = min(ts_, max(0.30, 0.85 - 2 * lu / cap)); tt_ = min(tt_, max(0.15, ts_ - 0.15))
                if pa_ is not None and pa_ > 0:
                    ts_ = min(ts_, max(0.05, (pa_ - 1_000) / cap))
                    tt_ = min(tt_, max(0.0, (pa_ - 0.25 * ou_) / cap))
                if tot <= ts_ * cap and tot + lu <= 0.88 * cap:
                    continue
                excess = min(tot - tt_ * cap, 150_000)   # <= $150k per clip every 20 s (the wall is thin)
                if excess < (5_000 if (pa_ is not None and tot > pa_ - 1_000) else max(5_000, 0.5 * lu)):   # v16b: no 1-share trims (v17g: except to get back to two-sided)
                    continue
            side = "SELL" if q > 0 else "BUY"
            wb, wa = self.wall[inst]
            price = wb if side == "SELL" else wa
            if tot > 0.74 * cap:
                # 30 Oct 14:53: AVGO reached 85% of cap; trims at the touch only took the wall's top few shares.
                # Near the cap, reach 3 ticks into the wall (a breach puts the whole book in reducing-only).
                tk_ = self.tick.get(inst, 0)
                price = price - 3 * tk_ if side == "SELL" else price + 3 * tk_
            shares = min(abs(q), max(self.lot.get(inst, 1), int(excess * PX / px_)))
            crossing = tot > CFG["TRIM_CROSS"] * cap or fzc >= 0.999   # cap-breach risk / last FLAT_FULL_MIN minutes
            if not crossing:
                cp_ = self.capped_px(inst, side, price)
                if cp_ is None:
                    self.counts["trim_noroom"] += 1
                    continue
                price = cp_
            self.last_trim[inst] = now
            ok = await self.client.send("new", {
                "request_ref": self.client.next_ref("trim"), "strat_id": CFG["STRAT_ID"],
                "instrument": inst, "side": side, "order_type": "LIMIT",
                "price": str(price), "size": str(shares)})
            if ok and not crossing:
                asyncio.create_task(self.cancel_later(inst, side, price, CFG["TRIM_CANCEL_S"]))
            log.info(f"TRIM{'' if crossing else '(capped)'} {side} {shares} {inst} @ {price / PX:.2f} (inv ${tot:,.0f} vs cap ${cap:,.0f})" if ok else f"TRIM throttled {inst}")

    async def presence_estimator(self):
        """29 Oct 15:21: the exchange stopped publishing obligation_state for everyone. Estimate presence from our
        own order state once a second (both sides live, strictly inside the band, spread <= 90% of the band;
        size is assumed compliant) and write presence_est.csv every 60 s."""
        q, e = defaultdict(int), defaultdict(int)
        last_write = time.monotonic()
        while not self.stopping:
            await asyncio.sleep(1)
            now_ms = time.time() * 1000
            if not (self.ready and self.market_open) or any(o_ <= now_ms < o_ + 300_000 for o_, c_ in self.sessions):
                continue
            for inst in self.names:
                w = self.wall.get(inst)
                if not w:
                    continue
                wb, wa = w
                e[inst] += 1
                b, a = self.orders.get((inst, "BUY")), self.orders.get((inst, "SELL"))
                if not (b and b.state == "live") and self.backups.get((inst, "BUY")):
                    b = self.backups[(inst, "BUY")]
                if not (a and a.state == "live") and self.backups.get((inst, "SELL")):
                    a = self.backups[(inst, "SELL")]
                if (b and a and b.state == "live" and a.state == "live" and wb < b.price < a.price < wa
                        and (a.price - b.price) <= 0.9 * (wa - wb)):
                    q[inst] += 1
                else:   # 30 Oct: why not? (per name, reset with q/e)
                    if not hasattr(self, "why"):
                        self.why = defaultdict(lambda: defaultdict(int))
                    w_ = self.why[inst]
                    if not b or not a:
                        w_["no_order_" + ("bid" if not b else "ask")] += 1
                    elif b.state != "live" or a.state != "live":
                        w_["state_" + (b.state if b.state != "live" else a.state)] += 1
                    elif not (wb < b.price and a.price < wa):
                        w_["at_or_outside_band"] += 1
                    elif (a.price - b.price) > 0.9 * (wa - wb):
                        w_["spread_wide"] += 1
                    else:
                        w_["other"] += 1
            if time.monotonic() - last_write > 60:
                last_write = time.monotonic()
                est = {i: q[i] / e[i] for i in e if e[i]}
                self.pres_est = est
                try:
                    new = not os.path.exists("presence_est.csv")
                    with open("presence_est.csv", "a") as fh:
                        if new:
                            fh.write("ts,inst,qual_s,elig_s\n")
                        t_ = int(time.time())
                        for i in e:
                            fh.write(f"{t_},{i},{q[i]},{e[i]}\n")
                except Exception:
                    pass
                if getattr(self, "why", None):
                    tot_w = defaultdict(int)
                    for i_, d_ in self.why.items():
                        for k_, v_ in d_.items():
                            tot_w[k_] += v_
                    log.info("PRESENCE WHY (name-seconds failing, since start): " + ", ".join(f"{k} {v}" for k, v in sorted(tot_w.items(), key=lambda kv: -kv[1])))
                    for i_ in ("AVGO", "NVDA", "INTC", "GOOGL", "MDLZ"):
                        if i_ in self.why:
                            log.info(f"PRESENCE WHY {i_}: " + ", ".join(f"{k} {v}" for k, v in sorted(self.why[i_].items(), key=lambda kv: -kv[1])))
                if est:
                    vals = sorted(est.items(), key=lambda kv: kv[1])
                    log.info(f"PRESENCE EST (own quotes, since start): avg {sum(est.values()) / len(est):.1%}, "
                             f">=85%: {sum(v >= 0.85 for v in est.values())}/{len(est)}, <50%: {sum(v < 0.5 for v in est.values())}; "
                             f"lowest " + ", ".join(f"{k} {v:.0%}" for k, v in vals[:6]))

    def save_own_orders(self, clear=False):
        try:
            import json as _j
            data = [] if clear else [[i, sd, o.price] for (i, sd), o in list(self.orders.items()) + list(self.backups.items())]
            with open("own_orders.tmp", "w") as fh:
                _j.dump(data, fh)
            os.replace("own_orders.tmp", "own_orders.json")
        except Exception:
            pass

    async def control_loop(self):
        """Write 'stop' or 'restart' into control.txt (same folder) to control the bot without the terminal.
        restart = Mass Cancel, exit with code 3; run.ps1 then relaunches with the latest mm_bot.py."""
        while not self.stopping:
            await asyncio.sleep(2)
            self.load_experiment()
            if not self.stopping:
                self.save_own_orders()
            try:
                await self.trim_near_cap()
            except Exception as ex:
                log.warning(f"trim error {ex!r}")
            try:
                cmd = open("control.txt").read().strip().lower()
            except Exception:
                continue
            if cmd in ("stop", "restart"):
                try:
                    open("control.txt", "w").write("")
                except Exception:
                    pass
                self.exit_code = 3 if cmd == "restart" else 0
                await self.stop(f"control.txt: {cmd}")

    # ---------------- net hedge ----------------
    async def hedge_loop(self):
        """When book net exposure passes NET_SOFT, take liquidity in broad/sector ETFs to pull it back.
        Reduces |net| (the binding limit); adds some gross. Uses marketable limits at the wall."""
        while not self.stopping:
            await asyncio.sleep(1)
            if not (CFG["HEDGE"] and self.ready and self.market_open) or CFG["DRY_RUN"]:
                continue
            if time.monotonic() - self.last_hedge < CFG["HEDGE_EVERY_S"]:
                continue
            net, gross = self.book_net_gross()
            fz = self.close_phase()
            H_T = CFG["HEDGE_TARGET"] * (1 - 0.95 * fz)       # 30 Oct: flatter close (29 Oct ended -$1.2M net)
            H_TR = CFG["HEDGE_TRIGGER"] * (1 - 0.9 * fz)
            H_A = CFG["HEDGE_AGGR"] * (1 - 0.85 * fz)
            if abs(net) < 0.5 * H_T and any(self.hedge_pos.values()):
                # risk is back to normal: let hedge targets decay so the ETFs return to ordinary market making
                if time.monotonic() - self.last_decay > 60:
                    self.last_decay = time.monotonic()
                    for k in list(self.hedge_pos):
                        self.hedge_pos[k] = int(self.hedge_pos[k] * 0.85)
            if abs(net) < H_TR:
                continue
            passive = abs(net) < H_A
            side = "BUY" if net < 0 else "SELL"
            if passive:
                # don't pile up targets faster than they fill: unfilled hedge (target - position, in the hedge
                # direction) must stay below what is actually needed to bring net back to HEDGE_TARGET
                sgn = 1 if side == "BUY" else -1
                pending = sum(max(0, sgn * (self.hedge_pos[e] - self.pos[e])) * (self.px(e) or 0) / PX
                              for e in CFG["HEDGE_ETFS"] if e in self.hedge_pos)
                if pending >= abs(net) - H_T:
                    continue
            best = None
            etfs = CFG["HEDGE_ETFS"]
            cands = []
            for i in range(len(etfs)):
                etf = etfs[(self.hedge_rr + i) % len(etfs)]
                if etf not in self.wall or etf not in self.tick:
                    continue
                p = self.px(etf)
                # v17: room from the TOTAL ETF position (market-making inventory too). 2 Nov: room from hedge_pos
                # only -> hedges kept hitting ETFs already at their caps (RISK_LIMIT_BREACH, net stuck at -$2M).
                tot_ = self.pos[etf] * p / PX
                cur = max(tot_, self.hedge_pos[etf] * p / PX) if side == "BUY" else min(tot_, self.hedge_pos[etf] * p / PX)
                cap = self.cap_est.get(etf) or min(750_000, max(50_000, 6 * self.notional[etf]))
                # v18 19 Nov: 16:50-17:05 net sat at +3.2-3.5M with hedge clips shrunk to 30-150 SPY (room at 0.5 x cap) -> configurable
                room = min(CFG["HEDGE_MAX_PER_ETF"], CFG["HEDGE_ROOM_FRAC"] * cap) - (cur if side == "BUY" else -cur)
                if room > 20_000:
                    # v17: unwind first - prefer ETFs where this trade REDUCES the position (net flipped sign)
                    cands.append((0 if (tot_ < 0 if side == "BUY" else tot_ > 0) else 1, i, etf, room))
            if cands:
                cands.sort()
                _, i, etf, room = cands[0]
                best = (etf, room)
                self.hedge_rr = (self.hedge_rr + i + 1) % len(etfs)
            if not best:
                continue
            etf, room = best
            wb, wa = self.wall[etf]
            px = wa if side == "BUY" else wb
            clip = min(CFG["HEDGE_CLIP"], room, abs(net) - H_T)
            shares = int(clip * PX / px)
            if shares <= 0:
                continue
            self.last_hedge = time.monotonic()
            if passive:
                # passive hedge: raise the ETF's target position; its quotes then skew to buy/sell it at our
                # own bid/offer (earning spread, no self-trade against our ETF quotes - 148 on 26 Oct)
                self.hedge_pos[etf] += shares if side == "BUY" else -shares
                log.info(f"HEDGE TARGET {side} {shares} {etf} -> target {self.hedge_pos[etf]} (net ${net:,.0f})")
                await self.requote(etf, force=True)
                continue
            crossing = abs(net) > CFG["HEDGE_CROSS"] or fz >= 0.999
            if not crossing:
                cp_ = self.capped_px(etf, side, px)        # v17: don't self-trade-cancel our own ETF quote
                if cp_ is None:
                    continue
                px = cp_
            ok = await self.client.send("new", {
                "request_ref": self.client.next_ref("h"), "strat_id": CFG["STRAT_ID"], "instrument": etf,
                "side": side, "order_type": "LIMIT", "price": str(px), "size": str(shares)})
            if ok and not crossing:
                asyncio.create_task(self.cancel_later(etf, side, px, CFG["TRIM_CANCEL_S"]))
            log.info(f"HEDGE{'' if crossing else '(capped)'} {side} {shares} {etf} @ {px / PX:.2f} (net ${net:,.0f})" if ok else "HEDGE throttled")

    # ---------------- status ----------------
    async def feed_watchdog(self):
        """27 Oct: connections made before the open received NO market data after 13:30 (16 min lost).
        If the market should be open and no book has arrived for 30 s, resubscribe; after 60 s, reconnect."""
        while not self.stopping:
            await asyncio.sleep(5)
            now_ms = time.time() * 1000
            in_session = any(o + 20_000 <= now_ms <= c for o, c in self.sessions)
            if not (in_session and self.ready and self.client):
                continue
            quiet = time.monotonic() - self.last_book_mono
            if quiet > 60:
                log.warning(f"No market data for {quiet:.0f}s during the session - reconnecting")
                self.last_book_mono = time.monotonic()
                try:
                    await self.client.ws.close()
                except Exception:
                    pass
            elif quiet > 30:
                log.warning(f"No market data for {quiet:.0f}s during the session - resubscribing")
                await self.client.subscribe(self.names)

    async def status_loop(self):
        while not self.stopping:
            await asyncio.sleep(15)
            net, gross = self.book_net_gross()
            live = sum(1 for o in self.orders.values() if o.state in ("live", "pending_new", "pending_amend"))
            ob = [e for e in self.obligation.values() if int(e.get("session_eligible_seconds", 0)) > 0]
            pres = [int(e["session_qualifying_seconds"]) / int(e["session_eligible_seconds"]) for e in ob]
            low = sorted(((int(e["session_qualifying_seconds"]) / int(e["session_eligible_seconds"]), e["instrument"])
                          for e in ob))[:5]
            log.info(
                f"STATUS open={self.market_open} quotes={live} fills={self.counts['fills']} "
                f"new={self.counts['new']} amend={self.counts['amend']} net=${net:,.0f} gross=${gross:,.0f} "
                f"pnl=${self.pnl:,.0f} presence avg={sum(pres) / len(pres):.1%} names>=85%: {sum(1 for x in pres if x >= 0.85)}/{len(pres)} size-ups={self.counts['grow']}" if pres else
                f"STATUS open={self.market_open} quotes={live} fills={self.counts['fills']} "
                f"net=${net:,.0f} gross=${gross:,.0f} pnl=${self.pnl:,.0f} (no presence data yet)")
            if low and low[0][0] < 0.88:
                log.warning("Lowest presence: " + ", ".join(f"{n} {x:.0%}" for x, n in low))
            if self.client and not CFG["DRY_RUN"]:
                await self.client.account_query()
            if time.monotonic() - self.last_pres_log > 60 and self.obligation:
                self.last_pres_log = time.monotonic()
                try:
                    new = not os.path.exists("presence.csv")
                    with open("presence.csv", "a") as f:
                        if new:
                            f.write("ts,inst,qual_s,elig_s,qualifying,spread_ok,size_ok,tier_m,pos,bid,ask,wall_bid,wall_ask\n")
                        now = time.time()
                        for i, e in self.obligation.items():
                            b, a = self.orders.get((i, "BUY")), self.orders.get((i, "SELL"))
                            w = self.wall.get(i, (0, 0))
                            f.write(f"{now:.0f},{i},{e.get('session_qualifying_seconds')},{e.get('session_eligible_seconds')},"
                                    f"{e.get('qualifying')},{e.get('spread_compliant')},{e.get('size_compliant')},{e.get('in_tier_m')},"
                                    f"{self.pos[i]},{b.price / PX if b else ''},{a.price / PX if a else ''},{w[0] / PX},{w[1] / PX}\n")
                    new2 = not os.path.exists("stale.csv")
                    with open("stale.csv", "a") as f2:
                        if new2:
                            f2.write("ts,inst,stale_n,purged_n,cushion_vol\n")
                        for i in self.obligation:
                            m1, m2 = self.vol_ew.get(i, (0.0, 0.0))
                            f2.write(f"{now:.0f},{i},{self.stale_cnt.get((i, 'STALE'), 0)},{self.stale_cnt.get((i, 'PURGED'), 0)},"
                                     f"{m1 + max(0.0, m2 - m1 * m1) ** 0.5:.2f}\n")
                    self.stale_cnt.clear()
                except Exception:
                    pass
            if self.fill_buf:
                try:
                    new = not os.path.exists("fills.csv")
                    with open("fills.csv", "a") as f:
                        if new:
                            f.write("ts,inst,side,qty,price,wall_mid,kind,liquidity,pos_after\n")
                        f.writelines(self.fill_buf)
                    self.fill_buf = []
                except Exception:
                    pass
            try:
                import json as _j
                _j.dump({"notional": dict(self.notional), "cap_est": self.cap_est,
                         "hedge_pos": dict(self.hedge_pos)}, open("bot_state.json", "w"))
            except Exception:
                pass

    async def run(self):
        url = os.environ.get("QTE_URL", "wss://api.trading.queenstowerexchange.com/ws")
        token = os.environ["QTE_TOKEN"]
        backoff = 1
        keep_awake(True)
        asyncio.create_task(self._supervise(self.status_loop))
        asyncio.create_task(self._supervise(self.hedge_loop))
        asyncio.create_task(self._supervise(self.control_loop))
        asyncio.create_task(self._supervise(self.feed_watchdog))
        asyncio.create_task(self._supervise(self.presence_estimator))
        while not self.stopping:
            self.client = QTEClient(url, token, self.on_msg, log=log.info)
            try:
                await self.client.connect()
                backoff = 1
                await self.client.run()
                log.warning("Connection closed by server")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning(f"Connection error: {e!r}")
            self.ready = False
            if self.stopping:
                break
            log.info(f"Reconnecting in {backoff}s (orders may still be resting - will Mass Cancel on reconnect)")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 15)


async def main():

    # retrying the connection every 15 s (each failure logged, filling the disk). Set PAUSED=0 to trade again.
    if os.environ.get("PAUSED", "0") == "1":
        log.info("PAUSED=1: QTE is paused - not connecting. Set PAUSED=0 in deploy/settings.env to resume.")
        while True:
            await asyncio.sleep(3600)
    bot = Bot()
    task = asyncio.create_task(bot.run())
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    try:
        loop.add_signal_handler(signal.SIGINT, stop_event.set)
    except NotImplementedError:      # Windows: Ctrl+C raises KeyboardInterrupt instead
        pass
    try:
        await asyncio.wait([task, asyncio.create_task(stop_event.wait())], return_when=asyncio.FIRST_COMPLETED)
    finally:
        await bot.stop("user stop")
        task.cancel()
    return bot.exit_code


if __name__ == "__main__":
    try:
        code = asyncio.run(main())
        sys.exit(code or 0)
    except KeyboardInterrupt:
        # Windows Ctrl+C: make one last attempt to cancel everything
        async def last_cancel():
            load_env()
            from qte_client import QTEClient
            c = QTEClient(os.environ.get("QTE_URL", "wss://api.trading.queenstowerexchange.com/ws"),
                          os.environ["QTE_TOKEN"], lambda *a: asyncio.sleep(0))
            await c.connect()
            await asyncio.sleep(1.0)
            await c.mass_cancel()
            await asyncio.sleep(1.0)
        if not CFG["DRY_RUN"]:
            print("Ctrl+C - sending Mass Cancel...")
            asyncio.run(last_cancel())
        print("Stopped.")
