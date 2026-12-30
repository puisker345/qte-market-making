"""Recorded-data replay adapted from the original sim_final event/exchange model.

Inputs and configuration are explicit. Importing this module starts no replay,
reads no environment file and makes no gateway connection.
"""
import argparse
import asyncio
import csv
import gzip
import heapq
import itertools
import json
import math
import os
from pathlib import Path
import time as _rt
import types
from contextlib import ExitStack
from collections import defaultdict
from .loader import ROOT, load_bot

def read_rows(data_dir, hours):
    """Merge timestamp-ordered book/trade streams, closing files on early exit."""
    with ExitStack() as stack:
        streams=[]
        for hour in hours:
            for kind in ("books", "trades"):
                path=data_dir/(kind+"_"+hour+".csv.gz")
                reader=csv.DictReader(stack.enter_context(gzip.open(path,"rt",newline="")))
                def rows(reader=reader, kind=kind):
                    previous=-float("inf")
                    for row in reader:
                        stamp=float(row["recv_ts"])
                        if stamp < previous:
                            raise ValueError("Input timestamps are not ordered")
                        previous=stamp
                        yield stamp,kind,row
                streams.append(rows())
        yield from heapq.merge(*streams,key=lambda item:item[0])

async def replay(data_dir=None, latency_ms=30.0, variant="corrected"):
    if not math.isfinite(latency_ms) or latency_ms < 0:
        raise ValueError("latency_ms must be nonnegative and finite")
    DATA = str(Path(data_dir or ROOT/"data"/"sample").resolve())
    metadata = json.loads((Path(DATA)/"metadata.json").read_text(encoding="utf-8"))
    HOURS = [metadata["hour"]]
    probe = read_rows(Path(DATA), HOURS)
    try:
        if next(probe, None) is None:
            raise ValueError("Replay inputs are empty")
    finally:
        probe.close()
    LAT = latency_ms / 1000.0
    AMEND_GAP = NEW_GAP = 0.0
    STOP_AT = metadata["end_ts"]
    PXU = 1_000_000
    ETFS = set("SPY,XLK,XLF,XLV,XLE,XLC,XLP,XLU,XLB,XLRE,MTUM,USMV".split(","))

    class Clock:
        t = 0.0
    CLK = Clock()
    heap, seq = [], itertools.count()
    def push(t, kind, data): heapq.heappush(heap, (t, next(seq), kind, data))

    async def vsleep(d, result=None):
        fut = asyncio.get_running_loop().create_future()
        push(CLK.t + max(0.0, float(d)), "wake", fut)
        await fut
        return result

    m = load_bot(variant, overrides={"DRY_RUN": False, "NAMES": "ALL"})
    ft = types.SimpleNamespace(**{k: getattr(_rt, k) for k in dir(_rt) if not k.startswith("_")})
    ft.time = lambda: CLK.t; ft.monotonic = lambda: CLK.t
    m.time = ft
    aproxy = types.SimpleNamespace(**{k: getattr(asyncio, k) for k in dir(asyncio) if not k.startswith("_")})
    aproxy.sleep = vsleep
    m.asyncio = aproxy
    m.CFG["DRY_RUN"] = False
    PX = m.PX

    def lv(s):
        out = []
        for x in (s or "").split("|"):
            if x:
                p, q = x.split(":"); out.append([int(p), int(q)])
        return out

    def round_lot(inst, px):
        d = px / PXU
        rl = 100 if d <= 275 else (40 if d <= 1100 else 10)
        return max(rl, m.CFG["LOTS"].get(inst, 0))

    class Ex:
        def __init__(s):
            s.wall, s.wlv, s.slv = {}, {}, {}      # inst -> (wb, wa), wall levels, other-student levels
            s.orders = {}                           # (inst, side, price) -> dict(size, ref, stale_t)
            s.pos = defaultdict(int); s.cash = 0.0; s.fees = 0.0
            s.c = defaultdict(int); s.usd = defaultdict(float)
            s.pres_q = defaultdict(int); s.pres_e = defaultdict(int)
            s.max_net = 0.0; s.cap_breach = defaultdict(int); s.caps = {}
            s.pm = defaultdict(lambda: [0, 0])
        def to_bot(s, t, p, delay=None):
            push(CLK.t + (LAT if delay is None else delay), "bot", (t, p))
        def fill(s, inst, side, q, px, kind, liq, order_price=None, remaining=0):
            sgn = 1 if side == "BUY" else -1
            s.pos[inst] += sgn * q; s.cash -= sgn * q * px / PXU
            usd = q * px / PXU
            s.fees += (-0.20e-4 if liq == "MAKER" else 0.30e-4) * usd
            s.c[f"fill_{liq}"] += 1; s.usd[f"{liq}_{kind}"] += usd
            cap = s.caps.get(inst)
            if cap and abs(s.pos[inst]) * px / PXU > cap:
                s.cap_breach[inst] += 1
            p = {"instrument": inst, "side": side, "fill_size": str(q), "fill_price": str(px), "fill_kind": kind,
                 "liquidity": liq, "remaining_size": str(remaining)}
            if order_price is not None:
                p["order_price"] = str(order_price)
            s.to_bot("execution", p)
        def mine(s, inst, side):
            return sorted([(k[2], o) for k, o in s.orders.items() if k[0] == inst and k[1] == side],
                          key=lambda x: -x[0] if side == "BUY" else x[0])
        def cancel_key(s, k, reason):
            s.orders.pop(k, None)
            s.c["cxl_" + reason] += 1
            s.to_bot("order_cancelled", {"instrument": k[0], "side": k[1], "price": str(k[2]), "reason_code": reason})
        def process(s, kind, p):
            inst, side = p.get("instrument"), p.get("side")
            ref = p.get("request_ref")
            rej = lambda code: (s.c.__setitem__("rej_" + code, s.c["rej_" + code] + 1),
                                s.to_bot("reject", {"request_ref": ref, "reason_code": code, "request_type": kind.upper()}))
            w = s.wall.get(inst)
            if kind == "cancel":
                k = (inst, side, int(p["price"]))
                if k in s.orders:
                    s.orders.pop(k); s.c["cancel_ok"] += 1
                    s.to_bot("order_cancelled", {"instrument": inst, "side": side, "price": p["price"], "reason_code": "CANCEL_REQUEST"})
                else:
                    rej("NO_ORDER_AT_LEVEL")
                return
            if not w:
                return rej("NO_MARKET")
            wb, wa = w
            if kind == "amend":
                k = (inst, side, int(p["price"])); np_ = int(p["new_price"]); ns = int(p["new_size"])
                o = s.orders.get(k)
                if not o: return rej("NO_ORDER_AT_LEVEL")
                if o["stale_t"] is not None: return rej("AMEND_WOULD_MAKE_STALE_MARKETABLE")
                if not (wb < np_ < wa): return rej("AMEND_PRICE_AT_OR_BEYOND_WALL")
                opp = [pp for pp, _ in s.mine(inst, "SELL" if side == "BUY" else "BUY")]
                if (side == "BUY" and opp and np_ >= min(opp)) or (side == "SELL" and opp and np_ <= max(opp)):
                    return rej("AMEND_WOULD_SELF_TRADE")
                others = s.slv.get(inst, ([], []))[1 if side == "BUY" else 0]
                if (side == "BUY" and others and np_ >= min(x[0] for x in others)) or \
                   (side == "SELL" and others and np_ <= max(x[0] for x in others)):
                    return rej("AMEND_WOULD_MAKE_MARKETABLE")
                if np_ != k[2] and (inst, side, np_) in s.orders: return rej("DUPLICATE_ORDER_AT_LEVEL")
                s.orders.pop(k); o["size"] = ns; o["ref"] = ref; o["blind"] = CLK.t + AMEND_GAP; s.orders[(inst, side, np_)] = o
                s.c["amend_ok"] += 1
                return s.to_bot("accepted", {"request_ref": ref})
            # new
            px, q = int(p["price"]), int(p["size"])
            if (inst, side, px) in s.orders: return rej("DUPLICATE_ORDER_AT_LEVEL")
            crosses_wall = px >= wa if side == "BUY" else px <= wb
            oth = s.slv.get(inst, ([], []))
            oppbook = oth[1] if side == "BUY" else oth[0]
            cross_oth = [x for x in oppbook if (x[0] <= px if side == "BUY" else x[0] >= px)]
            own_hit = [(pp, o) for pp, o in s.mine(inst, "SELL" if side == "BUY" else "BUY")
                       if (pp <= px if side == "BUY" else pp >= px)]
            if not (crosses_wall or cross_oth or own_hit):
                if not (wb < px < wa): return rej("PRICE_AT_OR_BEYOND_WALL")
                s.orders[(inst, side, px)] = {"size": q, "ref": ref, "stale_t": None, "blind": CLK.t + NEW_GAP}
                s.c["new_ok"] += 1
                return s.to_bot("accepted", {"request_ref": ref})
            if own_hit:
                pre = "".join(ch for ch in (ref or "?") if ch.isalpha())
                s.c["stp_by_" + pre] += len(own_hit)
            for pp, o in own_hit:                    # self-trade prevention cancels OUR resting orders
                s.cancel_key((inst, "SELL" if side == "BUY" else "BUY", pp), "SELF_TRADE")
            rem = q
            for lvl in sorted(cross_oth, key=lambda x: x[0] if side == "BUY" else -x[0]):
                if rem <= 0: break
                take = min(rem, lvl[1]); lvl[1] -= take; rem -= take
                if take: s.fill(inst, side, take, lvl[0], "STUDENT_TO_STUDENT", "TAKER")
            if crosses_wall:
                wl = s.wlv[inst][1 if side == "BUY" else 0]
                for lvl in sorted(wl, key=lambda x: x[0] if side == "BUY" else -x[0]):
                    if rem <= 0 or (lvl[0] > px if side == "BUY" else lvl[0] < px): break
                    take = min(rem, lvl[1]); lvl[1] -= take; rem -= take
                    if take: s.fill(inst, side, take, lvl[0], "STUDENT_TO_WALL", "TAKER")
            if rem > 0:
                if wb < px < wa:
                    s.orders[(inst, side, px)] = {"size": rem, "ref": ref, "stale_t": None}
                    s.to_bot("accepted", {"request_ref": ref})
                else:
                    s.c["cxl_REMAINDER_OUTSIDE_BAND"] += 1
                    s.to_bot("reject", {"request_ref": ref, "reason_code": "REMAINDER_OUTSIDE_BAND", "request_type": "NEW"})
        def on_book(s, inst, wb, wa, wbl, wal, sbl, sal):
            s.wall[inst] = (wb, wa); s.wlv[inst] = (wbl, wal); s.slv[inst] = (sbl, sal)
            for k, o in list(s.orders.items()):
                if k[0] != inst: continue
                if o["stale_t"] is None and ((k[1] == "BUY" and k[2] <= wb) or (k[1] == "SELL" and k[2] >= wa)):
                    o["stale_t"] = CLK.t; s.c["stale"] += 1
                    push(CLK.t + 0.75, "purge", k)
        def on_trade(s, inst, px, q, aggr, kind):
            if kind not in ("TRADE_BASED_MATCH", "STUDENT_TO_STUDENT"): return
            pside = "SELL" if aggr == "BUY" else "BUY"
            rem = q
            for pp, o in s.mine(inst, pside):
                if rem <= 0: break
                better = pp < px if pside == "SELL" else pp > px
                if not (better or pp == px) or o["stale_t"] is not None: continue
                take = min(o["size"], rem if better else max(1, rem // 2)); rem -= take
                o["size"] -= take
                if o["size"] <= 0: s.orders.pop((inst, pside, pp), None)
                s.fill(inst, pside, take, pp, kind, "MAKER", order_price=pp, remaining=max(0, o["size"]))
        def sample(s, names):
            net = 0.0
            for inst in names:
                w = s.wall.get(inst)
                if not w: continue
                wb, wa = w; mid = (wb + wa) / 2
                net += s.pos[inst] * mid / PXU
                rl = round_lot(inst, mid)
                ok_ = lambda o, pp: o["stale_t"] is None and wb < pp < wa and o["size"] >= rl and o.get("blind", 0) <= CLK.t
                b = [pp for pp, o in s.mine(inst, "BUY") if ok_(o, pp)]
                a = [pp for pp, o in s.mine(inst, "SELL") if ok_(o, pp)]
                s.pres_e[inst] += 1
                mn = int(CLK.t // 60)
                s.pm[(inst, mn)][1] += 1
                if b and a and (min(a) - max(b)) <= 0.90 * (wa - wb):
                    s.pres_q[inst] += 1; s.pm[(inst, mn)][0] += 1
            s.max_net = max(s.max_net, abs(net))

    EX = Ex()
    class FakeClient:
        def __init__(s): s._ref = 0; s.ws = True
        def next_ref(s, prefix="r"):
            s._ref += 1; return f"{prefix}{s._ref}"
        async def send(s, kind, payload, force=False):
            EX.c["sent_" + kind] += 1
            push(CLK.t + LAT, "ex", (kind, dict(payload))); return True
        async def subscribe(s, names): pass
        async def account_query(s): pass

    def md_rows():
        return read_rows(Path(DATA), HOURS)

    async def main():
        ticks = {n: int(v["tick_size"]) for n, v in metadata["instruments"].items()}
        names = sorted(ticks)
        caps = {n: float(v["cap_usd"]) for n, v in metadata["instruments"].items()}
        EX.caps = caps
        first = metadata["start_ts"]
        bot = m.Bot(); bot.client = FakeClient()
        t0 = first
        CLK.t = t0
        open_ms = int((t0 - 3600) * 1000); close_ms = int((t0 + 24 * 3600) * 1000)
        await bot.on_msg("calendar", {"sessions": [{"open_time": open_ms, "close_time": close_ms}]}, None)
        await bot.on_msg("instruments", {"instruments": [{"kind": "EQUITY", "tradable": True, "status": "INSTRUMENT_TRADING",
                                                           "instrument": n, "tick_size": str(ticks[n]), "lot_size": str(metadata["instruments"][n]["round_lot"])} for n in names]}, None)
        await bot.on_msg("account_state", {"summary": {"daily_pnl": 0, "limits": [
            {"kind": "LIMIT_INSTRUMENT", "scope": n, "cap": str(int(c * PXU))} for n, c in caps.items()]}}, None)
        await bot.on_msg("session_state", {"state": "OPEN"}, None)
        tasks = [asyncio.create_task(bot.hedge_loop())]
        async def trimmer():
            while True:
                await vsleep(2); await bot.trim_near_cap()
        tasks.append(asyncio.create_task(trimmer()))
        push(t0 + 1, "sample", None)
        it = md_rows(); nxt = next(it, None)
        n_md = 0; wall0 = _rt.time()
        while True:
            if nxt is not None and nxt[0] >= STOP_AT:
                nxt = None
            tq = heap[0][0] if heap else 1e18
            if nxt and nxt[0] <= tq:
                t, k, row = nxt; nxt = next(it, None) if t < STOP_AT else None; CLK.t = max(CLK.t, t); n_md += 1
                inst = row["inst"]
                if inst not in ticks: continue
                if k == "books":
                    if row["condition"] != "LIVE": continue
                    wbl, wal = lv(row["wall_bids"]), lv(row["wall_asks"])
                    if not wbl or not wal: continue
                    EX.on_book(inst, max(x[0] for x in wbl), min(x[0] for x in wal), wbl, wal, lv(row["stud_bids"]), lv(row["stud_asks"]))
                    EX.mark = getattr(EX, "mark", {}); EX.mark[inst] = (max(x[0] for x in wbl) + min(x[0] for x in wal)) // 2
                    bot.mark[inst] = EX.mark[inst]
                    await bot.on_msg("book", {"instrument": inst, "condition": "LIVE",
                                              "bid_levels": [{"price": str(p), "size": str(q)} for p, q in wbl],
                                              "ask_levels": [{"price": str(p), "size": str(q)} for p, q in wal]}, None)
                else:
                    EX.on_trade(inst, int(row["price"]), int(row["size"]), row["aggressor"], row["kind"])
            elif heap:
                t, _, kind, data = heapq.heappop(heap)
                if not nxt and t > (getattr(EX, "end_t", None) or 1e18): break
                CLK.t = max(CLK.t, t)
                if kind == "wake":
                    if not data.done(): data.set_result(None)
                elif kind == "ex":
                    EX.process(*data)
                elif kind == "bot":
                    await bot.on_msg(data[0], data[1], None)
                elif kind == "purge":
                    o = EX.orders.get(data)
                    if o and o["stale_t"] is not None: EX.cancel_key(data, "PURGE_STALE")
                elif kind == "sample":
                    EX.sample(names)
                    if nxt: push(CLK.t + 1, "sample", None)
            else:
                break
            for _ in range(3): await asyncio.sleep(0)
            if not nxt:
                end_t = getattr(EX, "end_t", None) or CLK.t + 2.0
                EX.end_t = end_t
                if not heap or heap[0][0] > end_t:
                    break
        it.close()
        for t_ in tasks: t_.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # results
        mtm = sum(EX.pos[i] * EX.mark.get(i, 0) / PXU for i in EX.pos)
        pnl = EX.cash + mtm - EX.fees
        gross = sum(abs(EX.pos[i] * EX.mark.get(i, 0) / PXU) for i in EX.pos)
        net = sum(EX.pos[i] * EX.mark.get(i, 0) / PXU for i in EX.pos)
        pres = {i: EX.pres_q[i] / EX.pres_e[i] for i in EX.pres_e if EX.pres_e[i]}
        vals = sorted(pres.values())
        out = {"candidate": variant, "hours": HOURS, "lat_ms": LAT * 1000, "md_rows": n_md, "wall_s": round(_rt.time() - wall0),
               "presence_avg": round(100 * sum(vals) / len(vals), 1), "n_ge85": sum(v >= .85 for v in vals),
               "n_lt70": sum(v < .70 for v in vals), "n_lt50": sum(v < .50 for v in vals),
               "worst": sorted(((round(100 * v), k) for k, v in pres.items()))[:10],
               "pnl": round(pnl), "fees": round(EX.fees), "net_end": round(net), "gross_end": round(gross), "max_abs_net": round(EX.max_net),
               "cap_breach_names": dict(EX.cap_breach), "counts": dict(EX.c), "usd": {k: round(v) for k, v in EX.usd.items()},
               "bot_counts": {k: v for k, v in bot.counts.items() if k in ("new", "amend", "stale_new", "mbb", "trim_noroom")}}
        out["per_minute"] = {f"{k[0]}|{k[1]}": v for k, v in EX.pm.items()}
        out.pop("wall_s", None)
        out["scope"] = "Later offline development replay; not live or out-of-sample performance."
        out["cash"] = EX.cash
        out["terminal_mark_value"] = mtm
        out["fees_unrounded"] = EX.fees
        out["pnl_unrounded"] = pnl
        out["positions"] = dict(EX.pos)
        return out
    return await main()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data",type=Path)
    parser.add_argument("--latency-ms",type=float,default=30)
    parser.add_argument("--variant",choices=["corrected","historical-quotes"],default="corrected")
    parser.add_argument("--out",type=Path)
    args=parser.parse_args()
    result=asyncio.run(replay(args.data,args.latency_ms,args.variant))
    text=json.dumps(result,indent=2)
    if args.out:
        args.out.parent.mkdir(parents=True,exist_ok=True)
        args.out.write_text(text+"\n",encoding="utf-8")
    print(text)

if __name__=="__main__":
    main()
