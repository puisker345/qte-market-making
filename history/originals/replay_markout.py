"""
Replay tester (v0) on recorded QTE data.  python replay.py 2026-10-27 17 18 19

Fill model (calibrated on the same tape): a "trade-based match" against our quote happens with probability
P(din, w): din = ticks our quote sits inside the wall, w = ticks the background (RESIDUAL) print went through
the wall. Our quote is computed from the book 150 ms earlier (latency). P&L per fill = 60 s markout vs wall mid.
Policies differ only in where they quote (din) and when they pull, so P(din, w) is the "physics" assumed fixed.
Caveat: P for large din (quoting near mid) is thinly sampled; treat tight-policy results with care.
"""
import sys, itertools
import numpy as np, pandas as pd

DAY = sys.argv[1] if len(sys.argv) > 1 else "2026-10-27"
HOURS = sys.argv[2:] or ["17"]
D = f"data/{DAY}"

def lv(s):
    return [int(x.split(":")[0]) for x in s.split("|") if x] if isinstance(s, str) and s else []

bk, tr = [], []
for h in HOURS:
    try:
        bk.append(pd.read_csv(f"{D}/books_{h}.csv.gz")); tr.append(pd.read_csv(f"{D}/trades_{h}.csv.gz"))
    except (FileNotFoundError, EOFError) as e:
        print("skip hour", h, e)
b = pd.concat(bk); t = pd.concat(tr)
b = b[b.condition == "LIVE"] if "condition" in b else b
b["sb"] = b.stud_bids.map(lambda s: max(lv(s)) if lv(s) else np.nan)
b["sa"] = b.stud_asks.map(lambda s: min(lv(s)) if lv(s) else np.nan)
b["tick"] = b.wall_bids.map(lambda s: (lambda l: l[0] - l[1] if len(l) > 1 else np.nan)(lv(s)))
b["tick"] = b.groupby("inst").tick.transform(lambda x: x.median())
b["mid"] = (b.wall_bid + b.wall_ask) / 2
b = b.dropna(subset=["wall_bid", "wall_ask", "tick"]).sort_values("recv_ts")
cols = ["recv_ts", "inst", "wall_bid", "wall_ask", "tick", "mid", "sb", "sa"]

rs = t[t.kind == "RESIDUAL"].copy(); tb = t[t.kind == "TRADE_BASED_MATCH"]
rs["fut_ts"] = rs.recv_ts + 60; rs["lag_ts"] = rs.recv_ts - 0.15; rs["vol_ts"] = rs.recv_ts - 0.65
rs = rs.sort_values("recv_ts")
rs = pd.merge_asof(rs, b[cols], on="recv_ts", by="inst", allow_exact_matches=False)            # book just before print
L = b[cols].rename(columns={c: c + "_l" for c in cols if c not in ("inst",)})
rs = pd.merge_asof(rs.sort_values("lag_ts"), L, left_on="lag_ts", right_on="recv_ts_l", by="inst")   # what we saw
V = b[["recv_ts", "inst", "mid"]].rename(columns={"recv_ts": "vt", "mid": "mid_v"})
rs = pd.merge_asof(rs.sort_values("vol_ts"), V, left_on="vol_ts", right_on="vt", by="inst")
F = b[["recv_ts", "inst", "mid"]].rename(columns={"recv_ts": "ft", "mid": "mid_f"})
rs = pd.merge_asof(rs.sort_values("fut_ts"), F, left_on="fut_ts", right_on="ft", by="inst", direction="backward")
rs = rs.dropna(subset=["wall_bid", "wall_bid_l", "mid_v", "mid_f"])
rs = rs[rs.ft > rs.recv_ts + 30]                                  # need a real future book

S = (rs.aggressor == "SELL").values                                # sell print hits bids
tick = rs.tick.values
rs["w"] = np.where(S, rs.wall_bid - rs.price, rs.price - rs.wall_ask) / tick
rs["W"] = ((rs.wall_ask_l - rs.wall_bid_l) / tick).round()         # band width we saw (ticks)
rs["vol"] = (rs.mid_l - rs.mid_v).abs() / tick                     # band move over previous 0.5 s (ticks)
tq = tb.assign(q_usd=tb.price / 1e6 * tb["size"]).groupby(["inst", "grid_time", "aggressor"]).q_usd.sum().rename("q_usd")
rs = rs.merge(tq, left_on=["inst", "grid_time", "aggressor"], right_index=True, how="left")
rs["filled"] = rs.q_usd.notna()
rs["din_act"] = np.where(S, rs.sb_l - rs.wall_bid_l, rs.wall_ask_l - rs.sa_l) / tick
# one event per (name, 100 ms grid, side): the deepest print in that grid decides whether we were swept
rs = rs.sort_values("w", ascending=False).drop_duplicates(["inst", "grid_time", "aggressor"]).sort_values("recv_ts")
S = (rs.aggressor == "SELL").values; tick = rs.tick.values
FILL_USD = float(sys.argv[0] and 5000)                              # mean actual fill notional ~ $5k (27 Oct)

# ---- calibrate P(din, w) on actual quotes ----
DB = [0.5, 1.5, 2.5, 3.5, 5.5, 8.5, 1e9]; WB = [-1e9, 0.5, 1.5, 3.5, 1e9]
c = rs.dropna(subset=["din_act"])
c = c[c.din_act >= 0.5]
tab = c.groupby([pd.cut(c.din_act, DB), pd.cut(c.w, WB)], observed=False).filled.agg(["mean", "size"])
P = tab["mean"].unstack().values; N = tab["size"].unstack().values
P = np.where(N >= 30, P, np.nan)
for i in range(P.shape[0]):                                        # thin cells: carry the nearest row's value
    for j in range(P.shape[1]):
        if np.isnan(P[i, j]):
            k = [r for r in range(P.shape[0]) if not np.isnan(P[r, j])]
            P[i, j] = P[min(k, key=lambda r: abs(r - i)), j] if k else 0.0
print("P(fill | din, w) rows=din", DB[:-1], "cols=w", WB[1:-1]); print(np.round(P, 3))
# Fills are adversely selected WITHIN each cell (filled events mark out 1-2 bp worse than unfilled ones), so
# the markout of a fill is taken from realised FILLED events per cell, not from the average event.
Sc = (c.aggressor == "SELL").values
wl = np.where(Sc, c.wall_bid_l, c.wall_ask_l); ou = np.where(Sc, wl + c.din_act * c.tick, wl - c.din_act * c.tick)
c = c.assign(mo_bp=np.where(Sc, 1, -1) * (c.mid_f - ou) / ou * 1e4)
cf = c[c.filled]
cf = cf.assign(mq=cf.mo_bp * cf.q_usd)
mt = cf.groupby([pd.cut(cf.din_act, DB), pd.cut(cf.w, WB)], observed=False).agg(mq=("mq", "sum"), q=("q_usd", "sum"), size=("q_usd", "size"))
M = (mt.mq / mt.q).unstack().values; MN = mt["size"].unstack().values      # notional-weighted fill markout, bp
Q = (mt.q / mt["size"]).unstack().values                                   # mean filled $ per filled event
Q = np.where(MN >= 20, Q, np.nan); Q = np.where(np.isnan(Q), np.nanmedian(Q), Q)
M = np.where(MN >= 20, M, np.nan)
for j in range(M.shape[1]):                                        # thin cells: nearest din row; else column mean
    for i in range(M.shape[0]):
        if np.isnan(M[i, j]):
            k = [r for r in range(M.shape[0]) if not np.isnan(M[r, j])]
            M[i, j] = M[min(k, key=lambda r: abs(r - i)), j] if k else np.nanmean(cf.mo_bp)
print("markout of FILLED events, bp (rows=din, cols=w)"); print(np.round(M, 2))
print("mean $ filled per filled event"); print(np.round(Q, -2))

def evaluate(din, label, notional=FILL_USD):
    """din: array of ticks inside the wall per print (nan = no quote on that side)."""
    ok = ~np.isnan(din)
    di = np.clip(np.digitize(np.where(ok, din, 1), DB[1:-1]), 0, P.shape[0] - 1)
    wi = np.clip(np.digitize(rs.w.values, WB[1:-1]), 0, P.shape[1] - 1)
    p = np.where(ok, P[di, wi], 0.0)
    mo = M[di, wi] / 1e4                                           # realised fill markout for that cell
    q = Q[di, wi]
    pnl = np.nansum(p * mo * q)
    fills = p.sum(); notional = np.nansum(p * q) / max(fills, 1e-9)
    hrs = (rs.recv_ts.max() - rs.recv_ts.min()) / 3600
    good = np.nansum((p * mo * q)[rs.w.values <= 0.5]); bad = np.nansum((p * mo * q)[rs.w.values > 1.5])
    return dict(policy=label, fills_hr=round(fills / hrs), filled_musd_hr=round(fills * notional / hrs / 1e6, 1), pnl_hr=round(pnl / hrs), bp=round(pnl / max(1, fills * notional) * 1e4, 2),
                good_hr=round(good / hrs), sweep_hr=round(bad / hrs), quoted=round(ok.mean(), 3))

def policy(spread_frac=0.80, cush_floor=1, cush_max=0.20, vol_pull=None, vol_widen=None, calm_tight=None):
    W = rs.W.values; vol = rs.vol.values
    spread = np.maximum(1, np.floor(spread_frac * W))
    din = np.maximum(cush_floor, np.ceil((W - spread) / 2))
    din = np.minimum(din, np.maximum(1, np.floor(cush_max * W) + (W - spread) / 2))
    if calm_tight is not None:                                     # calm book: quote closer to mid
        din = np.where(vol < 0.5, np.maximum(din, np.floor(calm_tight * W / 2)), din)
    if vol_widen is not None:                                      # moving book: back off to the wall
        din = np.where(vol >= vol_widen, 1.0, din)
    din = np.minimum(din, np.floor((W - 1) / 2))
    din = np.where(din < 1, np.nan, din)
    if vol_pull is not None:
        din = np.where(vol >= vol_pull, np.nan, din)
    return din

res = [evaluate(rs.din_act.where(rs.din_act >= 0.5).values, "ACTUAL quotes (model)")]
act = rs[rs.filled]
res[-1]["note"] = f"actual TBM grids/hr {len(act) / ((rs.recv_ts.max() - rs.recv_ts.min()) / 3600):.0f}"
for sf in (0.70, 0.80, 0.88):
    res.append(evaluate(policy(spread_frac=sf), f"spread {sf}"))
for ct in (0.3, 0.5):
    res.append(evaluate(policy(calm_tight=ct), f"0.80 + calm-tight {ct}"))
for vp in (1, 2, 3):
    res.append(evaluate(policy(vol_pull=vp), f"0.80 + pull if band moved >= {vp} ticks/0.5s"))
    res.append(evaluate(policy(vol_widen=vp), f"0.80 + to-wall if moved >= {vp}"))
res.append(evaluate(policy(calm_tight=0.5, vol_pull=2), "calm-tight 0.5 + pull>=2"))
pd.set_option("display.width", 200)
print(f"\n{DAY} hours {HOURS}: {len(rs):,} residual prints, {rs.inst.nunique()} names; one event per name/grid/side, sizes as actually filled")
print(pd.DataFrame(res).to_string(index=False))
