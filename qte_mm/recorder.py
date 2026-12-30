"""Recorder handlers and queued gzip writer; construct with an explicit output path.

Offline examples inject messages. Live connection requires an explicit run(url, token).
"""
import asyncio
import gzip
import json
import os
import queue
import threading
import time

from .client import QTEClient

HEADERS = {
    "books": "recv_ts,grid_time,inst,condition,wall_bid,wall_bid_sz,wall_ask,wall_ask_sz,"
             "wall_bids,wall_asks,stud_bids,stud_asks",
    "trades": "recv_ts,grid_time,inst,price,size,aggressor,ts,kind,feed_only",
    "marks": "recv_ts,inst,sampled_at,value,condition",
    "obligation": "recv_ts,inst,eligible,qualifying,spread_ok,size_ok,qual_s,elig_s,tier_m,tier_m_qual_s,tier_m_elig_s",
    "events": "recv_ts,event,detail",
}


class Writer(threading.Thread):
    """All disk + compression work happens on this thread; the network loop only enqueues lines."""

    def __init__(self, root):
        super().__init__(daemon=True)
        self.root = os.fspath(root)
        self.q = queue.SimpleQueue()
        self.files = {}
        self.day = "unknown"
        self.lines = 0
        self.error = None

    def put(self, kind, line):
        self.q.put((kind, line))

    def set_day(self, day):
        self.q.put(("__day__", day))

    def _fh(self, kind):
        hour = time.strftime("%H")                 # new file every hour: finished hours are always intact
        key = (self.day, kind, hour)
        if key not in self.files:
            for k in [k for k in self.files if k[1] == kind and k[2] != hour]:
                self.files.pop(k).close()
            d = os.path.join(self.root, self.day)
            os.makedirs(d, exist_ok=True)
            path = os.path.join(d, f"{kind}_{hour}.csv.gz")
            new = not os.path.exists(path)
            fh = gzip.open(path, "at", compresslevel=5)
            if new:
                fh.write(HEADERS[kind] + "\n")
            self.files[key] = fh
        return self.files[key]

    def run(self):
        try:
            self._run()
        except Exception as exc:
            self.error = exc
        finally:
            self.close_all()

    def stop(self, timeout=10):
        self.put("__stop__", "")
        self.join(timeout=timeout)
        if self.is_alive():
            raise RuntimeError("Recorder writer did not stop")
        if self.error is not None:
            raise RuntimeError("Recorder writer failed") from self.error

    def _run(self):
        last_flush = time.time()
        while True:
            try:
                kind, line = self.q.get(timeout=1)
                if kind == "__day__":
                    if line != self.day:
                        self.close_all()
                        self.day = line
                elif kind == "__stop__":
                    self.close_all()
                    return
                else:
                    self._fh(kind).write(line + "\n")
                    self.lines += 1
            except queue.Empty:
                pass
            if time.time() - last_flush > 30:
                for fh in self.files.values():
                    fh.flush()
                last_flush = time.time()

    def close_all(self):
        for fh in self.files.values():
            try:
                fh.close()
            except Exception:
                pass
        self.files = {}




def lv(levels, n=5):
    return "|".join(f"{l.get('price')}:{l.get('size')}" for l in (levels or [])[:n])


class Recorder:
    def __init__(self, writer):
        self.writer = writer
        self.last_book = {}
        self.last_ob = 0
        self.counts = {"book": 0, "trade": 0, "book_written": 0}
        self.client = None

    async def on_msg(self, t, p, raw):
        now = f"{time.time():.3f}"
        if t == "session_ack":
            self.writer.put("events", f"{now},connected,{p.get('session_id')}")
        elif t == "session_state":
            day = p.get("session_date") or "unknown"
            self.writer.set_day(day)
            st = f"{p.get('state')} {day}"
            if st != getattr(self, "last_state", None):     # only log changes (was every message: spam)
                self.last_state = st
                self.writer.put("events", f"{now},session_state,{st}")
        elif t == "instruments":
            names = [i["instrument"] for i in p.get("instruments", [])
                     if i.get("kind") == "EQUITY" and i.get("tradable")]
            await self.client.subscribe(names)
            self.writer.put("events", f"{now},subscribed,{len(names)} names")
            print(f"Recording {len(names)} names -> configured writer")
        elif t == "book":
            self.counts["book"] += 1
            inst = p["instrument"]
            bids, asks = p.get("bid_levels") or [], p.get("ask_levels") or []
            bids = sorted(bids, key=lambda l: -int(l["price"]))
            asks = sorted(asks, key=lambda l: int(l["price"]))
            sb = sorted(p.get("student_bid_levels") or [], key=lambda l: -int(l["price"]))
            sa = sorted(p.get("student_ask_levels") or [], key=lambda l: int(l["price"]))
            body = (f"{p.get('condition')},"
                    f"{bids[0]['price'] if bids else ''},{bids[0]['size'] if bids else ''},"
                    f"{asks[0]['price'] if asks else ''},{asks[0]['size'] if asks else ''},"
                    f"{lv(bids, 3)},{lv(asks, 3)},{lv(sb)},{lv(sa)}")
            if self.last_book.get(inst) != body:          # only write when something changed
                self.last_book[inst] = body
                self.writer.put("books", f"{now},{p.get('grid_time')},{inst},{body}")
                self.counts["book_written"] += 1
        elif t == "trades":
            inst = p["instrument"]
            for pr in p.get("prints", []):
                self.counts["trade"] += 1
                self.writer.put("trades", f"{now},{p.get('grid_time')},{inst},{pr.get('price')},{pr.get('size')},"
                                f"{pr.get('aggressor_side')},{pr.get('timestamp')},{pr.get('kind')},{pr.get('feed_only', '')}")
        elif t == "mark":
            self.writer.put("marks", f"{now},{p['instrument']},{p.get('sampled_at')},{p.get('value')},{p.get('condition')}")
        elif t == "obligation_state":
            if time.time() - self.last_ob >= 30:
                self.last_ob = time.time()
                for e in p.get("entries", []):
                    self.writer.put("obligation", f"{now},{e['instrument']},{e.get('eligible')},{e.get('qualifying')},"
                                        f"{e.get('spread_compliant')},{e.get('size_compliant')},"
                                        f"{e.get('session_qualifying_seconds')},{e.get('session_eligible_seconds')},"
                                        f"{e.get('in_tier_m')},{e.get('tier_m_qualifying_seconds')},{e.get('tier_m_eligible_seconds')}")
        elif t in ("session_reject",):
            self.writer.put("events", f"{now},{t},{json.dumps(p)[:200].replace(',', ';')}")
            print("Session rejected:", p)

    async def status(self):
        while True:
            await asyncio.sleep(60)
            print(time.strftime("%H:%M:%S"),
                  f"books seen {self.counts['book']:,} written {self.counts['book_written']:,}  "
                  f"prints {self.counts['trade']:,}  lines on disk {self.writer.lines:,}", flush=True)

    async def run(self, url, token):
        asyncio.create_task(self.status())
        backoff = 1
        while True:
            self.client = QTEClient(url, token, self.on_msg)
            try:
                await self.client.connect()
                backoff = 1
                await self.client.run()
            except Exception as e:
                self.writer.put("events", f"{time.time():.3f},error,{repr(e)[:150].replace(',', ';')}")
                print("connection error:", repr(e)[:150])
            self.last_book.clear()
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 15)
