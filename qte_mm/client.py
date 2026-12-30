"""
Minimal client for the Queen's Tower Exchange gateway.

Wire format (reverse-engineered from the official console, contract 0.x):
  every message is JSON text:  {"version": "0.x", "type": <str>, "payload": {...}}
  - field names are snake_case
  - int64 values arrive as strings; prices/money are integers in 1e-6 dollars
    (tick_size "10000" = $0.01, equity "30000000000000" = $30M)
  - enums are sent by name ("BUY", "LIMIT", "INSTRUMENT_TRADING", ...)

Outbound types: auth, subscribe, unsubscribe, resume, account_query,
                new, cancel, amend, mass_cancel
Inbound types:  session_ack, session_reject, calendar, instruments, session_state,
                book, trades, mark, official_close, accepted, reject, execution,
                order_state, order_cancelled, order_snapshot, account_state,
                account_summary, obligation_state, risk_notice, resume_ack, ...
"""
import asyncio
import json
import os
import time
from pathlib import Path

# Optional websockets dependency is imported only by connect().

PX = 1_000_000  # integer price units per dollar
VERSION = "0.x"


def load_env(path=None):
    path = Path(path or Path(__file__).with_name(".env"))
    if path.exists():
        for line in path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


def env(type_, payload):
    return json.dumps({"version": VERSION, "type": type_, "payload": payload})


class RateLimiter:
    """Stay well under the exchange caps: 17,280 msgs / rolling 60 s and 800 / s.
    Rejected messages also count, so we budget conservatively."""

    def __init__(self, per_sec=300, per_min=12000):
        self.per_sec, self.per_min = per_sec, per_min
        self.sent = []  # timestamps

    def allow(self, n=1):
        now = time.monotonic()
        self.sent = [t for t in self.sent if now - t < 60]
        last_sec = sum(1 for t in self.sent if now - t < 1)
        if len(self.sent) + n > self.per_min or last_sec + n > self.per_sec:
            return False
        self.sent.extend([now] * n)
        return True


class QTEClient:
    def __init__(self, url, token, on_message, log=print):
        self.url, self.token, self.on_message, self.log = url, token, on_message, log
        self.ws = None
        self.limiter = RateLimiter()
        self._ref = 0

    def next_ref(self, prefix="r"):
        self._ref += 1
        return f"{prefix}-{int(time.time())}-{self._ref}"

    async def connect(self):
        import websockets
        self.ws = await websockets.connect(self.url, max_size=None, ping_interval=20)
        await self.ws.send(env("auth", {"token": self.token}))

    async def run(self):
        async for raw in self.ws:
            try:
                msg = json.loads(raw)
            except Exception:
                self.log("bad json:", raw[:200])
                continue
            await self.on_message(msg.get("type"), msg.get("payload") or {}, msg)

    async def send(self, type_, payload, force=False):
        """force=True bypasses our own limiter (used only for mass_cancel)."""
        if not force and not self.limiter.allow():
            return False
        try:
            await self.ws.send(env(type_, payload))
        except Exception:
            return False          # socket just dropped; the reconnect loop will take over
        return True

    # ---- requests ----
    async def subscribe(self, instruments):
        return await self.send("subscribe", {"instruments": list(instruments)}, force=True)

    async def account_query(self):
        return await self.send("account_query", {"request_ref": self.next_ref("acct")})

    async def new_limit(self, strat_id, instrument, side, price, size):
        return await self.send("new", {
            "request_ref": self.next_ref("n"), "strat_id": strat_id, "instrument": instrument,
            "side": side, "order_type": "LIMIT", "price": str(price), "size": str(size)})

    async def cancel(self, instrument, side, price):
        return await self.send("cancel", {
            "request_ref": self.next_ref("c"), "instrument": instrument,
            "side": side, "price": str(price)})

    async def amend(self, instrument, side, price, new_price, new_size):
        return await self.send("amend", {
            "request_ref": self.next_ref("a"), "instrument": instrument, "side": side,
            "price": str(price), "new_price": str(new_price), "new_size": str(new_size)})

    async def mass_cancel(self):
        return await self.send("mass_cancel", {"request_ref": self.next_ref("mc")}, force=True)
