import asyncio
import csv
import gzip
import json
import pytest
from qte_mm import client
from qte_mm.recorder import Recorder,Writer

def test_rolling_limiter_counts_attempts_and_boundary_expiry(monkeypatch):
    now=[1000.0]
    monkeypatch.setattr(client.time,"monotonic",lambda:now[0])
    limiter=client.RateLimiter(per_sec=2,per_min=3)
    assert limiter.allow() and limiter.allow() and not limiter.allow()
    now[0]+=1
    assert limiter.allow() and not limiter.allow()
    now[0]+=60
    assert limiter.allow(2)

def test_client_wire_units_and_failed_send():
    class Socket:
        def __init__(self): self.messages=[]
        async def send(self,text): self.messages.append(json.loads(text))
    async def scenario():
        c=client.QTEClient("offline","not-a-real-token",None)
        c.ws=Socket()
        assert await c.new_limit("test","TEST","BUY",99920000,100)
        message=c.ws.messages[0]
        assert message["version"]=="0.x" and message["type"]=="new"
        assert message["payload"]["price"]=="99920000" and message["payload"]["size"]=="100"
        class Broken:
            async def send(self,text): raise OSError("fixture")
        c.ws=Broken()
        assert not await c.cancel("TEST","BUY",99920000)
    asyncio.run(scenario())

def test_recorder_deduplicates_book_and_closes_gzip_on_stop(tmp_path):
    writer=Writer(tmp_path)
    writer.start()
    recorder=Recorder(writer)
    message={"instrument":"TEST","condition":"LIVE","grid_time":"1000",
             "bid_levels":[{"price":"99900000","size":"100"}],
             "ask_levels":[{"price":"100100000","size":"100"}]}
    async def scenario():
        await recorder.on_msg("session_state",{"state":"OPEN","session_date":"2026-10-30"},None)
        await recorder.on_msg("book",message,None)
        await recorder.on_msg("book",message,None)
        await recorder.on_msg("trades",{"instrument":"TEST","grid_time":"1000","prints":[
            {"price":"99920000","size":"10","aggressor_side":"SELL","kind":"TRADE_BASED_MATCH","timestamp":"1000"}]},None)
    try:
        asyncio.run(scenario())
    finally:
        writer.put("__stop__","")
        writer.join(timeout=5)
    assert not writer.is_alive() and not writer.files
    assert recorder.counts=={"book":2,"trade":1,"book_written":1}
    books=list((tmp_path/"2026-10-30").glob("books_*.csv.gz"))
    assert len(books)==1
    with gzip.open(books[0],"rt",newline="") as fh:
        rows=list(csv.DictReader(fh))
    assert len(rows)==1 and rows[0]["inst"]=="TEST"

def test_import_and_constructor_ignore_environment_and_local_state(tmp_path,monkeypatch):
    from qte_mm import bot
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("QUOTE_NOTIONAL","999999")
    (tmp_path/"bot_state.json").write_text('{"cap_est":{"SHOULD_NOT_LOAD":5}}')
    bot.configure()
    instance=bot.Bot()
    assert bot.CFG["QUOTE_NOTIONAL"]==25000 and not instance.cap_est
    assert sorted(p.name for p in tmp_path.iterdir())==["bot_state.json"]

def test_writer_closes_previous_day_before_rotating(tmp_path):
    writer=Writer(tmp_path)
    writer.start()
    try:
        writer.set_day("2026-10-30")
        writer.put("events","1,fixture,one")
        writer.set_day("2026-11-02")
        writer.put("events","2,fixture,two")
    finally:
        writer.put("__stop__","")
        writer.join(timeout=5)
    assert not writer.is_alive() and not writer.files and writer.lines==2
    for day in ("2026-10-30","2026-11-02"):
        paths=list((tmp_path/day).glob("events_*.csv.gz"))
        assert len(paths)==1
        with gzip.open(paths[0],"rt") as fh:
            assert len(fh.readlines())==2

def test_writer_surfaces_disk_failure_at_shutdown(tmp_path):
    path=tmp_path/"not-a-directory"
    path.write_text("fixture")
    writer=Writer(path)
    writer.start()
    writer.put("books","fixture")
    with pytest.raises(RuntimeError,match="writer failed"):
        writer.stop()
    assert writer.error is not None and not writer.files
