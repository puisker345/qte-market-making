import asyncio
import csv
import gzip
import json
from pathlib import Path
import pytest
from qte_mm.replay import read_rows,replay

def write_data(root,books,trades):
    root.mkdir(exist_ok=True)
    meta={"start_ts":1000.0,"end_ts":1004.0,"hour":"00",
          "instruments":{"TEST":{"tick_size":10000,"round_lot":100,"cap_usd":750000}}}
    (root/"metadata.json").write_text(json.dumps(meta),encoding="utf-8")
    for kind,rows in [("books",books),("trades",trades)]:
        with gzip.open(root/(kind+"_00.csv.gz"),"wt",newline="") as fh:
            fields=list(rows[0]) if rows else ["recv_ts"]
            writer=csv.DictWriter(fh,fieldnames=fields)
            writer.writeheader();writer.writerows(rows)
    return root

def book(t):
    return {"recv_ts":t,"inst":"TEST","condition":"LIVE",
            "wall_bids":"99900000:10000|99890000:10000","wall_asks":"100100000:10000|100110000:10000",
            "stud_bids":"","stud_asks":""}

def trade(t,price,side):
    return {"recv_ts":t,"inst":"TEST","price":price,"size":20,"aggressor":side,"kind":"TRADE_BASED_MATCH"}

def test_manual_round_trip_including_maker_rebate(tmp_path):
    data=write_data(tmp_path,[book(1000),book(1003)],
                    [trade(1000.5,99920000,"SELL"),trade(1001,100080000,"BUY")])
    result=asyncio.run(replay(data))
    assert result["positions"]["TEST"]==0
    assert result["cash"]==pytest.approx(1.60)
    assert result["fees_unrounded"]==pytest.approx(-.04)
    assert result["pnl_unrounded"]==pytest.approx(1.64)
    assert result["counts"]["fill_MAKER"]==2

def test_no_prints_produce_no_fills_and_zero_pnl(tmp_path):
    data=write_data(tmp_path,[book(1000),book(1003)],[])
    result=asyncio.run(replay(data))
    assert all(q==0 for q in result["positions"].values())
    assert result["pnl_unrounded"]==0
    assert not result["counts"].get("fill_MAKER",0)

def test_recorded_sample_repeats_exactly():
    first=asyncio.run(replay())
    second=asyncio.run(replay())
    assert first==second
    assert first["md_rows"]>0 and first["counts"].get("fill_MAKER",0)>0

def test_empty_truncated_and_unsorted_inputs_fail(tmp_path):
    data=write_data(tmp_path,[book(1003),book(1000)],[])
    with pytest.raises(ValueError,match="not ordered"):
        list(read_rows(data,["00"]))
    with pytest.raises(ValueError):
        asyncio.run(replay(data,latency_ms=-1))
    write_data(tmp_path,[],[])
    with pytest.raises(ValueError,match="empty"):
        asyncio.run(replay(data))

def test_historical_quote_control_is_explicit():
    corrected=asyncio.run(replay())
    control=asyncio.run(replay(variant="historical-quotes"))
    assert corrected["candidate"]=="corrected"
    assert control["candidate"]=="historical-quotes"
    assert corrected["md_rows"]==control["md_rows"]

def test_declared_end_excludes_later_market_rows(tmp_path):
    data=write_data(tmp_path,[book(1000),book(1005)],[])
    result=asyncio.run(replay(data))
    assert result["md_rows"]==1
