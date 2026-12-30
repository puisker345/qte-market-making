"""Feed synthetic messages through the original recorder and queued gzip writer."""
import argparse
import asyncio
import json
from pathlib import Path
from .recorder import Recorder,Writer

async def messages(recorder):
    await recorder.on_msg("session_state",{"state":"OPEN","session_date":"2026-10-30"},None)
    book={"instrument":"TEST","condition":"LIVE","grid_time":"1000",
          "bid_levels":[{"price":"99900000","size":"100"}],
          "ask_levels":[{"price":"100100000","size":"100"}]}
    await recorder.on_msg("book",book,None)
    await recorder.on_msg("book",book,None)
    await recorder.on_msg("trades",{"instrument":"TEST","grid_time":"1000","prints":[
        {"price":"99920000","size":"10","aggressor_side":"SELL","kind":"TRADE_BASED_MATCH","timestamp":"1000"}]},None)

def record(root):
    writer=Writer(root)
    writer.start()
    recorder=Recorder(writer)
    try:
        asyncio.run(messages(recorder))
    finally:
        writer.stop()
    return {"scope":"Synthetic recording; no gateway connection.",
            "counts":recorder.counts,"rows_written":writer.lines,"files_closed":not writer.files}

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out",type=Path,default=Path("results/local/recording"))
    args=parser.parse_args()
    print(json.dumps(record(args.out),indent=2))
