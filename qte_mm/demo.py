"""Deterministic reproductions of quote-direction and amendment-state failures."""
import asyncio
import json
from .loader import load_bot,restore_method

class Client:
    def __init__(self): self.ref=0
    def next_ref(self,prefix="r"):
        self.ref+=1
        return prefix+str(self.ref)
    async def send(self,*args,**kwargs): return True

def quote_example(variant):
    m=load_bot(variant)
    rows=[]
    for position in (-200,0,200):
        bot=m.Bot()
        bot.tick["TEST"]=10000
        bot.lot["TEST"]=1
        bot.wall["TEST"]=(99900000,100100000)
        bot.mark["TEST"]=100000000
        bot.cap_est["TEST"]=750000
        bot.pos["TEST"]=position
        quote=bot.target_quotes("TEST")
        rows.append({"position_shares":position,
                     "bid_usd":quote["BUY"][0]/1e6,"ask_usd":quote["SELL"][0]/1e6})
    return rows

async def amendment_example(historical=False):
    m=load_bot(overrides={"DRY_RUN":False})
    if historical:
        restore_method(m,"do_amend")
        restore_method(m,"on_reject")
    bot=m.Bot(Client())
    order=m.Order(99920000,100,"live",None)
    bot.orders["TEST","BUY"]=order
    await bot.do_amend("TEST","BUY",order,99930000,200)
    await bot.on_reject({"request_ref":order.ref,"reason_code":"INVALID_SIZE"})
    return {"confirmed_size_before":100,"requested_size":200,"size_after_reject":order.size,
            "price_after_reject_usd":order.price/1e6}

def run():
    return {"scope":"Later synthetic offline failure reproductions, not live performance.",
            "quote_direction":{"historical":quote_example("historical-quotes"),
                               "corrected":quote_example("corrected")},
            "rejected_amend":{"historical":asyncio.run(amendment_example(True)),
                              "corrected":asyncio.run(amendment_example(False))}}

if __name__=="__main__":
    print(json.dumps(run(),indent=2))
