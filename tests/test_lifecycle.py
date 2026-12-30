"""Actual async handlers with a fake transport; no gateway or environment files."""
import asyncio
from types import SimpleNamespace
import pytest
from qte_mm import bot as m

class Client:
    ws=True
    def __init__(self,ok=True):
        self.i=0
        self.sent=[]
        self.ok=ok
    def next_ref(self,prefix="r"):
        self.i+=1
        return prefix+str(self.i)
    async def send(self,kind,payload,force=False):
        self.sent.append((kind,payload,force))
        return self.ok

def make():
    m.configure(overrides={"DRY_RUN":False})
    client=Client()
    bot=m.Bot(client)
    bot.tick["TEST"]=10000
    bot.lot["TEST"]=1
    bot.wall["TEST"]=(99900000,100100000)
    bot.mark["TEST"]=100000000
    return bot,client

def run(fn):
    return asyncio.run(fn())

def test_new_acknowledgement_and_failed_send():
    async def scenario():
        bot,client=make()
        await bot.do_new("TEST","BUY",99920000,100)
        order=bot.orders["TEST","BUY"]
        assert order.state=="pending_new"
        await bot.on_msg("accepted",{"request_ref":order.ref},None)
        assert order.state=="live" and order.size==100
        client.ok=False
        await bot.do_new("TEST","SELL",100080000,100)
        assert ("TEST","SELL") not in bot.orders
    run(scenario)

def test_rejected_new_and_late_reject_do_not_remove_replacement():
    async def scenario():
        bot,_=make()
        await bot.do_new("TEST","BUY",99920000,100)
        old=bot.orders["TEST","BUY"].ref
        await bot.do_new("TEST","BUY",99930000,100)
        current=bot.orders["TEST","BUY"]
        await bot.on_reject({"request_ref":old,"reason_code":"DUPLICATE_ORDER_AT_LEVEL"})
        assert bot.orders["TEST","BUY"] is current
        await bot.on_reject({"request_ref":current.ref,"reason_code":"INVALID_SIZE"})
        assert ("TEST","BUY") not in bot.orders
    run(scenario)

def test_rejected_amend_preserves_confirmed_size():
    async def scenario():
        bot,_=make()
        order=m.Order(99920000,100,"live",None)
        bot.orders["TEST","BUY"]=order
        await bot.do_amend("TEST","BUY",order,99930000,200)
        await bot.on_reject({"request_ref":order.ref,"reason_code":"INVALID_SIZE"})
        assert order.state=="live" and order.price==99920000 and order.size==100
    run(scenario)

def test_amend_commits_size_only_after_acknowledgement():
    async def scenario():
        bot,_=make()
        order=m.Order(99920000,100,"live",None)
        bot.orders["TEST","BUY"]=order
        await bot.do_amend("TEST","BUY",order,99930000,200)
        assert order.size==100
        await bot.on_msg("accepted",{"request_ref":order.ref},None)
        assert order.price==99930000 and order.size==200 and order.state=="live"
    run(scenario)

def test_rejected_backup_amend_preserves_confirmed_size():
    async def scenario():
        bot,_=make()
        order=m.Order(99910000,100,"live",None)
        bot.backups["TEST","BUY"]=order
        await bot.backup_send("amend","TEST","BUY",99920000,200,order)
        assert await bot.backup_event("reject",{"request_ref":order.ref,"reason_code":"INVALID_SIZE"})
        assert order.price==99910000 and order.size==100 and order.state=="live"
    run(scenario)

def test_acknowledged_primary_and_backup_refs_are_released():
    async def scenario():
        bot,_=make()
        await bot.do_new("TEST","BUY",99920000,100)
        order=bot.orders["TEST","BUY"]
        await bot.on_msg("accepted",{"request_ref":order.ref},None)
        await bot.backup_send("new","TEST","SELL",100090000,100,None)
        backup=bot.backups["TEST","SELL"]
        await bot.backup_event("accepted",{"request_ref":backup.ref})
        assert not bot.refs and not bot.brefs
    run(scenario)

def test_partial_and_full_execution_update_inventory():
    async def scenario():
        bot,_=make()
        bot.orders["TEST","BUY"]=m.Order(99920000,100,"live",None)
        await bot.on_msg("execution",{"instrument":"TEST","side":"BUY","fill_size":"30",
                         "fill_price":"99920000","order_price":"99920000","remaining_size":"70","liquidity":"MAKER"},None)
        assert bot.pos["TEST"]==30 and bot.orders["TEST","BUY"].size==70
        await bot.on_msg("execution",{"instrument":"TEST","side":"BUY","fill_size":"70",
                         "fill_price":"99920000","order_price":"99920000","remaining_size":"0","liquidity":"MAKER"},None)
        assert bot.pos["TEST"]==100 and ("TEST","BUY") not in bot.orders
    run(scenario)

def test_cancel_confirmation_and_old_zombie_purge():
    async def scenario():
        bot,_=make()
        order=m.Order(99930000,100,"live",None)
        bot.orders["TEST","BUY"]=order
        bot.zombies["TEST","BUY"]={99910000:0}
        await bot.on_order_state({"instrument":"TEST","side":"BUY","price":"99910000","remaining_size":"0","state":"PURGED"})
        assert bot.orders["TEST","BUY"] is order
        await bot.do_cancel("TEST","BUY",order)
        assert order.state=="pending_cancel"
        await bot.on_msg("order_cancelled",{"instrument":"TEST","side":"BUY","price":"99930000","reason_code":"CANCEL_REQUEST"},None)
        assert ("TEST","BUY") not in bot.orders
    run(scenario)

def test_other_strategy_order_is_not_adopted():
    async def scenario():
        bot,_=make()
        await bot.on_order_state({"strat_id":"another-strategy","instrument":"TEST","side":"BUY",
                                  "price":"99920000","remaining_size":"100","state":"LIVE"})
        assert not bot.orders
    run(scenario)

def test_fill_during_rejected_amend_retains_actual_remaining_quantity():
    async def scenario():
        bot,_=make()
        order=m.Order(99920000,100,"live",None)
        bot.orders["TEST","BUY"]=order
        await bot.do_amend("TEST","BUY",order,99930000,200)
        await bot.on_msg("execution",{"instrument":"TEST","side":"BUY","fill_size":"30",
                         "fill_price":"99920000","order_price":"99920000","remaining_size":"70","liquidity":"MAKER"},None)
        await bot.on_reject({"request_ref":order.ref,"reason_code":"INVALID_SIZE"})
        assert order.size==70 and bot.pos["TEST"]==30
    run(scenario)

def test_backup_fill_does_not_change_primary_remaining_size():
    async def scenario():
        bot,_=make()
        primary=m.Order(99920000,100,"live",None)
        backup=m.Order(99910000,100,"live",None)
        bot.orders["TEST","BUY"]=primary
        bot.backups["TEST","BUY"]=backup
        await bot.on_msg("execution",{"instrument":"TEST","side":"BUY","fill_size":"20",
                         "fill_price":"99910000","order_price":"99910000","remaining_size":"80","liquidity":"MAKER"},None)
        assert primary.size==100 and backup.size==80 and bot.pos["TEST"]==20
    run(scenario)
