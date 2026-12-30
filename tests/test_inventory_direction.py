"""Evaluate original Bot methods offline, without importing gateway/startup code."""
from pathlib import Path
import ast
from collections import defaultdict, deque
import collections
import logging
import math
import time
from types import SimpleNamespace

import pytest

from qte_mm import bot as module
Bot=module.Bot
ns=module.__dict__

def make(position=0,width=20,cap=750000,group=None):
    bot=Bot.__new__(Bot)
    bot.tick={'TEST':10000}
    bot.lot={'TEST':1}
    wb=100_000_000-(width//2)*10000
    bot.wall={'TEST':(wb,wb+width*10000)}
    bot.mark={'TEST':(2*wb+width*10000)//2}
    bot.pos=defaultdict(int,TEST=position)
    bot.orders={}
    bot.notional=defaultdict(lambda:ns['CFG']['QUOTE_NOTIONAL'])
    bot.cap_est={'TEST':cap}
    bot.exp_assign={'TEST':'test'} if group else {}
    bot.exp_params={'test':group} if group else {}
    bot.vol_ew={}
    bot.sessions=[]
    bot.hedge_pos=defaultdict(int)
    bot.cush_used={}
    bot.obligation={}
    bot.ex_net=bot.ex_gross=None
    return bot


def test_original_counterexample_now_quotes_towards_reducing_inventory():
    quotes=[make(position).target_quotes('TEST') for position in (-200,0,200)]
    assert quotes[0]['BUY'][0]>=quotes[1]['BUY'][0]>=quotes[2]['BUY'][0]
    assert quotes[0]['SELL'][0]>=quotes[1]['SELL'][0]>=quotes[2]['SELL'][0]
    assert quotes[2]['BUY'][0]<quotes[1]['BUY'][0]
    assert quotes[0]['SELL'][0]>quotes[1]['SELL'][0]


GROUPS=[{}, {'SPREAD_FRAC':0.5,'CUSH_MAX_FRAC':0.25},
        {'SPREAD_FRAC':0.5,'CUSH_MAX_FRAC':0.25,'UNWIND':1.3,'MIN_EDGE_FRAC':0.5},
        {'NEAR_CAP_MID':True,'SPREAD_FRAC':0.8,'CUSH_MAX_FRAC':0.1}]


@pytest.mark.parametrize('group',GROUPS)
@pytest.mark.parametrize('cap',[50000,150000,750000])
@pytest.mark.parametrize('width',[3,4,5,10,20,35,50])
@pytest.mark.parametrize('phase',[0.0,0.5,1.0])
def test_quotes_stay_in_band_and_move_monotonically_with_inventory(group,cap,width,phase):
    previous={}
    observed_quotes=0
    for position in range(-int(cap/100*.79),int(cap/100*.79)+1,max(1,int(cap/100/80))):
        bot=make(position,width,cap,group)
        bot.close_phase=lambda:phase
        quote=bot.target_quotes('TEST')
        if not quote:
            continue
        observed_quotes+=1
        wb,wa=bot.wall['TEST']
        for side,(price,size) in quote.items():
            assert wb<price<wa
            assert price % bot.tick['TEST']==0
            assert size>0 and isinstance(size,int)
            signed_size=size if side=='BUY' else -size
            assert abs(position+signed_size)*bot.mark['TEST']/1_000_000<=cap
            if side in previous:
                assert price<=previous[side], (position,side,price,previous[side],cap,width,group)
            previous[side]=price
        if 'BUY' in quote and 'SELL' in quote:
            assert quote['BUY'][0]<quote['SELL'][0]
    assert observed_quotes>0


def test_reducing_quote_can_reach_mid_without_retreating_at_near_cap_boundary():
    more_short=make(-353,width=10,cap=50000,group={'NEAR_CAP_MID':True}).target_quotes('TEST')
    less_short=make(-347,width=10,cap=50000,group={'NEAR_CAP_MID':True}).target_quotes('TEST')
    assert more_short['BUY'][0]>=less_short['BUY'][0]
    assert more_short['BUY'][0]==100_000_000
