import ast
import hashlib
import json
from pathlib import Path
from qte_mm.loader import ROOT
from qte_mm.demo import run

def test_preserved_originals_and_sample_match_recorded_fingerprints():
    record=json.loads((ROOT/"history"/"provenance.json").read_text())
    for entry in record["preserved_files"]:
        assert hashlib.sha256((ROOT/entry["path"]).read_bytes()).hexdigest()==entry["sha256"]
    sample=json.loads((ROOT/"data"/"sample"/"metadata.json").read_text())
    for entry in sample["source_files"]:
        assert hashlib.sha256((ROOT/"data"/"sample"/entry["name"]).read_bytes()).hexdigest()==entry["sample_sha256"]

def test_unchanged_core_methods_retain_original_ast():
    original=ast.parse((ROOT/"history"/"originals"/"mm_bot.py").read_text(encoding="utf-8"))
    current=ast.parse((ROOT/"qte_mm"/"bot.py").read_text(encoding="utf-8"))
    def methods(tree):
        cls=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=="Bot")
        return {n.name:n for n in cls.body if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef))}
    before,after=methods(original),methods(current)
    documented_changes={"__init__","target_quotes","backup_send","backup_event","do_amend",
                        "on_msg","on_reject","on_order_state","load_experiment","save_own_orders"}
    assert len(after)>=25
    for name,node in after.items():
        if name not in documented_changes:
            assert ast.dump(node)==ast.dump(before[name]),name

def test_failure_demo_repeats_and_exposes_original_failures():
    first=run()
    assert first==run()
    assert first["rejected_amend"]["historical"]["size_after_reject"]==200
    assert first["rejected_amend"]["corrected"]["size_after_reject"]==100
    old=first["quote_direction"]["historical"]
    new=first["quote_direction"]["corrected"]
    assert old[-1]["bid_usd"]>old[1]["bid_usd"]
    assert new[-1]["bid_usd"]<new[1]["bid_usd"]
