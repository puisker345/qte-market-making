"""Isolate config/clock state and optionally restore only the historical quote rules."""
from pathlib import Path
import ast
import importlib.util

ROOT=Path(__file__).resolve().parents[1]

def load_bot(variant="corrected",overrides=None):
    if variant not in {"corrected","historical-quotes"}:
        raise ValueError("Unknown candidate")
    spec=importlib.util.spec_from_file_location("qte_mm._offline_candidate",ROOT/"qte_mm"/"bot.py")
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.configure(overrides=overrides)
    if variant=="historical-quotes":
        restore_method(module,"target_quotes")
    return module

def restore_method(module,name):
    """Restore one historical method for a controlled offline failure reproduction."""
    tree=ast.parse((ROOT/"history"/"originals"/"mm_bot.py").read_text(encoding="utf-8"))
    cls=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=="Bot")
    method=next(n for n in cls.body if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)) and n.name==name)
    exec(compile(ast.Module(body=[method],type_ignores=[]),"historical_method","exec"),module.__dict__)
    setattr(module.Bot,name,module.__dict__[name])
