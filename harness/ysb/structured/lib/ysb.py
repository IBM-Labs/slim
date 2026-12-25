import os
from pathlib import Path

_MAP = None

def campaigns():
    global _MAP
    if _MAP is None:
        f = Path(os.environ.get("YSB_CAMPAIGNS") or Path(__file__).with_name("campaigns.csv"))
        _MAP = dict(l.rstrip("\n").split(",") for l in f.read_text().splitlines()[1:] if l.strip())
    return _MAP
