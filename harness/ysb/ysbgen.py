#!/usr/bin/env python3
"""The Yahoo Streaming Benchmark's data, deterministically (harness/ysb/README.md, "Generator").

As YSB's own generator (github.com/yahoo/streaming-benchmarks, data/src/setup/core.clj):
  - 100 campaigns, 10 ads each (1,000 ad ids; YSB partitions its list of ads 10 per campaign), 100 user ids and 100
    page ids, all UUIDs;
  - each event draws its user, page and ad uniformly, ad_type uniformly from {banner, modal, sponsored-search, mail,
    mobile} and event_type uniformly from {view, click, purchase}; ip_address is "1.2.3.4";
  - event_time = the event's emission time in ms at YSB's usual 100,000 events/s (event k at T0 + k * 1000 / RATE ms,
    so 100 events share each millisecond); YSB writes it as a JSON string, so does this generator;
  - the JSON text is YSB's, byte for byte in layout: {"user_id": "...", "page_id": "...", "ad_id": "...", "ad_type":
    "...", "event_type": "...", "event_time": "...", "ip_address": "1.2.3.4"}.
What differs from YSB: the ids and draws come from a seeded counter-based hash (splitmix64 of the event index), not
from Java's / Clojure's unseeded RNG, so every file is reproducible bit for bit on any machine and any Python or numpy
version, and any range of events can be generated on its own (in parallel, or the benchmark's heads and tails only).

One logical sequence of events 0, 1, 2, ...; every stream is a range of it, written as "partition<TAB>json" lines with
partitions round-robin over P (event k of the range to partition k mod P, as the Nexmark gate topic and the taxi trace's
gate-p24). Event times never decrease, so each partition is in event-time order (no record behind its partition's
watermark: the bounded-disorder invariant holds on every stream, as on Nexmark's in-order gate stream).

  every command takes --table A|B (default A): which campaigns table the ad ids come from
  ysbgen.py campaigns OUT.csv               the campaigns table: ad_id,campaign_id (header, 1,000 rows)
  ysbgen.py campaigns-sql OUT.sql           the same as a psql script (CREATE TABLE campaigns, COPY)
  ysbgen.py stream FIRST N PARTS [JOBS]     events FIRST .. FIRST+N-1 on PARTS partitions, to stdout (JOBS processes)
  ysbgen.py sample N CHUNKS K               the first and last K events of each of CHUNKS contiguous chunks of events
                                            0 .. N-1, the chunk index as partition, heads first, then tails (as
                                            harness/trace/convert.py sample: Stage 2's bench.jsonl)
"""
import sys
try:
    import numpy as np
except ImportError:
    np = None

SEED = 20261126
T0_MS = 1767225600000
RATE = 100_000
N_CAMPAIGNS, ADS_PER_CAMPAIGN, N_USERS, N_PAGES = 100, 10, 100, 100
AD_TYPES = ("banner", "modal", "sponsored-search", "mail", "mobile")
EVENT_TYPES = ("view", "click", "purchase")
IP = "1.2.3.4"
M64 = (1 << 64) - 1
GAMMA = 0x9E3779B97F4A7C15

def splitmix64(x):
    x = (x + GAMMA) & M64
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & M64
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & M64
    return x ^ (x >> 31)

def _np_splitmix64(x):
    x = x + np.uint64(GAMMA)
    x = (x ^ (x >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
    x = (x ^ (x >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
    return x ^ (x >> np.uint64(31))

_C = {name: splitmix64(SEED * 64 + j) for j, name in enumerate(("campaign", "ad", "user", "page", "d1", "d2", "d3",
                                                                 "campaign_b", "ad_b"))}

def uuid(kind, i):
    hi, lo = splitmix64(_C[kind] ^ (2 * i)), splitmix64(_C[kind] ^ (2 * i + 1))
    v = (hi << 64) | lo
    v = (v & ~(0xF << 76)) | (0x4 << 76)
    v = (v & ~(0x3 << 62)) | (0x2 << 62)
    h = f"{v:032x}"
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"

CAMPAIGNS = [uuid("campaign", c) for c in range(N_CAMPAIGNS)]
ADS = [uuid("ad", a) for a in range(N_CAMPAIGNS * ADS_PER_CAMPAIGN)]
TABLES = {"A": (CAMPAIGNS, ADS),
          "B": ([uuid("campaign_b", c) for c in range(N_CAMPAIGNS)], [uuid("ad_b", a) for a in range(len(ADS))])}
USERS = [uuid("user", u) for u in range(N_USERS)]
PAGES = [uuid("page", p) for p in range(N_PAGES)]
CAMPAIGN_OF = {ADS[a]: CAMPAIGNS[a // ADS_PER_CAMPAIGN] for a in range(len(ADS))}

def campaign_of(table="A"):
    c, ads = TABLES[table]
    return {ads[a]: c[a // ADS_PER_CAMPAIGN] for a in range(len(ads))}

def _pick(h32, n):
    return (h32 * n) >> 32

def draws(k):
    h1, h2, h3 = (splitmix64(_C[d] ^ k) for d in ("d1", "d2", "d3"))
    return (_pick(h1 & 0xFFFFFFFF, N_USERS), _pick(h1 >> 32, N_PAGES), _pick(h2 & 0xFFFFFFFF, len(ADS)),
            _pick(h3 & 0xFFFFFFFF, len(AD_TYPES)), _pick(h3 >> 32, len(EVENT_TYPES)))

def event_time(k):
    return T0_MS + k * 1000 // RATE

def event(k, table="A"):
    u, p, a, t, e = draws(k)
    return {"user_id": USERS[u], "page_id": PAGES[p], "ad_id": TABLES[table][1][a], "ad_type": AD_TYPES[t],
            "event_type": EVENT_TYPES[e], "event_time": str(event_time(k)), "ip_address": IP}

def line(k, table="A"):
    u, p, a, t, e = draws(k)
    return (f'{{"user_id": "{USERS[u]}", "page_id": "{PAGES[p]}", "ad_id": "{TABLES[table][1][a]}", "ad_type": "{AD_TYPES[t]}", '
            f'"event_type": "{EVENT_TYPES[e]}", "event_time": "{event_time(k)}", "ip_address": "{IP}"}}')

_M32 = np.uint64(0xFFFFFFFF) if np else None
_S32 = np.uint64(32) if np else None
_UP = [f'{{"user_id": "{x}", "page_id": "' for x in USERS]
_PP = [f'{x}", "ad_id": "' for x in PAGES]
_AP = {t: [f'{x}", "ad_type": "' for x in ads] for t, (_, ads) in TABLES.items()}
_TP = [f'{t}", "event_type": "{e}", "event_time": "' for t in AD_TYPES for e in EVENT_TYPES]
_SUF = f'", "ip_address": "{IP}"}}\n'

def _np_pick(h32, n):
    return ((h32 * np.uint64(n)) >> _S32).astype(np.int64)

_PURE = False

def chunk(first, n, parts, base, label=None, table="A"):
    if np is not None and not _PURE:
        k = np.arange(first, first + n, dtype=np.uint64)
        h1 = _np_splitmix64(k ^ np.uint64(_C["d1"]))
        h2 = _np_splitmix64(k ^ np.uint64(_C["d2"]))
        h3 = _np_splitmix64(k ^ np.uint64(_C["d3"]))
        u = _np_pick(h1 & _M32, N_USERS).tolist(); p = _np_pick(h1 >> _S32, N_PAGES).tolist()
        a = _np_pick(h2 & _M32, len(ADS)).tolist()
        tp = (_np_pick(h3 & _M32, len(AD_TYPES)) * len(EVENT_TYPES) + _np_pick(h3 >> _S32, len(EVENT_TYPES))).tolist()
    else:
        d = [draws(kk) for kk in range(first, first + n)]
        u = [x[0] for x in d]; p = [x[1] for x in d]; a = [x[2] for x in d]
        tp = [x[3] * len(EVENT_TYPES) + x[4] for x in d]
    ks = range(first, first + n)
    pre = [f"{x}\t" for x in range(parts)] if label is None else [f"{label}\t"] * parts
    ts = {}
    out = []; AP = _AP[table]
    for i, kk in enumerate(ks):
        t = T0_MS + kk * 1000 // RATE
        s = ts.get(t)
        if s is None:
            s = ts[t] = str(t)
        out.append(pre[(kk - base) % parts] + _UP[u[i]] + _PP[p[i]] + AP[a[i]] + _TP[tp[i]] + s + _SUF)
    return "".join(out)

def _chunk_args(x):
    return chunk(*x)

def stream(first, n, parts, out=sys.stdout, jobs=1, size=250_000, table="A"):
    pieces = [(f, min(size, first + n - f), parts, first, None, table) for f in range(first, first + n, size)]
    if jobs <= 1:
        for x in pieces:
            out.write(chunk(*x))
        return
    import multiprocessing as mp
    with mp.get_context("fork").Pool(jobs) as pool:
        for s in pool.imap(_chunk_args, pieces, chunksize=1):
            out.write(s)

def sample(n, chunks, k, out=sys.stdout, table="A"):
    size = n // chunks
    for c in range(chunks):
        out.write(chunk(c * size, k, 1, 0, label=c, table=table))
    for c in range(chunks):
        out.write(chunk(c * size + size - k, k, 1, 0, label=c, table=table))

def campaigns_csv(path, table="A"):
    m = campaign_of(table)
    with open(path, "w") as o:
        o.write("ad_id,campaign_id\n")
        for ad in TABLES[table][1]:
            o.write(f"{ad},{m[ad]}\n")

def campaigns_sql(path, table="A"):
    m = campaign_of(table)
    with open(path, "w") as o:
        o.write("-- YSB's ad -> campaign map (harness/ysb/ysbgen.py): 1,000 ads, 10 per campaign, 100 campaigns\n"
                "DROP TABLE IF EXISTS campaigns;\n"
                "CREATE TABLE campaigns (ad_id VARCHAR(36) PRIMARY KEY, campaign_id VARCHAR(36) NOT NULL);\n"
                "COPY campaigns (ad_id, campaign_id) FROM stdin WITH (FORMAT csv);\n")
        for ad in TABLES[table][1]:
            o.write(f"{ad},{m[ad]}\n")
        o.write("\\.\nANALYZE campaigns;\n")

if __name__ == "__main__":
    a = sys.argv[1:]; tb = "A"
    if "--table" in a:
        i = a.index("--table"); tb = a[i + 1]; del a[i:i + 2]
    if a[0] == "campaigns":
        campaigns_csv(a[1], tb)
    elif a[0] == "campaigns-sql":
        campaigns_sql(a[1], tb)
    elif a[0] == "stream":
        out = open(sys.stdout.fileno(), "w", buffering=1 << 22, closefd=False)
        stream(int(a[1]), int(a[2]), int(a[3]), out, int(a[4]) if len(a) > 4 else 1, table=tb)
        out.flush()
    elif a[0] == "sample":
        sample(int(a[1]), int(a[2]), int(a[3]), table=tb)
    else:
        sys.exit(__doc__)
