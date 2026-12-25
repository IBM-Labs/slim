import datetime, json

E = datetime.datetime(1970, 1, 1)

def ms(t):
    w, _, f = t.partition(".")
    return int((datetime.datetime.strptime(w, "%Y-%m-%d %H:%M:%S") - E).total_seconds()) * 1000 + int((f + "000")[:3])

def ts(m):
    d = E + datetime.timedelta(milliseconds=m)
    s = d.strftime("%Y-%m-%d %H:%M:%S")
    f = f"{m % 1000:03d}".rstrip("0")
    return s + ("." + f if f else "")

def load(path, limit=None):
    out = []
    with open(path) as f:
        for i, line in enumerate(f):
            if limit is not None and i >= limit:
                break
            out.append(json.loads(line))
    return out

def canon(row):
    return json.dumps(row, sort_keys=True, separators=(",", ":"))
