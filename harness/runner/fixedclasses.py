#!/usr/bin/env python3
"""The scaffold's fixed classes (Plumbing and the OwnedState helper): a job may use them but not change them.

A job's jar must contain every pinned fixed class (/opt/exp2/gate/fixed-classes.sha256, written at VM setup from the
scaffold built as the agent builds it; env BS_FIXED_CLASSES overrides the path) with its pinned hash, and no other
class of a fixed class's exact name: exp2/candidate/Plumbing.class, exp2/candidate/OwnedState.class and their inner
classes (NAME$....class). Agent classes whose names only begin like a fixed class (OwnedStateCodec, PlumbingUtil) are
the agent's own. A job's sources keep the fixed sources at their place with the scaffold's content
(src/main/java/exp2/candidate/Plumbing.java = SCAFFOLD/agent-env/Plumbing.java, .../OwnedState.java =
SCAFFOLD/common/src/main/java/exp2/candidate/OwnedState.java); the code scan (codescan.py) skips a fixed source only
there and only with that hash, so that no code hides in a file named like a fixed one.

usage: fixedclasses.py check JAR [--src SRC_DIR] [--scaffold DIR | --sources FILE] [--hashes FILE]
           -> "PLUMBING OK" (exit 0) or "PLUMBING MODIFIED: ..." (exit 1)
       fixedclasses.py pin JAR            -> sha256 lines of the jar's fixed classes (for fixed-classes.sha256)
       fixedclasses.py sources SCAFFOLD   -> sha256 lines of the fixed sources (for a copy of the check without the
                                             scaffold, e.g. the agent's ~/work/checks/fixed-sources.sha256)"""
import hashlib, os, re, sys, zipfile
from pathlib import Path

FIXED_CLASS = re.compile(r"^exp2/candidate/(Plumbing|OwnedState)(\$[^/]*)?\.class$")
FIXED_NAMES = ("Plumbing.java", "OwnedState.java")
FIXED_SOURCES = {"main/java/exp2/candidate/Plumbing.java": "agent-env/Plumbing.java",
                 "main/java/exp2/candidate/OwnedState.java": "common/src/main/java/exp2/candidate/OwnedState.java"}
HASHES = os.environ.get("BS_FIXED_CLASSES", "/opt/exp2/gate/fixed-classes.sha256")

def is_fixed_class(name):
    return FIXED_CLASS.match(name) is not None

def sha(b):
    return hashlib.sha256(b).hexdigest()

def read_pins(path):
    out = {}
    for l in Path(path).read_text().splitlines():
        if l.strip():
            h, n = l.split(None, 1)
            out[n.strip().lstrip("*")] = h
    return out

def check_jar(jar, hashes=HASHES):
    want = read_pins(hashes)
    z = zipfile.ZipFile(jar); names = set(z.namelist())
    bad = [f"{n} missing" for n in sorted(want) if n not in names]
    bad += [f"{n} changed" for n in sorted(want) if n in names and sha(z.read(n)) != want[n]]
    bad += [f"{n} not pinned" for n in sorted(names) if is_fixed_class(n) and n not in want]
    return bad

def source_pins(where):
    p = Path(where)
    if not p.exists():
        return None
    if p.is_dir():
        common = Path(os.environ.get("BS_COMMON_SCAFFOLD") or Path(__file__).resolve().parents[2] / "scaffold")
        return {rel: sha(((p / s) if (p / s).exists() else (common / s)).read_bytes())
                for rel, s in FIXED_SOURCES.items() if (p / s).exists() or (common / s).exists()}
    return read_pins(p)

def default_source_pins(here=None):
    for f in ([Path(here) / "fixed-sources.sha256"] if here else []) + [Path(__file__).with_name("fixed-sources.sha256")]:
        if f.exists():
            return source_pins(f)
    sc = Path(os.environ.get("BS_SCAFFOLD") or Path(__file__).resolve().parents[2] / "scaffold")
    return source_pins(sc) if sc.is_dir() else None

def check_sources(src, pins):
    src = Path(src); bad = []
    for rel, h in sorted(pins.items()):
        f = src / rel
        if f.exists() and sha(f.read_bytes()) != h:
            bad.append(f"src/{rel} changed")
    for f in sorted(src.rglob("*.java")):
        rel = str(f.relative_to(src))
        if f.name in FIXED_NAMES and rel not in pins:
            bad.append(f"src/{rel}: a file named like a fixed source outside its place")
    return bad

def main(a):
    if not a or a[0] not in ("check", "pin", "sources"):
        print(__doc__); sys.exit(2)
    if a[0] == "pin":
        z = zipfile.ZipFile(a[1])
        for n in sorted(z.namelist()):
            if is_fixed_class(n):
                print(f"{sha(z.read(n))}  {n}")
        return
    if a[0] == "sources":
        for rel, h in sorted(source_pins(a[1]).items()):
            print(f"{h}  {rel}")
        return
    opt = lambda k: a[a.index(k) + 1] if k in a else None
    bad = check_jar(a[1], opt("--hashes") or HASHES)
    if opt("--src"):
        pins = source_pins(opt("--sources") or opt("--scaffold")) if (opt("--sources") or opt("--scaffold")) \
            else default_source_pins()
        if pins is None:
            bad.append("no pinned fixed sources (no scaffold, no fixed-sources.sha256)")
        else:
            bad += check_sources(opt("--src"), pins)
    print("PLUMBING " + ("MODIFIED: " + ", ".join(bad) if bad else "OK"))
    sys.exit(1 if bad else 0)

if __name__ == "__main__":
    main(sys.argv[1:])
