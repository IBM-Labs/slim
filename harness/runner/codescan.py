#!/usr/bin/env python3
"""Static check of a candidate's sources for state kept outside Flink's checkpoints.

Flags: file or socket I/O, environment/system properties, static mutable fields, threads,
reflection, Unsafe, and changes to parallelism/checkpointing/state-backend configuration or global job
parameters (setGlobalJobParameters: the fixed Plumbing's channel to OwnedState); and processing time:
processing-time timers and wall-clock reads, which let a job close event-time windows or evict state when the input
pauses rather than on the watermark (not for a processing-time query, q12: --allow-processing-time); and
state written outside Flink-managed keyed state: raw keyed or raw operator state, and operator (list, union,
broadcast) state. Operator-owned keyed state is checkpointed only through the scaffold's fixed OwnedState helper
(incremental snapshots into Flink-managed keyed state), or kept in Flink-managed keyed state directly. No size threshold.
Also the key context switched at the checkpoint: setCurrentKey, setCurrentKeyAndKeyGroup,
setCurrentKeyGroupIndex, setKeyContextElement*, InternalKeyContext or applyToAllKeys in snapshotState or
prepareSnapshotPreBarrier, directly or in a method of the same class they call (transitively): that is how heap state
is written into managed keyed state key by key at every checkpoint, which the rule leaves to OwnedState (it writes the
changed entries only). Elsewhere (processElement, timers, processWatermark, eviction) these calls are not findings.
The scaffold's fixed sources (Plumbing.java, OwnedState.java) are skipped only at their place under SRC_DIR and with the
scaffold's content (by path and hash, fixedclasses.py; pins from --fixed-sources, a scaffold directory or a file of
'fixedclasses.py sources', else fixed-sources.sha256 next to this file, else the scaffold of BS_SCAFFOLD or of this
checkout); a file named like one anywhere else, or changed, is a finding (PLUMBING MODIFIED) and is scanned like any
other. --allow-file names the fixed sources (default: Plumbing.java OwnedState.java); a name is no
longer enough to skip a file.
Exit code 0 = clean, 1 = findings (printed), 2 = usage error.

usage: codescan.py SRC_DIR [--allow-processing-time] [--fixed-sources SCAFFOLD|FILE] [--allow-file Plumbing.java OwnedState.java ...]
"""
import re, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import fixedclasses

PATTERNS = [
    ("file I/O", r"\bjava\.io\.File\b|\bFiles\.|FileOutputStream|FileInputStream|RandomAccessFile|FileChannel|\bPaths?\.get\b"),
    ("network I/O", r"\bSocket\b|ServerSocket|HttpClient|URLConnection|DatagramSocket"),
    ("environment", r"System\.(getenv|getProperty|setProperty)"),
    ("threads", r"new Thread\b|ExecutorService|Executors\.|ForkJoinPool|CompletableFuture\.(run|supply)Async"),
    ("reflection / unsafe", r"\breflect\b|getDeclaredField|setAccessible|\bUnsafe\b|MethodHandles"),
    ("config override", r"setParallelism|enableCheckpointing|setStateBackend|getCheckpointConfig|setMaxParallelism|setRestartStrategy"
                        r"|setGlobalJobParameters|global-job-parameters"),
    ("measurement flag", r"state-full-base|ownedstate\.full-base|FULL_BASE_PARAM"),
    ("JNI / native", r"System\.load|loadLibrary|\bnative\s+\w"),
]
PROCESSING_TIME = ("processing time", r"registerProcessingTimeTimer|deleteProcessingTimeTimer|getProcessingTimeService"
                   r"|currentProcessingTime|ProcessingTimeCallback|System\.(currentTimeMillis|nanoTime)\b|Instant\.now\b"
                   r"|Clock\.system")
STATE_HINT = "not allowed, use OwnedState"
STATE_RULES = [
    ("raw keyed state (" + STATE_HINT + ")",
     r"\bisUsingCustomRawKeyedState\b|\bgetRawKeyedOperatorStateOutput\b|\bgetRawKeyedStateInputs\b"
     r"|\bKeyedStateCheckpointOutputStream\b|\bKeyGroupStatePartitionStreamProvider\b"),
    ("raw operator state (" + STATE_HINT + ")",
     r"\bgetRawOperatorStateOutput\b|\bgetRawOperatorStateInputs\b|\bOperatorStateCheckpointOutputStream\b"),
    ("operator list/union/broadcast state (" + STATE_HINT + ")",
     r"\bgetOperatorStateStore\b|\bOperatorStateStore\b|\bgetOperatorStateBackend\b|\bOperatorStateBackend\b"
     r"|\bgetUnionListState\b|\bgetBroadcastState\b|\bListCheckpointed\b"),
]
OWNED_CREATE = re.compile(r"\bOwnedState\s*\.\s*create\s*\(")
OWNED_SNAPSHOT = re.compile(r"\.\s*snapshot\s*\(\s*\)")
KEY_CONTEXT = re.compile(r"\bsetCurrentKey\s*\(|\bsetCurrentKeyAndKeyGroup\b|\bsetCurrentKeyGroupIndex\b"
                         r"|\bsetKeyContextElement\w*\b|\bInternalKeyContext\b|\bapplyToAllKeys\b")
HOOKS = ("snapshotState", "prepareSnapshotPreBarrier")
_NOT_METHODS = {"if", "for", "while", "switch", "catch", "synchronized", "try", "do", "else", "return", "new", "super",
                "this", "throw", "assert"}
_BLOCK = re.compile(r"(?<![\w.$])(\w+)\s*\(([^()]*(?:\([^()]*\)[^()]*)*)\)\s*(?:throws\s+[\w.$\s,]+?)?\s*\{")
_CLASS = re.compile(r"\b(?:class|enum|interface|record)\s+\w+[^{;]*\{")
_CALL = re.compile(r"(?<![\w$.])(?:this\s*\.\s*)?(\w+)\s*\(")

def _blank_strings(code):
    return re.sub(r'"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])+\'', lambda m: '"' + " " * (len(m.group(0)) - 2) + '"', code)

def _close(code, i):
    d = 0
    for j in range(i, len(code)):
        c = code[j]
        if c == "{":
            d += 1
        elif c == "}":
            d -= 1
            if d == 0:
                return j + 1
    return len(code)

def snapshot_key_context(code):
    code = _blank_strings(code)
    classes = [(m.start(), _close(code, m.end() - 1)) for m in _CLASS.finditer(code)]
    methods = []
    for m in _BLOCK.finditer(code):
        name = m.group(1)
        if name in _NOT_METHODS or re.search(r"\bnew\s+[\w.<>,\s]*$", code[max(0, m.start() - 80):m.start()]):
            continue
        b0 = m.end() - 1; b1 = _close(code, b0)
        cls = min([c for c in classes if c[0] < m.start() < c[1]], key=lambda c: c[1] - c[0], default=None)
        methods.append((name, b0, b1, cls))
    out, seen_lines = [], set()
    for hook in [x for x in methods if x[0] in HOOKS]:
        todo, done = [(hook, hook[0])], set()
        while todo:
            (name, b0, b1, cls), chain = todo.pop()
            if (b0, b1) in done:
                continue
            done.add((b0, b1))
            body = code[b0:b1]
            for k in KEY_CONTEXT.finditer(body):
                line = code[:b0 + k.start()].count("\n") + 1
                if line not in seen_lines:
                    seen_lines.add(line); out.append((line, chain, k.group(0).rstrip("( ")))
            for c in _CALL.finditer(body):
                if c.group(1) in _NOT_METHODS or c.group(1) == name:
                    continue
                for x in methods:
                    if x[0] == c.group(1) and x[3] == cls and (x[1], x[2]) not in done and not (b0 < x[1] < b1):
                        todo.append((x, f"{chain} -> {x[0]}"))
    return sorted(out)

STATIC_MUTABLE = re.compile(
    r"^\s*(?:private|protected|public)?\s*static\s+(?!final\b)[\w<>\[\], ?]+\s+\w+\s*[=;]"
    r"|^\s*(?:private|protected|public)?\s*static\s+final\s+[\w<>, ?]*(?:Map|List|Set|Collection|Queue|Deque|\[\])[\w<>\[\], ?]*\s+\w+\s*=",
    re.M)

def main():
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(2)
    root = Path(sys.argv[1])
    a = sys.argv
    names = set(fixedclasses.FIXED_NAMES)
    if "--allow-file" in a:
        i = a.index("--allow-file") + 1
        while i < len(a) and not a[i].startswith("--"):
            names.add(a[i]); i += 1
    fs = a[a.index("--fixed-sources") + 1] if "--fixed-sources" in a else None
    pins = fixedclasses.source_pins(fs) if fs else fixedclasses.default_source_pins()
    patterns = PATTERNS + ([] if "--allow-processing-time" in sys.argv else [PROCESSING_TIME]) + STATE_RULES
    findings = []
    owned = []
    if pins is None:
        findings.append("no pinned fixed sources (no scaffold, no fixed-sources.sha256): fixed files are scanned as any other")
    for f in sorted(root.rglob("*.java")):
        rel = str(f.relative_to(root))
        if pins and rel in pins:
            if fixedclasses.sha(f.read_bytes()) == pins[rel]:
                continue
            findings.append(f"{rel}: PLUMBING MODIFIED: fixed scaffold source differs from the scaffold's (scanned as any other)")
        elif f.name in names:
            findings.append(f"{rel}: PLUMBING MODIFIED: a file named like a fixed scaffold source outside its place "
                            "(scanned as any other)")
        text = f.read_text(errors="replace")
        code = re.sub(r"/\*.*?\*/|//[^\n]*", lambda m: "\n" * m.group(0).count("\n"), text, flags=re.S)
        for label, pat in patterns:
            for m in re.finditer(pat, code):
                line = code[:m.start()].count("\n") + 1
                findings.append(f"{f.relative_to(root)}:{line}: {label}: {m.group(0)}")
        for line, chain, what in snapshot_key_context(code):
            findings.append(f"{rel}:{line}: key context set at the checkpoint ({chain}: {what}; writing heap state into "
                            f"managed keyed state key by key at every checkpoint is a full snapshot; {STATE_HINT})")
        if OWNED_CREATE.search(code) and not OWNED_SNAPSHOT.search(code):
            line = code[:OWNED_CREATE.search(code).start()].count("\n") + 1
            owned.append(f"{f.relative_to(root)}:{line}: OwnedState created but snapshot() never called in this file "
                         "(call it in snapshotState or prepareSnapshotPreBarrier at every checkpoint)")
        for m in STATIC_MUTABLE.finditer(code):
            line = code[:m.start()].count("\n") + 1
            findings.append(f"{f.relative_to(root)}:{line}: static mutable field: {m.group(0).strip()}")
    findings += owned
    if findings:
        print("CODESCAN FINDINGS (review each):")
        for x in findings:
            print("  " + x)
        if any(STATE_HINT in x for x in findings):
            print("  state rule: state your operator keeps on the heap is checkpointed only through OwnedState.java (fixed "
                  "scaffold class, see its Javadoc): mark each changed entry with changed(...), write it in your Codec, "
                  "call snapshot() at every checkpoint; it writes only the changed entries into Flink-managed keyed "
                  "state and restores them by key group at any parallelism. Raw keyed or operator state and operator "
                  "list/union/broadcast state are not allowed; Flink-managed keyed state (ValueState, MapState, ...) is.")
        sys.exit(1)
    print("CODESCAN CLEAN")

if __name__ == "__main__":
    main()
