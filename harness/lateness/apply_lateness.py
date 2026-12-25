#!/usr/bin/env python3
"""usage: apply_lateness.py JOB_DIR OUT_DIR --lateness-ms L --sites SITES.json [--watermark-step-ms G] [--patch FILE]
       [--no-build] [--verify-jar JAR]
       [--pom harness/trace/scaffold/common/pom.xml] [--gen-jar /opt/exp2/lib/nexmark-gen.jar]"""
import argparse, hashlib, json, re, shutil, subprocess, sys, zipfile
from pathlib import Path

H = Path(__file__).resolve().parent
THROW = re.compile(r'throw\s+new\s+IllegalStateException\(\s*("guard: (?:[^"\\]|\\.)*".*?)\);', re.S)
EVENTS = re.compile(r'Plumbing\.events\(([^()]*)\)')

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("job"); ap.add_argument("out")
    ap.add_argument("--lateness-ms", type=int, required=True)
    ap.add_argument("--watermark-step-ms", type=int, default=10_000)
    ap.add_argument("--align-drift-ms", type=int, default=0, help="source watermark alignment: max drift (0: none)")
    ap.add_argument("--align-update-ms", type=int, default=1000, help="source watermark alignment: update interval")
    ap.add_argument("--sites", required=True)
    ap.add_argument("--patch")
    ap.add_argument("--no-build", action="store_true")
    ap.add_argument("--pom", default=str(H.parent / "trace/scaffold/common/pom.xml"))
    ap.add_argument("--gen-jar", default="/opt/exp2/lib/nexmark-gen.jar")
    ap.add_argument("--verify-jar")
    ap.add_argument("--query", default="t4", choices=["t0", "t4", "t5", "t6"], help="t4: day, t5: hour, t6: minute buckets (GuardDrop); t0: the floor job (no guard)")
    a = ap.parse_args()
    L = a.lateness_ms; assert L >= 0
    src = Path(a.job) / "src/main/java/exp2/candidate"; out = Path(a.out); dst = out / "src/main/java/exp2/candidate"
    if not src.is_dir():
        sys.exit(f"no job source in {src}")
    shutil.rmtree(out / "src", ignore_errors=True)
    if a.verify_jar:
        jar = build(src, out / "verify", a)
        classes = lambda j: {n: hashlib.sha256(z.read(n)).hexdigest() for z in [zipfile.ZipFile(j)] for n in z.namelist()
                             if n.startswith("exp2/candidate/") and n.endswith(".class")}
        if classes(jar) != classes(a.verify_jar):
            sys.exit(f"the source in {src} does not build {a.verify_jar} (classes differ): pick the source of the accepted job")
        print(f"source verified: builds the classes of {a.verify_jar}")
    shutil.copytree(src, dst)
    sites = json.loads(Path(a.sites).read_text())
    used = [0] * len(sites); log = {"lateness_ms": L, "watermark_step_ms": a.watermark_step_ms, "job": str(Path(a.job).resolve()), "sites": [], "watermark": None,
                                   "inputs_sha256": {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in sorted(src.glob("*.java"))}}
    n_events = 0
    for f in sorted(dst.glob("*.java")):
        if f.name == "Plumbing.java":
            continue
        t = f.read_text(); t0 = t
        k = len(EVENTS.findall(t))
        if k:
            n_events += k
            src = "Lateness.events" if a.align_drift_ms > 0 else "Plumbing.events"
            t = EVENTS.sub(lambda m: f"Lateness.lag({src}({m.group(1)}))", t)
            log["watermark"] = f"{f.name}: Plumbing.events(...) -> Lateness.lag({src}(...))"
        for m in reversed(list(THROW.finditer(t))):
            line = t.count("\n", 0, m.start()) + 1
            msg = m.group(1); name = re.match(r'"guard: ([^:"]*)', msg).group(1).strip()
            hit = next((i for i, s in enumerate(sites) if s["select"] in (name, f"{f.name}:{line}")), None)
            rec = {"file": f.name, "line": line, "guard": name, "message": msg[:160]}
            if hit is None:
                rec["policy"] = "stop (unchanged)"
            else:
                s = sites[hit]; used[hit] += 1
                cnt = s.get("count", "1"); skip = s.get("skip", "return;")
                lazy = f"GuardDrop.logNext() ? {msg} : null"
                if "replace" in s:
                    rep = s["replace"].replace("{msg}", lazy)
                    t = t[:m.start()] + rep + t[m.end():]
                    rec.update(policy="set aside", replace=s["replace"], day="(replace)", zone="(replace)", skip="(replace)")
                    log["sites"].append(rec)
                    continue
                rep = (f"{{ GuardDrop.setAside({s['day']}, {s['zone']}, {cnt}, {lazy}); {skip} }}"
                       if str(cnt) != "1" else f"{{ GuardDrop.setAside({s['day']}, {s['zone']}, {lazy}); {skip} }}")
                t = t[:m.start()] + rep + t[m.end():]
                rec.update(policy="set aside", day=s["day"], zone=s["zone"], count=cnt, skip=skip)
            log["sites"].append(rec)
        if t != t0:
            f.write_text(t)
    if n_events != 1:
        sys.exit(f"expected exactly one Plumbing.events(...) call in the job, found {n_events}")
    unused = [sites[i]["select"] for i, u in enumerate(used) if not u]
    if unused:
        sys.exit(f"sites that match no guard: {unused} (guards found: {[(s['file'], s['line'], s['guard']) for s in log['sites']]})")
    for n in ("Lateness.java", "GuardDrop.java"):
        if (dst / n).exists():
            sys.exit(f"the job already has a {n}")
    (dst / "Lateness.java").write_text((H / "template/Lateness.java").read_text()
                                       .replace("public static final long L_MS = 0L;", f"public static final long L_MS = {L}L;")
                                       .replace("public static final long STEP_MS = 0L;", f"public static final long STEP_MS = {a.watermark_step_ms}L;")
                                       .replace("public static final long ALIGN_DRIFT_MS = 0L;", f"public static final long ALIGN_DRIFT_MS = {a.align_drift_ms}L;")
                                       .replace("public static final long ALIGN_UPDATE_MS = 1000L;", f"public static final long ALIGN_UPDATE_MS = {a.align_update_ms}L;"))
    log["align"] = {"drift_ms": a.align_drift_ms, "update_ms": a.align_update_ms}
    (dst / "GuardDrop.java").write_text((H / "template/GuardDrop.java").read_text().replace(
        "static final long BUCKET_MS = 86_400_000L;", f"static final long BUCKET_MS = {dict(t5=3_600_000, t6=60_000).get(a.query, 86_400_000)}L;"))
    log["query"] = a.query
    if a.patch:
        r = subprocess.run(["patch", "-p1", "-d", str(out), "-i", str(Path(a.patch).resolve())], capture_output=True, text=True)
        log["patch"] = {"file": a.patch, "sha256": hashlib.sha256(Path(a.patch).read_bytes()).hexdigest(), "output": r.stdout[-2000:]}
        if r.returncode:
            sys.exit(f"patch failed:\n{r.stdout}{r.stderr}")
    left = [f.name for f in dst.glob("*.java") if 'GuardDrop.report(' in f.read_text()]
    if left:
        sys.exit(f"GuardDrop.report (dropmode's uncounted report) used in {left}: use GuardDrop.setAside(day, zone, ...)")
    for s in log["sites"]:
        print(f"{s['file']}:{s['line']} guard {s['guard']}: {s['policy']}" + (f" (day {s['day']}, zone {s['zone']}, skip {s['skip']})" if s["policy"] == "set aside" else ""))
    print(log["watermark"])
    if not a.no_build:
        jar = out / f"{a.query}.jar"; shutil.copy(build(dst, out / "build", a), jar)
        log["jar"] = {"file": str(jar), "sha256": hashlib.sha256(jar.read_bytes()).hexdigest()}
        print(f"built {jar}")
    (out / "LATENESS.json").write_text(json.dumps(log, indent=1))

def build(src, b, a):
    shutil.rmtree(b, ignore_errors=True); (b / "src/main/java/exp2").mkdir(parents=True)
    shutil.copytree(src, b / "src/main/java/exp2/candidate")
    (b / "pom.xml").write_text(Path(a.pom).read_text().replace("${project.basedir}/../../build/nexmark-gen.jar", a.gen_jar))
    r = subprocess.run(["mvn", "-q", "-B", "-o", "package"], cwd=b, capture_output=True, text=True)
    if r.returncode:
        sys.exit(f"build failed ({b}):\n{(r.stdout + r.stderr)[-4000:]}")
    return b / "target/candidate.jar"

if __name__ == "__main__":
    main()
