#!/usr/bin/env python3
"""usage:
  run.py bench  QUERY CANDIDATE --minutes M [--backend rocksdb|forst]
  run.py gate   QUERY CANDIDATE [--tests replay,kill,rescale] [--quick]"""
import argparse, hashlib, json, os, shutil, signal, socket, statistics, subprocess, sys, tempfile, time, traceback
import re, urllib.error, urllib.request, uuid, zipfile
from pathlib import Path

E = os.environ.get
REPO = Path(E("BS_REPO", Path(__file__).resolve().parents[2]))
FLINK = Path(E("BS_FLINK_HOME", "/opt/flink-2.3.0"))
KAFKA = Path(E("BS_KAFKA_HOME", "/opt/kafka_2.13-4.4.0"))
GEN_JAR = Path(E("BS_NEXMARK_GEN_JAR", REPO / "build/nexmark-gen.jar"))
ASPROF = Path(E("BS_ASPROF", "/opt/async-profiler/bin/asprof"))
ORACLE = Path(E("BS_ORACLE_JAR", REPO / "harness/oracle/target/harness.jar"))
SQL = Path(E("BS_SQL_DIR", REPO / "harness/sql"))
REFS = Path(E("BS_REFS", REPO / "build/refs"))
RUNS = Path(E("BS_RUNS", REPO / "build/runs"))
DATA = Path(E("BS_SCRATCH", "/tmp/bs-scratch"))
BOOTSTRAP = E("BS_KAFKA", "localhost:9092")

TM_CPUS = E("BS_TM_CPUS", "0-3,8-11")
OTHER_CPUS = E("BS_OTHER_CPUS", "4-7,12-15")
TM_LAUNCH = E("BS_TM_LAUNCH", "systemd")
TM_SLOTS = E("BS_TM_SLOTS", "4")
TM_PROCESS = E("BS_TM_PROCESS", "32g")
TM_CGROUP_MAX = E("BS_TM_CGROUP_MAX", "34G")
UPSERT_KEYS = {"q4": ["category"], "q9": ["id"], "q16": ["channel", "day"], "q17": ["auction", "day"], "q20": [], "q23": [],
               "q15": ["day"], "q18": ["bidder", "auction"], "q19": ["auction", "rank_number"],
               "t1": ["pu_zone"], "t3": ["pu_zone", "day"]}
QUERIES = ["q0", "q1", "q2", "q3", "q4", "q5", "q7", "q8", "q9", "q10", "q11", "q12", "q13", "q14", "q15", "q16",
           "q17", "q18", "q19", "q20", "q21", "q22", "q23", "t0", "t1", "t2", "t3"]
SIDE_INPUT = Path(E("BS_SIDE_INPUT", REPO / "build/side_input.txt"))

def pin(cpus):
    return ["taskset", "-c", cpus] if cpus else []

def log(msg):
    print(f"[run {time.strftime('%H:%M:%S')}] {msg}", flush=True)

def free_port():
    with socket.socket() as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]

class Cluster:

    def __init__(self, run_dir, backend, pace_from=None):
        self.pace_from = pace_from
        self.run_dir = run_dir
        self.dir = DATA / run_dir.name
        self.conf_dir = self.dir / "conf"
        self.log_dir = run_dir / "flink-logs"
        self.rest_port = free_port()
        self.prom_port = free_port()
        self.backend = backend
        self.jm = None
        self.tm_unit = None

    def write_conf(self):
        self.conf_dir.mkdir(parents=True, exist_ok=True)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        for f in (FLINK / "conf").iterdir():
            if f.name.startswith("log4j") or f.name.startswith("logback"):
                shutil.copy(f, self.conf_dir / f.name)
        java_opts = E("BS_FLINK_JAVA_OPTS", (FLINK / "conf/config.yaml").read_text().split("all: ", 1)[1].split("\n", 1)[0])
        if self.pace_from is not None:
            java_opts += f" -Dbs.pace.from.events={self.pace_from}"
        rpc = free_port()
        (self.conf_dir / "config.yaml").write_text(f"""env:
  java:
    opts:
      all: {java_opts}
  log:
    dir: {self.log_dir}
jobmanager:
  bind-host: localhost
  rpc:
    address: localhost
    port: {rpc}
  memory:
    process:
      size: 2g
  execution:
    failover-strategy: region
taskmanager:
  bind-host: localhost
  host: localhost
  numberOfTaskSlots: {TM_SLOTS}
  memory:
    process:
      size: {TM_PROCESS}
    managed:
      fraction: 0.4
parallelism:
  default: 4
rest:
  address: localhost
  bind-address: localhost
  port: {self.rest_port}
execution:
  checkpointing:
    dir: file://{self.dir}/checkpoints
    savepoint-dir: file://{self.dir}/savepoints
io:
  tmp:
    dirs: {self.dir}/tmp
state:
  backend:
    type: {self.backend}
metrics:
  fetcher:
    update-interval: 1000   # REST metrics refresh every 1 s (default 10 s), so event counts are per second
  latency:
    interval: {1000 if self.pace_from is not None else 0}
    granularity: single
  reporter:
    prom:
      factory:
        class: org.apache.flink.metrics.prometheus.PrometheusReporterFactory
      port: {self.prom_port + 1}
""")
        (self.dir / "tmp").mkdir(parents=True, exist_ok=True)

    def env(self):
        e = dict(os.environ)
        e["FLINK_CONF_DIR"] = str(self.conf_dir)
        e["FLINK_LOG_DIR"] = str(self.log_dir)
        e["FLINK_PID_DIR"] = str(self.dir)
        return e

    def start(self):
        self.write_conf()
        self.jm = subprocess.Popen(pin(OTHER_CPUS) + [str(FLINK / "bin/jobmanager.sh"), "start-foreground"],
                                   env=self.env(), stdout=open(self.log_dir / "jm.stdout", "w"),
                                   stderr=subprocess.STDOUT, start_new_session=True)
        self.wait_rest()
        self.start_tm()

    def tm_conf(self):
        d = self.dir / "conf-tm"
        if not d.exists():
            shutil.copytree(self.conf_dir, d)
            c = d / "config.yaml"
            c.write_text(c.read_text().replace(f"port: {self.prom_port + 1}", f"port: {self.prom_port}"))
        return d

    def start_tm(self):
        if TM_LAUNCH == "plain":
            self.tm_proc = subprocess.Popen(pin(TM_CPUS) + [str(FLINK / "bin/taskmanager.sh"), "start-foreground"],
                                            env={**self.env(), "MALLOC_ARENA_MAX": "2", "FLINK_CONF_DIR": str(self.tm_conf())},
                                            stdout=open(self.log_dir / "tm.stdout", "a"), stderr=subprocess.STDOUT,
                                            start_new_session=True)
            self.wait_slots(4, 120)
            return
        self.tm_unit = f"exp2-tm-{uuid.uuid4().hex[:10]}"
        env = {**self.env(), "FLINK_CONF_DIR": str(self.tm_conf())}
        args = ["sudo", "systemd-run", "--quiet", "--unit", self.tm_unit, f"--uid={os.getuid()}", f"--gid={os.getgid()}",
                "--setenv=MALLOC_ARENA_MAX=2", f"--setenv=FLINK_CONF_DIR={env['FLINK_CONF_DIR']}",
                f"--setenv=FLINK_LOG_DIR={env['FLINK_LOG_DIR']}", f"--setenv=FLINK_PID_DIR={env['FLINK_PID_DIR']}",
                f"--setenv=JAVA_HOME={env.get('JAVA_HOME', '')}", f"--setenv=PATH={env['PATH']}",
                "-p", f"MemoryMax={TM_CGROUP_MAX}", "-p", "MemorySwapMax=0", "-p", f"AllowedCPUs={TM_CPUS}",
                str(FLINK / "bin/taskmanager.sh"), "start-foreground"]
        subprocess.run(args, check=True)
        self.wait_slots(4, 120)

    def tm_stats(self):
        if TM_LAUNCH == "plain":
            try:
                pid = self.tm_proc.pid
                kids = subprocess.run(["pgrep", "-P", str(pid)], capture_output=True, text=True).stdout.split()
                jpid = int(kids[0]) if kids else pid
                st = open(f"/proc/{jpid}/stat").read().split()
                rss = int(open(f"/proc/{jpid}/statm").read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
                return rss, (int(st[13]) + int(st[14])) * 1_000_000 // os.sysconf("SC_CLK_TCK")
            except Exception:
                return None
        cg = Path(f"/sys/fs/cgroup/system.slice/{self.tm_unit}.service")
        try:
            mem = int((cg / "memory.current").read_text())
            cpu = int(next(l for l in (cg / "cpu.stat").read_text().split("\n") if l.startswith("usage_usec")).split()[1])
            return mem, cpu
        except Exception:
            return None

    def set_tm_cpus(self, vcpus):
        if not self.tm_unit:
            raise RuntimeError("CPU steps need BS_TM_LAUNCH=systemd")
        quota = "" if vcpus is None else f"{round(vcpus * 100)}%"
        subprocess.run(["sudo", "systemctl", "set-property", "--runtime", self.tm_unit, f"CPUQuota={quota}"],
                       check=True, capture_output=True)

    def tm_pid(self):
        if TM_LAUNCH == "plain":
            kids = subprocess.run(["pgrep", "-P", str(self.tm_proc.pid)], capture_output=True, text=True).stdout.split()
            return int(kids[0]) if kids else self.tm_proc.pid
        r = subprocess.run(["systemctl", "show", "-p", "MainPID", "--value", self.tm_unit], capture_output=True, text=True)
        pid = int(r.stdout.strip() or 0)
        kids = subprocess.run(["pgrep", "-P", str(pid), "-f", "^java"], capture_output=True, text=True).stdout.split()
        return int(kids[0]) if kids else pid

    def oom_killed(self):
        if TM_LAUNCH == "plain":
            return False
        cg = Path(f"/sys/fs/cgroup/system.slice/{self.tm_unit}.service")
        try:
            ev = dict(l.split() for l in (cg / "memory.events").read_text().strip().split("\n"))
            return int(ev.get("oom_kill", 0)) > 0
        except Exception:
            return False

    def stop(self):
        if getattr(self, "tm_proc", None) and self.tm_proc.poll() is None:
            os.killpg(self.tm_proc.pid, signal.SIGKILL)
            self.tm_proc.wait(timeout=30)
        if self.tm_unit:
            subprocess.run(["sudo", "systemctl", "stop", self.tm_unit], check=False, capture_output=True)
            subprocess.run(["sudo", "systemctl", "reset-failed", "exp2-tm-*"], check=False, capture_output=True)
        if self.jm and self.jm.poll() is None:
            os.killpg(self.jm.pid, signal.SIGKILL)
            self.jm.wait(timeout=30)
        shutil.rmtree(self.dir, ignore_errors=True)

    def rest(self, path, body=None, method=None, retries=30):
        data = json.dumps(body).encode() if body is not None else None
        for i in range(retries):
            req = urllib.request.Request(f"http://localhost:{self.rest_port}{path}", data=data,
                                         method=method or ("POST" if data else "GET"),
                                         headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=30) as r:
                    return json.loads(r.read() or b"{}")
            except urllib.error.HTTPError as e:
                if e.code != 404 or data is not None or i == retries - 1:
                    raise
            except urllib.error.URLError:
                if i == retries - 1:
                    raise
            time.sleep(1)

    def wait_rest(self, timeout=120):
        end = time.time() + timeout
        while time.time() < end:
            try:
                self.rest("/overview", retries=1)
                return
            except Exception:
                time.sleep(1)
        raise RuntimeError("JobManager REST did not come up")

    def wait_slots(self, n, timeout):
        end = time.time() + timeout
        while time.time() < end:
            try:
                o = self.rest("/overview", retries=1)
                if o["taskmanagers"] == 1 and o["slots-available"] >= n:
                    return
            except Exception:
                pass
            time.sleep(1)
        raise RuntimeError("TaskManager did not register with free slots")

def sql_job(cluster, query, job_name, sink, out_topic, source, checkpoint, extra_sets=()):
    sets = [
        ("parallelism.default", "4"), ("pipeline.name", job_name), ("pipeline.object-reuse", "true"),
        ("execution.checkpointing.interval", checkpoint), ("execution.checkpointing.mode", "EXACTLY_ONCE"),
        ("execution.checkpointing.incremental", "true"),
        ("table.exec.mini-batch.enabled", "true"), ("table.exec.mini-batch.allow-latency", "2s"),
        ("table.exec.mini-batch.size", "50000"), ("table.optimizer.distinct-agg.split.enabled", "true"),
        ("restart-strategy.type", "fixed-delay"), ("restart-strategy.fixed-delay.attempts", "100"),
        ("restart-strategy.fixed-delay.delay", "1s"),
    ] + list(extra_sets)
    sql = "".join(f"SET '{k}' = '{v}';\n" for k, v in sets)
    sql += source_ddl(source) + (SQL / "views.sql").read_text() + "\n"
    body = (SQL / f"{query}-kafka.sql").read_text() if sink == "kafka" else (SQL / f"{query}.sql").read_text()
    if os.environ.get("BS_SQL_VARIANT") and sink == "kafka":
        body = (REPO / "harness/tuned" / os.environ["BS_SQL_VARIANT"] / f"{query}-kafka.sql").read_text()
    sql += body.replace("${OUT_TOPIC}", out_topic).replace("${SIDE_INPUT}", str(SIDE_INPUT))
    f = cluster.dir / f"{job_name}.sql"
    f.write_text(sql)
    out = subprocess.run([str(FLINK / "bin/sql-client.sh"), "--jar", str(GEN_JAR), "-f", str(f)], env=cluster.env(),
                         capture_output=True, text=True, timeout=300)
    (cluster.run_dir / f"{job_name}.sql-client.log").write_text(out.stdout + out.stderr)

def source_ddl(source):
    kind, arg, stop = (tuple(source) + (None,))[:3]
    schema = (SQL / "ddl_kafka.sql").read_text()
    head = schema[:schema.index(") WITH (")] + ") WITH (\n"
    if kind == "kafka":
        bounded = ("'scan.bounded.mode' = 'latest-offset'" if not stop else
                   "'scan.bounded.mode' = 'specific-offsets',\n    'scan.bounded.specific-offsets' = '"
                   + ";".join(f"partition:{x.split(':')[0]},offset:{x.split(':')[1]}" for x in stop.split(",")) + "'")
        return (head + f"""    'connector' = 'kafka',
    'topic' = '{arg}',
    'properties.bootstrap.servers' = '{BOOTSTRAP}',
    'properties.group.id' = 'run-{uuid.uuid4().hex[:8]}',
    'scan.startup.mode' = 'earliest-offset',
    {bounded},
    'format' = 'json'
);
""").replace("CREATE TABLE kafka", "CREATE TABLE kafka", 1)
    return head + f"""    'connector' = 'nexmark',
    'first-event.rate' = '100000',
    'next-event.rate' = '100000',
    'events.num' = '{arg}'
);
"""

def jar_job(cluster, query, jar, job_name, sink, out_topic, source, checkpoint, parallelism=4, savepoint=None):
    kind, arg, stop = (tuple(source) + (None,))[:3]
    cmd = [str(FLINK / "bin/flink"), "run", "-d", "-p", str(parallelism),
           f"-Dexecution.checkpointing.interval={checkpoint}", "-Dexecution.checkpointing.mode=EXACTLY_ONCE",
           "-Dexecution.checkpointing.incremental=true", "-Drestart-strategy.type=fixed-delay",
           "-Drestart-strategy.fixed-delay.attempts=100", "-Drestart-strategy.fixed-delay.delay=1s"]
    if savepoint:
        cmd += ["-s", savepoint]
    main = f"exp2.candidate.{query.upper()[0]}{query[1:]}Job"
    cmd += ["-C", f"file://{GEN_JAR}", "-c", main, str(jar), "--output-topic", out_topic, "--job-name", job_name,
            "--sink", sink, "--source", kind, "--input-topic" if kind == "kafka" else "--events", str(arg)]
    stop = stop or (E("BS_STOP_OFFSETS") if kind == "kafka" else None)
    if stop:
        cmd += ["--stop-offsets", stop]
    out = subprocess.run(cmd, env=cluster.env(), capture_output=True, text=True, timeout=300)
    (cluster.run_dir / f"{job_name}.submit.log").write_text(out.stdout + out.stderr)

def find_job(cluster, name, timeout=120):
    end = time.time() + timeout
    while time.time() < end:
        jobs = [j for j in cluster.rest("/jobs/overview")["jobs"] if j["name"] == name]
        if jobs:
            return max(jobs, key=lambda j: j["start-time"])["jid"]
        time.sleep(1)
    return None

def job_state(cluster, jid):
    for j in cluster.rest("/jobs/overview")["jobs"]:
        if j["jid"] == jid:
            return j["state"]
    return "UNKNOWN"

def source_count(cluster, jid):
    try:
        v = cluster.rest(f"/jobs/{jid}", retries=1)["vertices"][0]
        ids = [m["id"] for m in cluster.rest(f"/jobs/{jid}/vertices/{v['id']}/subtasks/metrics", retries=1)]
        offs = [i for i in ids if ".KafkaSourceReader.topic." in i and i.endswith(".currentOffset")]
        if offs:
            ms = cluster.rest(f"/jobs/{jid}/vertices/{v['id']}/subtasks/metrics?get={','.join(offs)}&agg=max", retries=1)
            return int(sum(max(m.get("max", -1), -1) + 1 for m in ms))
        name = next((i for i in ids if i.startswith("Source") and i.endswith(".numRecordsOut")), None)
        if name is None:
            return v["metrics"]["write-records"]
        ms = cluster.rest(f"/jobs/{jid}/vertices/{v['id']}/subtasks/metrics?get={name}&agg=sum", retries=1)
        return int(ms[0]["sum"])
    except Exception:
        return None

def checkpoints(cluster, jid):
    try:
        c = cluster.rest(f"/jobs/{jid}/checkpoints", retries=3)
    except Exception:
        return None
    hist = [h for h in c.get("history", []) if h["status"] == "COMPLETED"]
    return {"counts": c["counts"],
            "history": [(h["id"], h["latest_ack_timestamp"], h["state_size"], h["end_to_end_duration"]) for h in hist]}

def cancel(cluster, jid):
    try:
        cluster.rest(f"/jobs/{jid}?mode=cancel", method="PATCH", body=None)
    except Exception:
        pass

def create_topic(name, partitions=1):
    subprocess.run([str(KAFKA / "bin/kafka-topics.sh"), "--bootstrap-server", BOOTSTRAP, "--create", "--topic", name,
                    "--partitions", str(partitions), "--replication-factor", "1"], check=True, capture_output=True)

def partition_ends(topic):
    out = subprocess.run([str(KAFKA / "bin/kafka-get-offsets.sh"), "--bootstrap-server", BOOTSTRAP, "--topic", topic],
                         capture_output=True, text=True).stdout
    return {int(l.split(":")[1]): int(l.split(":")[2]) for l in out.split() if l.count(":") == 2}

def delete_topic(name):
    subprocess.run([str(KAFKA / "bin/kafka-topics.sh"), "--bootstrap-server", BOOTSTRAP, "--delete", "--topic", name],
                   check=False, capture_output=True)

def topic_records(topic):
    out = subprocess.run([str(KAFKA / "bin/kafka-get-offsets.sh"), "--bootstrap-server", BOOTSTRAP, "--topic", topic],
                         capture_output=True, text=True).stdout
    return sum(int(l.rsplit(":", 1)[1]) for l in out.split() if ":" in l)

def monitor(cluster, jid, budget_s, total=None, until=None, probe=None):
    t0 = time.time()
    samples, last_cpu = [], None
    status = None
    while True:
        st = job_state(cluster, jid)
        t = time.time() - t0
        n = source_count(cluster, jid) if st == "RUNNING" else None
        stats = cluster.tm_stats()
        samples.append({"t": round(t, 1), "state": st, "events": n,
                        "tm_mem": stats[0] if stats else None, "tm_cpu_us": stats[1] if stats else None})
        if probe and st == "RUNNING" and len(samples) % 5 == 1:
            samples[-1]["probe"] = probe()
        if st in ("FINISHED", "FAILED", "CANCELED"):
            status = "FINISHED" if st == "FINISHED" else "FAILED"
            break
        if st == "RESTARTING":
            status = "FAILED"
            break
        if until and until(samples):
            status = "STOP"
            break
        if t >= budget_s:
            status = "BUDGET"
            break
        if total and n is not None and n >= total:
            pass
        time.sleep(1)
    return status, samples

def summarize(samples, cps):
    pts = [(s["t"], s["events"]) for s in samples if s["events"] is not None]
    out = {"seconds": pts[-1][0] if pts else 0, "events": pts[-1][1] if pts else 0}
    if pts:
        t_end, n_end = pts[-1]
        out["events_per_s_overall"] = round(n_end / t_end) if t_end else None
        for w in (60, 120, 300):
            tail = [p for p in pts if p[0] >= t_end - w]
            if len(tail) > 1 and tail[-1][0] > tail[0][0]:
                out[f"events_per_s_last_{w}s"] = round((tail[-1][1] - tail[0][1]) / (tail[-1][0] - tail[0][0]))
        curve, last = [], pts[0]
        for p in pts[1:]:
            if p[0] - last[0] >= 60 or p is pts[-1]:
                curve.append((round(p[0]), p[1], round((p[1] - last[1]) / max(p[0] - last[0], 1e-9))))
                last = p
        out["curve_t_events_rate"] = curve
    cpu = [s["tm_cpu_us"] for s in samples if s["tm_cpu_us"] is not None]
    if len(cpu) > 1 and samples[-1]["t"] > 0:
        out["tm_cpu_cores_avg"] = round((cpu[-1] - cpu[0]) / 1e6 / samples[-1]["t"], 2)
    mem = [s["tm_mem"] for s in samples if s["tm_mem"] is not None]
    out["tm_mem_max_gb"] = round(max(mem) / 2**30, 1) if mem else None
    if cps:
        h = cps["history"]
        out["checkpoints_completed"] = cps["counts"]["completed"]
        out["checkpoints_failed"] = cps["counts"]["failed"]
        out["state_bytes_last"] = h[0][2] if h else None
        out["checkpoint_ms_avg"] = round(sum(x[3] for x in h) / len(h)) if h else None
        out["checkpoint_ms_max"] = max((x[3] for x in h), default=None)
    return out

def bench(cluster, a, rd):
    name = f"bench-{rd.name}"
    source = ("kafka", E("BS_BENCH_TOPIC")) if E("BS_BENCH_TOPIC", "") else ("nexmark", a.events)
    if a.candidate == "stock":
        sql_job(cluster, a.query, name, "blackhole", "", source, "10s")
    else:
        jar_job(cluster, a.query, a.candidate, name, "blackhole", "", source, "10s")
    jid = find_job(cluster, name)
    if jid is None:
        return {"status": "ERROR", "error": "job not submitted (see *.submit.log / *.sql-client.log)"}
    log(f"job {jid} running; budget {a.minutes} min")
    prof = None
    if a.profile:
        delay = max(a.minutes * 60 - a.profile - 5, 5)
        prof = subprocess.Popen(["bash", "-c", f"sleep {delay}; exec {ASPROF} -e cpu -i 1ms -d {a.profile} "
                                 f"-o collapsed -f {rd}/profile.collapsed {cluster.tm_pid()}"],
                                stdout=open(rd / "profile.log", "w"), stderr=subprocess.STDOUT)
    until = None
    if a.pace_from is not None:
        until = lambda ss: ss[-1]["events"] is not None and ss[-1]["events"] >= a.pace_from
    status, samples = monitor(cluster, jid, a.minutes * 60, until=until)
    if prof:
        try:
            prof.wait(timeout=a.profile + 30)
            subprocess.run([sys.executable, str(Path(__file__).parent / "profile_report.py"), str(rd / "profile.collapsed")],
                           stdout=open(rd / "profile.txt", "w"), stderr=subprocess.STDOUT, timeout=120)
        except Exception as e:
            (rd / "profile.txt").write_text(f"profiling failed: {e!r}")
    cps = checkpoints(cluster, jid)
    steps = []
    if a.pace_from is not None and status == "STOP":
        log(f"reached {a.pace_from:,} events; fixed rate from here, CPU steps {a.cpu_steps}")
        status, steps = fixed_rate_steps(cluster, jid, a, samples)
        cps = checkpoints(cluster, jid)
    if status in ("BUDGET", "STOP"):
        cancel(cluster, jid)
    res = {"status": status, "jid": jid, **summarize(samples, cps),
           "oom_killed": cluster.oom_killed()}
    if a.pace_from is not None:
        res["pace_from"] = a.pace_from
        res["fixed_rate_steps"] = steps
        ok = [s["vcpus"] for s in steps if s["keeps_up"]]
        res["fewest_vcpus_keeping_up"] = min(ok, key=lambda v: 1e9 if v is None else v) if ok else None
    (rd / "samples.json").write_text(json.dumps(samples))
    (rd / "checkpoints.json").write_text(json.dumps(cps))
    return res

RATE = 100_000

def tm_metrics(cluster):
    try:
        with urllib.request.urlopen(f"http://localhost:{cluster.prom_port}/metrics", timeout=5) as r:
            text = r.read().decode()
    except Exception:
        return {}
    lag, lat = [], []
    for line in text.split("\n"):
        if line.startswith("#") or " " not in line:
            continue
        name, val = line.rsplit(" ", 1)
        try:
            x = float(val)
        except ValueError:
            continue
        if x != x:
            continue
        if "paceLagMs" in name:
            lag.append(x)
        elif "_latency" in name and 'quantile="0.99"' in name:
            lat.append(x)
    return {"lag_ms": max(lag) if lag else None, "latency_p99_ms": max(lat) if lat else None}

def fixed_rate_steps(cluster, jid, a, samples):
    steps, status = [], "STOP"
    t_off = samples[-1]["t"] if samples else 0
    for i, v in enumerate(a.cpu_steps.split(",")):
        vcpus = None if v == "all" else float(v)
        cluster.set_tm_cpus(vcpus)
        wall0 = time.time()
        st, ss = monitor(cluster, jid, a.step_minutes * 60 * (2 if i == 0 else 1), probe=lambda: tm_metrics(cluster))
        for x in ss:
            x["t"] = round(x["t"] + t_off, 1)
            x["vcpus"] = vcpus
        samples.extend(ss)
        t_off = samples[-1]["t"]
        half = [x for x in ss if x["t"] >= ss[0]["t"] + (ss[-1]["t"] - ss[0]["t"]) / 2 and x["events"] is not None
                and x["tm_cpu_us"] is not None]
        if st != "BUDGET" or len(half) < 10:
            steps.append({"vcpus": vcpus, "status": st, "keeps_up": False})
            status = st if st != "BUDGET" else "STOP"
            break
        dt = half[-1]["t"] - half[0]["t"]
        cores = (half[-1]["tm_cpu_us"] - half[0]["tm_cpu_us"]) / 1e6 / dt
        moves = [x for p, x in zip(half, half[1:]) if x["events"] != p["events"]]
        rate = ((moves[-1]["events"] - moves[0]["events"]) / (moves[-1]["t"] - moves[0]["t"])
                if len(moves) >= 2 and moves[-1]["t"] > moves[0]["t"] else 0.0)
        lag = [x["probe"].get("lag_ms") for x in half if x.get("probe")]
        lag = [l for l in lag if l is not None]
        tail = [x for x in ss if x["t"] >= ss[0]["t"] + 0.75 * (ss[-1]["t"] - ss[0]["t"])]
        lat = [x["probe"].get("latency_p99_ms") for x in tail if x.get("probe")]
        lat = [l for l in lat if l is not None]
        lag_end = lag[-1] if lag else None
        growing = bool(lag) and lag[-1] > 2000 and lag[-1] > lag[0] + 1000
        keeps = rate >= 0.98 * RATE and not growing
        cps = checkpoints(cluster, jid) or {"history": []}
        mid_ms = (wall0 + (time.time() - wall0) / 2) * 1000
        ck = [h for h in cps["history"] if h[1] >= mid_ms]
        mem = [x["tm_mem"] for x in half if x["tm_mem"] is not None]
        step = {"vcpus": vcpus, "status": st, "events_per_s": round(rate), "cores_used": round(cores, 2),
                "tm_mem_max_gb": round(max(mem) / 2**30, 1) if mem else None,
                "state_bytes": ck[0][2] if ck else None,
                "checkpoint_ms_avg": round(sum(h[3] for h in ck) / len(ck)) if ck else None,
                "source_lag_ms_start": lag[0] if lag else None, "source_lag_ms_end": lag_end,
                "latency_p99_ms_median": round(statistics.median(lat), 1) if lat else None,
                "keeps_up": keeps}
        steps.append(step)
        log(f"  CPU limit {v}: {step}")
        if not keeps:
            break
    cluster.set_tm_cpus(None)
    return status, steps

HAND_ORACLE = {"q4", "q9", "q16", "q17", "q20", "q23"}

def gate_topic(query):
    if query.startswith("t"):
        return E("BS_GATE_TOPIC", "trace-dev")
    if E("BS_GATE_INORDER"):
        return "nexmark-dev2" + E("BS_GATE_SUFFIX", "")
    return ("nexmark-dev" if query in HAND_ORACLE else "nexmark-dev2") + E("BS_GATE_SUFFIX", "")

def oracle_check(query, topic, ref):
    if query in HAND_ORACLE and json.loads(Path(ref).read_text()).get("source") is None:
        cmd = ["java", "-Xmx16g", "-cp", str(ORACLE), "exp2.harness.Oracle", "check", query, topic, str(ref)]
    else:
        cmd = [sys.executable, str(Path(__file__).parent / "sql_check.py"), query, topic, str(ref)]
    out = subprocess.run(pin(OTHER_CPUS) + cmd, capture_output=True, text=True)
    text = (out.stdout + out.stderr).strip()
    return text.endswith("PASS") or "\nPASS" in text, text[-3000:]

def gate_streams(a):
    topic = a.topic or gate_topic(a.query)
    streams = [(topic, Path(a.ref) if a.ref else REFS / f"ref-{a.query}-{topic}.json", "")]
    day = E("BS_GATE_DAY", "")
    if day and not a.topic and not a.query.startswith("t"):
        streams.append((day, REFS / f"ref-{a.query}-{day}.json", "day-"))
    return streams

def gate(cluster, a, rd):
    results = {}
    streams = gate_streams(a)
    for topic, ref, pre in streams:
        if pre and not all(r["pass"] for r in results.values()):
            results[pre + "stream"] = {"pass": False, "skipped": True, "errors": ["SKIP: not run, a gate-topic test failed"],
                                       "barrier": [], "oracle": [], "seconds": 0}
            log(f"{pre}tests: not run (a gate-topic test failed)")
            continue
        gate_tests(cluster, a, rd, topic, ref, pre, results, streams[0][0])
    return {"status": "FINISHED", "gate": "PASS" if all(r["pass"] for r in results.values()) else "FAIL",
            "tests": results}

def gate_tests(cluster, a, rd, topic, ref, pre, results, main_topic=None):
    total = topic_records(topic)
    if pre:
        why = (f"no exact answer {ref.name} (make_refs.sh)" if not ref.exists() else
               None if total and total == topic_records(main_topic) else
               f"topic {topic} has {total} records, the gate topic {topic_records(main_topic)}")
        if why:
            results[pre + "stream"] = {"pass": False, "skipped": False, "errors": [why], "barrier": [], "oracle": [],
                                       "seconds": 0}
            log(f"{pre}stream: FAIL ({why})")
            return
    tests = ["replay"] if a.quick else a.tests.split(",")
    for t in tests:
        t0 = time.time()
        out = f"g-{rd.name}-{pre}{t}"
        create_topic(out)
        errs = []
        try:
            if t == "replay":
                errs += run_to_end(cluster, a, out, out, topic, 600)
            elif t == "rescale":
                errs += rescale_test(cluster, a, out, topic, total)
            elif t == "pause":
                errs += pause_test(cluster, a, out, topic, rd)
            elif t.startswith("restore-pause"):
                p0, p1 = (int(x) for x in (t.split("-")[2:4] if t.count("-") == 3 else (4, 2)))
                errs += pause_test(cluster, a, out, topic, rd, restore=(p0, p1))
            elif t.startswith("rescale-"):
                _, p0, p1 = t.split("-")
                errs += rescale_test(cluster, a, out, topic, total, int(p0), int(p1))
            ok, report = oracle_check(a.query, out, ref)
            if not ok and a.ref_alt:
                ok2, report2 = oracle_check(a.query, out, Path(a.ref_alt))
                if ok2:
                    ok, report = True, "matches the alternative answer (--ref-alt)\n" + report2
        except Exception as e:
            ok, report = False, ""
            errs.append(f"harness error: {e!r}")
            (rd / f"{pre}{t}.traceback").write_text(traceback.format_exc())
        barrier = [e[len("BARRIER: "):] for e in errs if e.startswith("BARRIER: ")]
        errs = [e for e in errs if not e.startswith("BARRIER: ")]
        skipped = bool(errs) and all(e.startswith("SKIP") for e in errs)
        r = results[pre + t] = {"pass": ok and (not errs or skipped), "skipped": skipped, "errors": errs,
                                "barrier": barrier, "oracle": report.splitlines()[:14], "seconds": round(time.time() - t0)}
        log(f"{pre}{t}: {'PASS' if r['pass'] else 'FAIL'} ({r['seconds']} s) {errs}"
            + (f" barrier: {barrier[0].splitlines()[0]}" if barrier else ""))
        delete_topic(out)
        restart_cluster(cluster)

def restart_cluster(cluster):
    cluster.stop()
    cluster.start()

def submit(cluster, a, name, out_topic, topic, checkpoint, parallelism=4, savepoint=None, stop=None):
    source = ("kafka", topic, stop)
    if a.candidate == "stock":
        extra = [("parallelism.default", str(parallelism))]
        if savepoint:
            extra.append(("execution.state-recovery.path", savepoint))
        sql_job(cluster, a.query, name, "kafka", out_topic, source, checkpoint, extra)
    else:
        jar_job(cluster, a.query, a.candidate, name, "kafka", out_topic, source, checkpoint, parallelism, savepoint)
    jid = find_job(cluster, name)
    if jid is None:
        raise RuntimeError("job not submitted")
    return jid

def wait_done(cluster, jid, topic_total, timeout, idle_s=None, drain=False):
    idle_s = idle_s or int(E("BS_IDLE_S", "30"))
    end = time.time() + timeout
    done_at_cp, last_n, last_move = None, None, time.time()
    while time.time() < end:
        st = job_state(cluster, jid)
        if st in ("FINISHED", "FAILED", "CANCELED"):
            return st
        if st == "RUNNING":
            n = source_count(cluster, jid)
            if n != last_n:
                last_n, last_move = n, time.time()
            input_done = (n is not None and n >= topic_total) or time.time() - last_move >= idle_s
            c = checkpoints(cluster, jid)
            completed = c["counts"]["completed"] if c else 0
            if input_done:
                if done_at_cp is None:
                    done_at_cp = completed
                elif completed >= done_at_cp + 2:
                    if drain:
                        sp = stop_with_savepoint(cluster, jid, f"file://{cluster.dir}/savepoints/drain-{jid}", drain=True)
                        return "FINISHED" if sp else "DRAIN FAILED"
                    cancel(cluster, jid)
                    return "FINISHED"
            else:
                done_at_cp = None
        time.sleep(1)
    cancel(cluster, jid)
    return "TIMEOUT"

def run_to_end(cluster, a, name, out_topic, topic, timeout):
    jid = submit(cluster, a, name, out_topic, topic, "10s")
    st = wait_done(cluster, jid, int(E("BS_EXPECT_RECORDS", "0")) or topic_records(topic), timeout)
    c = checkpoints(cluster, jid)
    errs = []
    if st != "FINISHED":
        errs.append(f"job ended in state {st}")
    if c and c["counts"]["restored"] > 0:
        errs.append("job restarted during replay")
    return errs

def rescale_test(cluster, a, out, topic, total, p0=4, p1=2):
    jid = submit(cluster, a, out + "-a", out, topic, "10s", parallelism=p0)
    end = time.time() + 600
    while time.time() < end and job_state(cluster, jid) == "RUNNING" and (source_count(cluster, jid) or 0) < total * 0.5:
        time.sleep(0.5)
    if job_state(cluster, jid) != "RUNNING":
        return ["SKIP: job finished before the savepoint could be taken"]
    sp = stop_with_savepoint(cluster, jid, f"file://{cluster.dir}/savepoints/{out}")
    if sp is None:
        return ["stop-with-savepoint failed or did not complete"]
    log(f"  savepoint at 50% (parallelism {p0}) -> resume at parallelism {p1}")
    errs = barrier_check(sp)
    jid2 = submit(cluster, a, out + "-b", out, topic, "10s", parallelism=p1, savepoint=sp)
    st = wait_done(cluster, jid2, total, 300, drain=a.drain_end)
    errs += [] if st == "FINISHED" else [f"resumed job ended in state {st}"]
    return errs

def stop_with_savepoint(cluster, jid, target, drain=False, timeout=600):
    trig = cluster.rest(f"/jobs/{jid}/stop", {"targetDirectory": target, "drain": drain})
    end = time.time() + timeout
    while time.time() < end:
        r = cluster.rest(f"/jobs/{jid}/savepoints/{trig['request-id']}")
        if r["status"]["id"] == "COMPLETED":
            return None if "failure-cause" in r["operation"] else r["operation"]["location"]
        time.sleep(1)
    return None

STREAMS = Path(E("BS_STREAMS", REPO.parent / "data/streams"))
STREAM_FILES = {"nexmark-dev2": "dev2.jsonl", "nexmark-p24": "p24.jsonl"}
PAUSE_S = int(E("BS_PAUSE_S", "60"))

def produce(path, topic):
    lib = REPO / "harness/structured/lib"
    subprocess.run(["java", "-cp", f"{lib}:{ORACLE}", "Produce", str(path), topic], check=True, capture_output=True)

def pause_test(cluster, a, out, topic, rd, restore=None):
    f = STREAMS / STREAM_FILES.get(topic, f"{topic}.jsonl")
    ends = partition_ends(topic)
    total = sum(ends.values())
    half = total // 2
    h1, h2, h1b = rd / f"{out}-h1.jsonl", rd / f"{out}-h2.jsonl", rd / f"{out}-h1b.jsonl"
    subprocess.run(f"head -n {half} {f} > {h1} && tail -n +{half + 1} {f} > {h2}", shell=True, check=True)
    tenth = total // 10
    if restore:
        subprocess.run(f"head -n {tenth} {h2} > {h1b} && tail -n +{tenth + 1} {h2} > {h2}.rest && mv {h2}.rest {h2}",
                       shell=True, check=True)
    tin = out + "-in"
    create_topic(tin, len(ends))
    stop = ",".join(f"{p}:{n}" for p, n in sorted(ends.items()))
    errs = []
    try:
        produce(h1, tin)
        p0 = restore[0] if restore else 4
        jid = submit(cluster, a, out + "-a", out, tin, "10s", parallelism=p0, stop=stop)
        end, last, moved = time.time() + 600, None, time.time()
        while time.time() < end and job_state(cluster, jid) in ("RUNNING", "CREATED", "INITIALIZING"):
            n = source_count(cluster, jid) or 0
            if n >= half or (n > 0 and n == last and time.time() - moved >= 15):
                break
            if n != last:
                last, moved = n, time.time()
            time.sleep(0.5)
        if job_state(cluster, jid) != "RUNNING":
            return [f"job ended in state {job_state(cluster, jid)} before the second half was written"]
        if restore:
            sp = stop_with_savepoint(cluster, jid, f"file://{cluster.dir}/savepoints/{out}")
            if sp is None:
                return ["stop-with-savepoint failed or did not complete"]
            log(f"  savepoint after the first half (parallelism {restore[0]}) -> resume at parallelism {restore[1]}")
            errs += barrier_check(sp)
            jid = submit(cluster, a, out + "-b", out, tin, "10s", parallelism=restore[1], savepoint=sp, stop=stop)
            end = time.time() + 300
            while time.time() < end and job_state(cluster, jid) != "RUNNING":
                time.sleep(0.5)
            produce(h1b, tin)
            end, last, moved = time.time() + 600, None, time.time()
            while time.time() < end and job_state(cluster, jid) == "RUNNING":
                n = source_count(cluster, jid) or 0
                if n >= half + tenth or (n > 0 and n == last and time.time() - moved >= 15):
                    break
                if n != last:
                    last, moved = n, time.time()
                time.sleep(0.5)
            log(f"  restored job read another {tenth} records")
        log(f"  input read so far; pausing input for {PAUSE_S} s")
        time.sleep(PAUSE_S)
        produce(h2, tin)
        st = wait_done(cluster, jid, total, 600, drain=bool(restore))
        errs += [] if st == "FINISHED" else [f"job ended in state {st}"]
    finally:
        delete_topic(tin)
        for h in (h1, h2, h1b):
            h.unlink(missing_ok=True)
    return errs

def barrier_check(savepoint):
    jar = Path(__file__).parent / "barrier-check" / "barrier-check.jar"
    if not jar.exists():
        jar = jar.parent / "out"
    p = subprocess.run(["java", "-cp", f"{jar}:{FLINK}/lib/*", "exp2.harness.BarrierCheck", re.sub(r"^file:/+", "/", savepoint)],
                       capture_output=True, text=True, timeout=300)
    return [f"BARRIER: {(p.stdout + p.stderr).strip()[-600:]}"]

def main():
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["bench", "gate"])
    p.add_argument("query", choices=QUERIES)
    p.add_argument("candidate")
    p.add_argument("--minutes", type=float, default=10)
    p.add_argument("--events", type=int, default=2_000_000_000, help="generator events (bench)")
    p.add_argument("--backend", default="rocksdb", choices=["rocksdb", "forst", "hashmap"])
    p.add_argument("--tests", default="replay,rescale",
                   help="comma list: replay, rescale (4->2), rescale-P0-P1 (e.g. rescale-4-8, rescale-8-3), pause, "
                        "restore-pause (4->2) or restore-pause-P0-P1")
    p.add_argument("--quick", action="store_true")
    p.add_argument("--drain-end", action="store_true",
                   help="gate: a resumed job is stopped with --drain once it has read all input, instead of cancelled "
                        "(emits the final watermark that FLINK-31006 withholds from a restored bounded Kafka source)")
    p.add_argument("--profile", type=int, default=0, help="bench: CPU-profile the last N seconds")
    p.add_argument("--label", default="")
    p.add_argument("--topic", default="", help="gate: input topic other than the query's gate topic (e.g. a mutated stream)")
    p.add_argument("--ref", default="", help="gate: exact answers for --topic (sql_reference.py / py_reference.py output)")
    p.add_argument("--ref-alt", default="", help="gate: a second admissible answer for --topic; either one passes")
    p.add_argument("--pace-from", type=int, default=None,
                   help="bench: full speed up to this many events, then the fixed event rate (100 K/s) with CPU steps")
    p.add_argument("--cpu-steps", default="all,4,2,1,0.5", help="bench --pace-from: TaskManager CPU limits (vCPUs)")
    p.add_argument("--step-minutes", type=float, default=3)
    a = p.parse_args()
    if a.candidate != "stock":
        a.candidate = str(Path(a.candidate).resolve())
    label = a.label or ("stock" if a.candidate == "stock" else Path(a.candidate).stem)
    rd = RUNS / f"{time.strftime('%m%d-%H%M%S')}-{a.mode}-{a.query}-{label}-{a.backend}"
    rd.mkdir(parents=True)
    (rd / "args.json").write_text(json.dumps(vars(a), indent=2))
    if a.candidate != "stock":
        shutil.copy(a.candidate, rd / "candidate.jar")
        (rd / "candidate.sha256").write_text(hashlib.sha256(Path(a.candidate).read_bytes()).hexdigest())
    cluster = Cluster(rd, a.backend, getattr(a, "pace_from", None))
    res = {"status": "ERROR"}

    def on_signal(signum, frame):
        raise KeyboardInterrupt(f"signal {signum}")
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    try:
        log(f"{rd.name}: starting cluster (REST {cluster.rest_port})")
        cluster.start()
        res = bench(cluster, a, rd) if a.mode == "bench" else gate(cluster, a, rd)
    except (Exception, KeyboardInterrupt) as e:
        res = {"status": "ERROR", "error": repr(e)}
        (rd / "traceback.txt").write_text(traceback.format_exc())
    finally:
        cluster.stop()
        res["run_dir"] = str(rd)
        (rd / "result.json").write_text(json.dumps(res, indent=2))
        log(f"result: {json.dumps({k: v for k, v in res.items() if k not in ('curve_t_events_rate', 'tests')})}")
        if a.mode == "gate":
            log(f"GATE {res.get('gate', 'ERROR')}")
    sys.exit(0 if res.get("status") != "ERROR" and res.get("gate", "PASS") == "PASS" else 1)

if __name__ == "__main__":
    main()
