#!/usr/bin/env bash
# usage: test/mock_queue.sh
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); X=$(cd "$HERE/../../../.." && pwd)
T=$(mktemp -d); G=mockcommit$$; O=$X/build/nexmark-cluster/$G; mkdir -p "$O" "$T/bin" "$T/nx/results"
trap 'rm -rf "$T" "$O"' EXIT
printf '10.0.0.1\n10.0.0.2\n10.0.0.3\n10.0.0.4\n' > "$O/ips"
cat > "$T/bin/ssh" <<STUB
#!/usr/bin/env bash
cmd="\${@: -1}"; cmd="\${cmd//\/home\/ec2-user\/nx/$T/nx}"
if [[ \$cmd == *vm_setup.sh\ tmconf* ]]; then echo "restarted"; exit 0; fi
if [[ \$cmd == *vm_run.sh* ]]; then cmd=\$(echo "\$cmd" | sed "s#bash [^ ]*vm_run.sh#python3 $T/fake_vm_run.py#"); fi
cd "$T" && eval "\$cmd"
STUB
chmod +x "$T/bin/ssh"
cat > "$T/fake_vm_run.py" <<'PY'
import json, os, sys, time
arm, q = sys.argv[1], sys.argv[2]
kind, rate, iv = os.environ['KIND'], int(os.environ['RATE']), int(os.environ['INTERVAL_MS'])
th = {'stock': 18000, 'agent-v7adiff': 900, 'agent-v7bdiff': 300}[arm]
nx = os.path.dirname(os.path.abspath(__file__)) + '/nx'
time.sleep(1.05)
d = '%s/results/commit-%s-%s-%s-r%d-i%d-%s' % (nx, kind, arm, q, rate, iv, time.strftime('%m%d-%H%M%S'))
os.makedirs(d)
ok = iv >= th
s = {'kind': kind, 'arm': arm, 'query': q, 'rate': rate, 'interval_ms': iv, 'valid': True, 'failed': None,
     'interval_verdict': {'sustainable': ok, 'reasons': [] if ok else ['checkpoint took longer than the interval']},
     'latency': {'p50_ms': iv / 2.0 + 100, 'p99_ms': iv + 200.0, 'rows': 1000}}
json.dump(s, open(d + '/summary.json', 'w'))
open(d + '/runner.out', 'w').write(json.dumps({'kind': kind, 'arm': arm, 'interval_ms': iv, 'sustainable': ok}) + '\n')
PY
CL=$X/harness/diffckpt/commit/commit_lib.py
python3 "$CL" queue q9 > "$O/q.txt"
run() { PATH=$T/bin:$PATH BS_VM_KEY=/dev/null bash "$X/harness/nexmark-cluster/cluster.sh" queue "$G" "$1" >> "$T/queue.log" 2>&1 || echo "queue exited $?"; }
head -12 "$O/q.txt" > "$O/q-part.txt"; run "$O/q-part.txt"
n1=$(ls "$T/nx/results" | wc -l)
run "$O/q.txt"
n2=$(ls "$T/nx/results" | wc -l)
run "$O/q.txt"
n3=$(ls "$T/nx/results" | wc -l)
cat "$T/queue.log"
python3 "$CL" report "$O/results" --json "$T/report.json"
python3 - "$T/report.json" "$O/results" "$n1" "$n2" "$n3" <<'PY'
import json, os, sys
r = json.load(open(sys.argv[1]))['queries']['q9']; ok = True
def say(good, msg):
    global ok
    ok &= good; print(('ok  ' if good else 'FAIL'), msg)
for arm, th in (('stock', 18000), ('agent-v7adiff', 900), ('agent-v7bdiff', 300)):
    b = r[arm]['bisection']; s, f = b['shortest_ms'], b['failed_below_ms']
    good = b['done'] and s >= th and (f is None and s == 500 and th <= 500 or f is not None and f < th and s / f <= 1.5)
    say(good, '%s: shortest %s ms, failed %s ms (threshold %d), probes %s' % (arm, s, f, th, b['probes']))
    say(r[arm]['lat30']['interval_ms'] == 30000, '%s: latency run at 30 s' % arm)
    say(r[arm]['final'] is not None and r[arm]['final']['interval_ms'] == s, '%s: latency at commit at %s ms' % (arm, s))
runs = os.listdir(sys.argv[2])
say(sum(d.startswith('commit-final-') for d in runs) == 3, 'one final run per arm')
n1, n2, n3 = map(int, sys.argv[3:6])
say(0 < n1 < n2 and n2 == n3, 'interrupted queue: %d runs, resumed: %d, run again: %d (no new run)' % (n1, n2, n3))
say(len(runs) == n3, 'every run copied back (%d)' % len(runs))
sys.exit(0 if ok else 1)
PY
