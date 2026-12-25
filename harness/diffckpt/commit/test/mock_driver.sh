#!/usr/bin/env bash
# usage: test/mock_driver.sh
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); X=$(cd "$HERE/../../../.." && pwd)
T=$(mktemp -d); G=mockdriver$$; O=$X/build/nexmark-cluster/$G; mkdir -p "$O" "$T/bin" "$T/home/nx/results"
trap 'rm -rf "$T" "$O" "$X/harness/nexmark-cluster/.cluster-frozen-commit-$G.sh"' EXIT
printf '10.0.0.1\n10.0.0.2\n10.0.0.3\n10.0.0.4\n' > "$O/ips"; printf '172.31.0.1\n172.31.0.2\n172.31.0.3\n172.31.0.4\n' > "$O/hosts"
touch "$O/commit-setup-done"
cat > "$T/bin/ssh" <<STUB
#!/usr/bin/env bash
cmd="\${@: -1}"; cmd="\${cmd//\/home\/ec2-user\/nx/$T/home/nx}"
echo "ssh \$cmd" >> $T/ssh.log
case \$cmd in
  *8081/overview*) echo '{"taskmanagers":8,"slots-total":8}'; exit 0;;
  *vm_setup.sh\ tmconf*) echo restarted; exit 0;;
  *commit_vm.sh\ lib*) echo "lib: ok"; exit 0;;
  *commit_vm.sh*) echo "commit_vm ok"; exit 0;;
  *vm_run.sh*) cmd=\$(echo "\$cmd" | sed "s#bash [^ ]*vm_run.sh#python3 $T/fake_vm_run.py#");;
esac
cd "$T/home" && eval "\$cmd"
STUB
cat > "$T/bin/rsync" <<STUB
#!/usr/bin/env bash
# rsync -a -e "ssh ..." SRC... ec2-user@IP:DEST
args=("\$@"); n=\${#args[@]}; dest=\${args[\$((n-1))]#*:}; srcs=()
for ((i=0; i<n-1; i++)); do case \${args[\$i]} in -a) ;; -e) i=\$((i+1));; *) srcs+=("\${args[\$i]}");; esac; done
mkdir -p "$T/home/\$dest"; echo "rsync \${srcs[*]} -> \$dest" >> $T/rsync.log
for s in "\${srcs[@]}"; do if [[ \$s == */ ]]; then cp -r "\$s". "$T/home/\$dest"; elif [[ \$dest == */ ]]; then cp -r "\$s" "$T/home/\$dest"; else cp -r "\$s" "$T/home/\$dest"; fi; done
STUB
chmod +x "$T/bin/ssh" "$T/bin/rsync"
cat > "$T/fake_vm_run.py" <<'PY'
import json, os, sys, time
arm, q = sys.argv[1], sys.argv[2]
kind, rate, iv = os.environ['KIND'], int(os.environ['RATE']), int(os.environ['INTERVAL_MS'])
nx = os.path.dirname(os.path.abspath(__file__)) + '/home/nx'
for f in ('commit/commit_run.py', 'commit/commit_lib.py', 'commit/commit-consumer.jar', 'commit/sql/%s-kafka.sql' % q,
          'commit/commit_vm.sh', 'commit/kafka.tgz', 'timed_run.py', 'latency_lib.py', 'vm_run.sh'):
    assert os.path.exists(os.path.join(nx, f)), 'not shipped: ' + f
if arm != 'stock':
    assert os.path.exists(os.path.join(nx, 'agent-jars', '%s-%s.jar' % (arm, q))), 'no jar for ' + arm
time.sleep(1.05)
d = '%s/results/commit-%s-%s-%s-r%d-i%d-%s' % (nx, kind, arm, q, rate, iv, time.strftime('%m%d-%H%M%S'))
os.makedirs(d)
s = {'kind': kind, 'arm': arm, 'query': q, 'rate': rate, 'interval_ms': iv, 'job_interval_ms': iv, 'valid': True,
     'invalid': [], 'topic_deleted': True, 'consumer': {'drained': True, 'parse_errors': 0, 'records': 1000},
     'latency': {'p50_ms': iv / 2.0, 'negative': 0, 'counters': {'measured': 1000, 'no_time': 0}},
     'interval_verdict': {'sustainable': True, 'reasons': [], 'checkpoints': {'completed': 20}}}
json.dump(s, open(d + '/summary.json', 'w'))
open(d + '/runner.out', 'w').write(json.dumps({'kind': kind, 'arm': arm, 'valid': True}) + '\n')
PY
PATH=$T/bin:$PATH bash "$X/harness/diffckpt/measure_commit.sh" "$G" q9 smoke --fg --key /dev/null; rc=$?
L=$O/measure-commit.log
cat "$L" | grep -v '^ok ' | tail -25
ok=1
say() { if eval "$1"; then echo "ok   $2"; else echo "FAIL $2"; ok=0; fi; }
say '[[ $rc == 0 ]]' "driver exit 0"
say 'grep -q "MEASURE-COMMIT-DONE" "$L"' "log ends with MEASURE-COMMIT-DONE"
say 'grep -q "not set up again" "$L"' "a set-up healthy cluster is not set up again"
say '[[ $(ls "$O/results" | grep -c "^commit-smoke-") == 2 ]]' "two smoke runs copied back"
say '! grep -q "^FAIL" "$O/smoke-q9.txt" && grep -q "^PASS" "$O/smoke-q9.txt"' "smoke checks pass"
say 'grep -q "kafka-install 172.31.0.1" "$T/ssh.log" && grep -q "forward 172.31.0.1" "$T/ssh.log"' "Kafka on VM 0 advertised at its private IP, forwarders to it"
say '[[ -s "$O/commit-jars-q9.md5" ]]' "jar checksums recorded"
s=$(bash "$X/harness/diffckpt/measure_commit.sh" "$G" q9 status | head -1)
say '[[ "$s" == "no driver of $G is running" ]]' "status: $s"
[[ $ok == 1 ]]
