#!/usr/bin/env bash
# wall clock and a $10 budget, archive everything. usage: agent.sh QUERY
set -uo pipefail
source ~/.exp2-agent-env
q=$1
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming
R=$X/build/agent-runs/$q-$(date +%m%d-%H%M)
mkdir -p $R
"$X/harness/runner/vm/stage_agent.sh" "$q" > "$R/stage.log" 2>&1 || { echo "staging failed"; cat "$R/stage.log"; exit 1; }
sudo rm -rf /var/log/exp1/* && sudo chown exp1agent: /var/log/exp1
cat > /tmp/agent-prompt.txt <<'EOF'
Read ~/work/TASK.md and carry out the task it describes. Everything you need is in ~/work/. Work autonomously within the time limit in the task; finish by leaving ~/work/final.jar and ~/work/REPORT.md.
EOF
sudo cp /tmp/agent-prompt.txt /var/log/exp1/prompt.txt && sudo chmod 644 /var/log/exp1/prompt.txt
date -Is > "$R/started"
sudo -u exp1agent env -i HOME=/home/exp1agent PATH=/usr/local/bin:/usr/bin:/bin \
  ANTHROPIC_BASE_URL="$ANTHROPIC_BASE_URL" ANTHROPIC_AUTH_TOKEN="$ANTHROPIC_AUTH_TOKEN" \
  ANTHROPIC_DEFAULT_OPUS_MODEL="$ANTHROPIC_DEFAULT_OPUS_MODEL" CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 \
  bash -c 'cd ~/work && date -Is > ~/work/START && timeout 47m /opt/exp1/bin/claude -p "$(cat /var/log/exp1/prompt.txt)" \
    --model opus --max-budget-usd 10 --dangerously-skip-permissions --output-format stream-json --verbose \
    > /var/log/exp1/transcript.jsonl 2> /var/log/exp1/stderr.log < /dev/null'
echo "exit $?" > "$R/exit"
date -Is > "$R/ended"
for p in $(ps -eo pid,args | awk '$2=="python3" && $3=="./run.py" && /--label agent/ {print $1}'); do kill -TERM "$p"; done
sleep 10
sudo cp /var/log/exp1/* "$R/" 2>/dev/null
sudo cp -r /home/exp1agent/work "$R/work"
sudo chown -R ec2-user: "$R"
rm -rf "$R/work/target" "$R/work/examples/target"
grep '"type":"result"' "$R/transcript.jsonl" | python3 -c "
import json,sys
for l in sys.stdin:
    d=json.loads(l); print('agent result:', d.get('subtype'), 'cost', d.get('total_cost_usd'), 'turns', d.get('num_turns'))" | tee "$R/agent-result.txt"
echo "$R"
