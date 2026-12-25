#!/usr/bin/env bash
# The agent's model: any Anthropic-compatible endpoint. The pipeline hands its agent sessions ANTHROPIC_BASE_URL,
# ANTHROPIC_AUTH_TOKEN and ANTHROPIC_DEFAULT_OPUS_MODEL (every session runs `claude --model opus`), read from
# ~/.exp2-agent-env, exactly as in the runs. This script starts a local relay (setup/model_relay.py, 127.0.0.1:18766, the
# runs' address) to your endpoint, writes that file (mode 600; also as ~/.config/agent-vm/model.env, the name the VM
# setup scripts read), and sends one request through it.
# usage: ANTHROPIC_API_KEY=... setup/model-env.sh            (Anthropic's API)
#        ANTHROPIC_BASE_URL=https://gateway ANTHROPIC_AUTH_TOKEN=... setup/model-env.sh   (a bearer-token gateway)
# env: ANTHROPIC_BASE_URL (default https://api.anthropic.com), ANTHROPIC_API_KEY or ANTHROPIC_AUTH_TOKEN,
#      AGENT_MODEL (default claude-opus-5-5, the runs' model; e.g. claude-sonnet-5-5 for the second model)
#      SLIM_RELAY_PORT (default 18766, the runs' address; change it if the port is taken)
#      stop: setup/model-env.sh stop
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); source "$HERE/versions.sh"
PORT=${SLIM_RELAY_PORT:-18766}; D=~/.config/agent-vm; ME=$D/model.env; PIDF=$D/relay.pid; mkdir -p $D; chmod 700 $D
if [[ ${1:-} == stop ]]; then [[ -f $PIDF ]] && kill "$(cat $PIDF)" 2>/dev/null; rm -f $PIDF; echo "relay stopped"; exit 0; fi
[[ -n ${ANTHROPIC_API_KEY:-}${ANTHROPIC_AUTH_TOKEN:-} ]] || { echo "set ANTHROPIC_API_KEY or ANTHROPIC_AUTH_TOKEN"; exit 1; }
MODEL=${AGENT_MODEL:-$AGENT_MODEL_DEFAULT}
[[ -f $PIDF ]] && kill "$(cat $PIDF)" 2>/dev/null || true
LOCAL=$(head -c 24 /dev/urandom | base64 | tr -dc A-Za-z0-9)
( umask 077
  UPSTREAM=${ANTHROPIC_BASE_URL:-https://api.anthropic.com} ANTHROPIC_API_KEY=${ANTHROPIC_API_KEY:-} \
    UPSTREAM_AUTH_TOKEN=${ANTHROPIC_AUTH_TOKEN:-} LOCAL_TOKEN=$LOCAL \
    setsid nohup python3 "$HERE/model_relay.py" $PORT > $D/relay.log 2>&1 < /dev/null &
  echo $! > $PIDF
  printf 'export ANTHROPIC_BASE_URL=http://127.0.0.1:%s\nexport ANTHROPIC_AUTH_TOKEN=%s\nexport ANTHROPIC_DEFAULT_OPUS_MODEL=%s\n' \
    $PORT "$LOCAL" "$MODEL" > $ME )
ln -sf $ME ~/.exp2-agent-env
sleep 2
code=$(curl -s -o /tmp/model-check.json -w '%{http_code}' http://127.0.0.1:$PORT/v1/messages -H "Authorization: Bearer $LOCAL" \
  -H 'anthropic-version: 2023-06-01' -H 'content-type: application/json' \
  -d "{\"model\":\"$MODEL\",\"max_tokens\":16,\"messages\":[{\"role\":\"user\",\"content\":\"Reply OK\"}]}")
if [[ $code == 200 ]]; then echo "[ok] $MODEL answers through the relay (127.0.0.1:$PORT); ~/.exp2-agent-env written"
else echo "[!!] HTTP $code from $MODEL: $(head -c 300 /tmp/model-check.json)"; exit 1; fi
echo "The relay runs until reboot; rerun this script after a reboot (the local token changes; nothing else needs to)."
