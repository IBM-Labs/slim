#!/usr/bin/env bash
# Prints one check-list line (never the token); exit 0 if the model answered (HTTP 200). usage: invab_vm_modelcheck.sh
[[ -r ~/.exp2-agent-env ]] || { echo "[!!] no ~/.exp2-agent-env: no model access on this VM"; exit 1; }
T=$(mktemp); trap 'rm -f $T' EXIT
code=$(bash -c '. ~/.exp2-agent-env; curl -sS -m 120 -o '"$T"' -w "%{http_code}" "$ANTHROPIC_BASE_URL/v1/messages" \
  -H "authorization: Bearer $ANTHROPIC_AUTH_TOKEN" -H "anthropic-version: 2023-06-01" -H "content-type: application/json" \
  -d "{\"model\":\"$ANTHROPIC_DEFAULT_OPUS_MODEL\",\"max_tokens\":16,\"messages\":[{\"role\":\"user\",\"content\":\"Reply with the word OK.\"}]}"' 2>&1)
r=$(python3 -c "import json,sys; d=json.load(open(sys.argv[1])); print('model', d.get('model'), '| reply', repr(''.join(c.get('text', '') for c in d.get('content', []))[:40]))" $T 2>/dev/null)
if [[ $code == 200 ]]; then echo "[ok] model reachable through bench-vm relay: HTTP 200, $r"
else echo "[!!] model NOT reachable through the relay: HTTP $code (rerun 'bench-vm relay GROUP' in the pod)"; exit 1; fi
