#!/usr/bin/env bash
# Draws every paper figure that has its data in paper/data (into paper/figures/; the teaser is fig1.pdf), and checks the main
# table's numbers against the measured runs (scripts/check_table.py). Needs Python 3 with matplotlib, seaborn, pandas
# and numpy; the paper's font (Linux Biolinum O) is used if installed, else matplotlib's default.
# usage: scripts/figures.sh [NAME ...]     (NAME: aggregate teaser profile growth bounds safety lifetimes beyond runstrip
#                                          gainmap ladder lateness; default: all)
set -uo pipefail
if [[ ${1:-} == -h || ${1:-} == --help ]]; then sed -n '2,6p' "$0" | sed 's/^# \{0,1\}//'; exit 0; fi
R=$(cd "$(dirname "$0")/.." && pwd); cd $R/paper; mkdir -p figures
NAMES=${*:-aggregate teaser profile growth bounds safety lifetimes beyond runstrip gainmap ladder lateness}
ok=(); failed=(); LOG=$(mktemp)
for n in $NAMES; do
  if [[ $n == aggregate ]]; then cmd=(python3 figures/src/fig_aggregate.py figures/fig-aggregate.pdf); else cmd=(python3 figures/src/figs_paper.py $n); fi
  if "${cmd[@]}" > /dev/null 2> "$LOG.$n"; then ok+=($n); else failed+=($n); fi
done
echo "drawn (paper/figures/): ${ok[*]:-none}"
if [[ ${#failed[@]} -gt 0 ]]; then
  echo "FAILED: ${failed[*]}"; for n in "${failed[@]}"; do echo "--- $n:"; tail -5 "$LOG.$n"; done
  rm -f "$LOG"*; exit 1
fi
rm -f "$LOG"*
python3 $R/scripts/check_table.py
