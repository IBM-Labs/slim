#!/usr/bin/env bash
# Progress: results/ysb/progress.txt. usage: QS="y1:1" vm_ysb_run.sh
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; O=$X/results/ysb; P=$O/progress.txt; mkdir -p $O
source $X/harness/runner/vm/env.sh; source $X/harness/ysb/vm/ysb-env.sh
for qt in $QS; do
  q=${qt%%:*}; [[ -f ~/stage/STOP ]] && { echo "STOP file: skipping $qt" >> $P; continue; }
  echo "$qt start $(date -u +%H:%M)" >> $P
  SKIP_FAULTS=1 CAP_USD=${CAP_USD:-35} FLOOR_JAR=$BS_YSB_DIR/y0-floor.jar SPEED_ROUNDS=2 SPEED_FACTOR=3 STAGE5_USD=8 \
    bash $X/harness/ysb/structured/orchestrate.sh $q > $X/build/structured-$qt-ysb.log 2>&1
  R=$(ls -td $X/build/structured-runs/$q-* | head -1); echo "$qt done $(date -u +%H:%M) $R" >> $P
done
[[ ${FAULTS:-1} == 1 ]] && bash $X/harness/ysb/vm_ysb_faults.sh
if [[ ${MEASURE:-1} == 1 ]]; then
  for qt in $QS; do R=$(grep "^$qt done " $P | tail -1 | awk '{print $4}'); [[ -n $R ]] && { echo "MEASURE $qt start $(date -u +%H:%M) $R" >> $P; bash $X/harness/ysb/vm_ysb_measure.sh $qt $R; echo "MEASURE $qt done $(date -u +%H:%M)" >> $P; }; done
fi
echo "ALLDONE $(date -u +%H:%M)" >> $P
