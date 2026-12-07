#!/usr/bin/env bash
# Keeps the tmux status bar describing what the live data shows right now.
# Stages are driven by the actual cluster state, so the text can never disagree with the panes:
#   1 normal load -> 2 Kafka spike (scaling up) -> 3 backlog drained (scaling down) -> 4 back to normal
# Thresholds below mirror the sample policy in k8s/03-kopf-operator-and-cr.yaml (batch trigger = 5 s).
S=demo
KC=./.kubeconfig
RATIO_UP=0.75; CPU_UP=0.75; LAG_UP=500; COMMIT_UP=2000   # commit = 0.40 x 5000 ms trigger
stage=1; max=1
set_bar() { tmux set -t "$S" status-left "$1" 2>/dev/null; }

while tmux has-session -t "$S" 2>/dev/null; do
  read -r exec lag ratio cpu commit < <(
    kubectl --kubeconfig "$KC" --request-timeout=8s get ssa -n spark-autoscale --no-headers 2>/dev/null \
      | awk '{print $3,$5,$6,$7,$8}')
  exec=${exec:-1}; lag=${lag:-0}; ratio=${ratio:-0}; cpu=${cpu:-0}; commit=${commit:-0}
  [[ "$exec" =~ ^[0-9]+$ ]] || exec=1
  [[ "$lag" =~ ^[0-9]+$ ]] || lag=0
  (( exec > max )) && max=$exec

  case $stage in
    1) (( lag > LAG_UP || exec > 1 )) && stage=2 ;;
    2) (( max > 1 && lag == 0 )) && stage=3 ;;
    3) (( exec == 1 )) && stage=4 ;;
  esac

  case $stage in
    1) set_bar "#[bg=#50fa7b,fg=black,bold] 1 NORMAL LOAD #[default,bold] ratio $ratio(<$RATIO_UP) cpu $cpu(<$CPU_UP) commit ${commit}ms(<${COMMIT_UP}) lag $lag(<$LAG_UP): all under thresholds" ;;
    2) set_bar "#[bg=#ff5555,fg=black,bold] 2 KAFKA SPIKE #[default,bold] lag $lag ratio $ratio cpu $cpu commit ${commit}ms: scaling UP, +1 executor per cooldown ($exec/4)" ;;
    3) set_bar "#[bg=#f1fa8c,fg=black,bold] 3 BACKLOG DRAINED #[default,bold] lag $lag ratio $ratio cpu $cpu: idle again, scaling DOWN gradually ($exec, min 1)" ;;
    4) set_bar "#[bg=#8be9fd,fg=black,bold] 4 BACK TO NORMAL #[default,bold] 1 executor again. Full cycle: 1 -> $max -> 1 (cap = shuffle.partitions)" ;;
  esac
  sleep 2
done
