#!/usr/bin/env bash
# Builds the 3-pane tmux layout used by demo.tape, then attaches to it.
#   top    : watch kubectl get ssa      (autoscaler status)
#   middle : watch kubectl get pods     (executor pods appearing / disappearing)
#   bottom : a shell, where `make -s spike` is typed
# A narrator (demo-narrator.sh) keeps the status bar in step with the live data.
# Run from the project root. Requires tmux and watch.
set -eu
S=demo
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmux kill-session -t "$S" 2>/dev/null || true

SSA='watch -t -n 2 "kubectl --kubeconfig ./.kubeconfig get ssa -n spark-autoscale"'
PODS='watch -t -n 2 "kubectl --kubeconfig ./.kubeconfig -n=spark-autoscale get pods"'

tmux new-session -d -s "$S" -c "$PWD" -x 150 -y 36 "$SSA"
tmux select-pane -t "$S" -T "watch kubectl --kubeconfig ./.kubeconfig get ssa -n spark-autoscale"
tmux split-window -t "$S" -v -p 85 -c "$PWD" "$PODS"
tmux select-pane -t "$S" -T "watch kubectl --kubeconfig ./.kubeconfig -n=spark-autoscale get pods"
tmux split-window -t "$S" -v -p 55 -c "$PWD" "env PS1='\$ ' bash --noprofile --norc"
tmux select-pane -t "$S" -T "shell"

tmux set -t "$S" status on
tmux set -t "$S" status-interval 1
tmux set -t "$S" status-left-length 400
tmux set -t "$S" status-right ""
tmux set -t "$S" window-status-format ""
tmux set -t "$S" window-status-current-format ""
tmux set -t "$S" status-style "bg=#44475a,fg=#f8f8f2"
tmux set -t "$S" pane-border-status top
tmux set -t "$S" pane-border-format " #{pane_title} "
tmux set -t "$S" pane-border-style "fg=#6272a4"
tmux set -t "$S" pane-active-border-style "fg=#bd93f9"
tmux set -t "$S" status-left "#[bold] starting..."

tmux run-shell -b "bash '$HERE/demo-narrator.sh'"
tmux attach -t "$S"
