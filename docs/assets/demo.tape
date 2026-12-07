# Demo: Spark stateful autoscaler scaling 1 -> 4 -> 1 executors under a Kafka burst.
#
# Layout (tmux, built by demo-session.sh):  top = watch get ssa, middle = watch get pods, bottom = shell.
# A status bar narrates the four stages from live data: normal load, Kafka spike, backlog drained, back to normal.
#
# Prerequisites: `make up build-load deploy` done; SSA Active with 1 executor and no lag.
# Needs:         vhs (brew install vhs), tmux, watch
# Render:        vhs docs/assets/demo.tape   (run from the project root; writes docs/assets/demo.gif)
#
# The real run is ~5.5 minutes; PlaybackSpeed 3 compresses it to ~2 minutes.

Output docs/assets/demo.gif

Set Shell "bash"
Set FontSize 14
Set Width 1250
Set Height 640
Set Padding 10
Set Theme "Dracula"
Set TypingSpeed 60ms
Set PlaybackSpeed 6

# --- silent setup: build the tmux layout (not shown) ---
Hide
Type "bash docs/assets/demo-session.sh"
Enter
Sleep 6s
Show

# --- 1. normal load: every signal is under its threshold ---
Sleep 25s

# --- 2. Kafka spike ---
Type "make -s spike"
Enter

# --- 3. watch it scale up, drain, then scale back down (real time ~4.5 min) ---
Sleep 300s
Sleep 12s
