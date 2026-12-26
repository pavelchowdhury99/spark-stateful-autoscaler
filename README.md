# Spark Stateful Streaming Autoscaler (`spark-stateful-autoscaler`)

[![Quality & Manifest Checks](https://img.shields.io/github/actions/workflow/status/pavelchowdhury99/spark-stateful-autoscaler/quality-checks.yml?style=for-the-badge&logo=githubactions&logoColor=white&label=Quality%20%26%20Manifest%20Checks)](https://github.com/pavelchowdhury99/spark-stateful-autoscaler/actions/workflows/quality-checks.yml)
![Apache Spark 4.1](https://img.shields.io/badge/Apache%20Spark-4.1-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Structured Streaming](https://img.shields.io/badge/Structured%20Streaming-transformWithState-E25A1C?style=for-the-badge)
![RocksDB](https://img.shields.io/badge/State%20Store-RocksDB-4B5563?style=for-the-badge)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Operator%20(Kopf)-326CE5?style=for-the-badge&logo=kubernetes&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Lag%20Signal-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C?style=for-the-badge&logo=prometheus&logoColor=white)
![Python 3.12](https://img.shields.io/badge/Python-3.12%20(operator)-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Ruff](https://img.shields.io/badge/Code%20Style-Ruff-D7FF64?style=for-the-badge&logo=ruff&logoColor=black)


A state-aware Kubernetes autoscaler for **Apache Spark 4.1+ Structured Streaming** jobs that use `transformWithState` and **RocksDB** state stores.

Generic autoscalers (HPA, KEDA, Spark Dynamic Allocation) look at CPU or backlog alone. A stateful streaming job has extra constraints: state is sharded by `spark.sql.shuffle.partitions`, executors hold RocksDB state and shuffle blocks, and the real bottleneck is often state-commit I/O. This project scales executors **through the Spark driver itself**, using signals that understand those constraints.

### Key feature: scale up and down with no application restart

Scaling never restarts the Spark app. The driver, the running streaming query and its checkpoint stay up the whole time; only executors are added or removed, one at a time.

* **Scale up:** the operator asks the live driver for one more executor (`requestExecutors`). The query keeps processing while the new pod starts and joins.
* **Scale down:** the driver releases one executor (`killExecutors`) with `spark.decommission.enabled=true`, so the executor is drained instead of being deleted out from under the job.
* **No restart, no rebuild from the checkpoint.** There is no redeploy, no `spark-submit`, and no stop/start of the query, so a scale event causes no downtime and no reprocessing from the checkpoint. This is what makes autoscaling practical for stateful jobs, where a restart would mean reloading RocksDB state.

You can see this in the [demo](#demo) and in [observed behaviour](#46-observed-behaviour-local-kind-20000-message-burst): the executor count moves `1 → 4 → 1` while the driver pod and the query keep running.

---

## Demo

![Autoscaler demo: normal load, a Kafka spike scales executors 1 to 4, then they scale back down to 1](docs/assets/demo.gif)

Three live panes plus a narration bar (the bar is driven by the real cluster data):

| Pane | Command |
| :--- | :--- |
| top | `watch kubectl --kubeconfig ./.kubeconfig get ssa -n spark-autoscale` |
| middle | `watch kubectl --kubeconfig ./.kubeconfig -n=spark-autoscale get pods` |
| bottom | a shell where `make -s spike` is typed |

1. **Normal load.** Batch ratio, CPU, state-commit ms and lag all sit under the scale-up thresholds; one executor.
2. **Kafka spike.** Lag, batch ratio and CPU climb past their thresholds and the operator adds one executor per cooldown (1 → 4, capped by `shuffle.partitions`).
3. **Backlog drained.** Lag returns to 0 and executors are removed one at a time.
4. **Back to normal.** One executor again.

Re-record it from the project root with `vhs docs/assets/demo.tape` (needs `vhs`, `tmux` and `watch`; the cluster must be running and idle at 1 executor). The recording takes about 5.5 minutes in real time and is played back at 3x. The tape is [`docs/assets/demo.tape`](docs/assets/demo.tape); the layout and narration live in [`demo-session.sh`](docs/assets/demo-session.sh) and [`demo-narrator.sh`](docs/assets/demo-narrator.sh).

---

## Table of Contents

1. [Why standard autoscalers fail on stateful Spark](#1-why-standard-autoscalers-fail-on-stateful-spark)
2. [System architecture](#2-system-architecture)
3. [Component deep-dive](#3-component-deep-dive)
4. [Scaling logic](#4-scaling-logic)
5. [Repository structure](#5-repository-structure)
6. [Quick start (local `kind`)](#6-quick-start-local-kind)
7. [Running a load test](#7-running-a-load-test)
8. [`SparkStreamingAutoscaler` CRD reference](#8-sparkstreamingautoscaler-crd-reference)
9. [Observability and Prometheus metrics](#9-observability-and-prometheus-metrics)
10. [Local-dev notes and troubleshooting](#10-local-dev-notes-and-troubleshooting)
11. [CI checks](#11-ci-checks)
12. [Production considerations](#12-production-considerations)

---

## 1. Why standard autoscalers fail on stateful Spark

| Limitation | What HPA / KEDA / Dynamic Allocation do | What this project does |
| :--- | :--- | :--- |
| **Shuffle-partition ceiling** | Stateful operators shard state across `spark.sql.shuffle.partitions`. Adding executors beyond that number leaves them idle. | Reads `shufflePartitions` and `coresPerExecutor` from the live driver and caps `effectiveMax = min(maxExecutors, shufflePartitions / coresPerExecutor)`. |
| **Blind pod termination / app restarts** | An external controller deletes pods, losing shuffle blocks and forcing RocksDB state to be rebuilt from the checkpoint. | Scales through the driver's own `requestExecutors` / `killExecutors` with `spark.decommission.enabled=true`, so executors are drained rather than deleted. |
| **CPU-only blind spot** | State-heavy jobs stall on RocksDB commit latency while pod CPU looks low. | Combines four signals: micro-batch duration ratio, Kafka offset lag, RocksDB `stateCommitTimeMs`, and executor pod CPU (`metrics.k8s.io`). |

---

## 2. System architecture

Two cooperating pieces: an **agent inside the Spark driver** that exposes telemetry and a scale endpoint, and an **external Kopf operator** that makes decisions.

```mermaid
flowchart LR
  subgraph K8S["Kubernetes cluster · namespace spark-autoscale"]
    direction LR

    subgraph DRV["Spark driver pod"]
      JOB["stateful_kafka_job.py<br/>transformWithState + RocksDB"]
      LST["StatefulAutoscalerListener<br/>(StreamingQueryListener)"]
      HTTP["Agent HTTP server :8090<br/>GET /metrics · POST /scale"]
      SC["JVM SparkContext<br/>requestExecutors / killExecutors"]
      JOB -- "progress events" --> LST
      LST -- "latest metrics" --> HTTP
      HTTP -- "scale" --> SC
    end

    subgraph EXE["Spark executor pods 1..N"]
      E["Python workers<br/>RocksDB state shards"]
    end

    subgraph OP["Kopf operator pod"]
      REC["reconcile_autoscaler<br/>timer every 10 s"]
      PROM["Prometheus exporter :9090"]
      REC --> PROM
    end

    KAFKA[("Kafka · topic events")]
    CRD[["SparkStreamingAutoscaler CR<br/>(kubectl get ssa)"]]
    MS["metrics-server<br/>metrics.k8s.io"]
  end

  KAFKA -- "micro-batches" --> JOB
  JOB <-- "tasks / state" --> E
  SC -- "create / decommission pods" --> E
  REC -- "1 · GET /metrics" --> HTTP
  REC -- "2 · executor pod CPU" --> MS
  REC -- "3 · POST /scale" --> HTTP
  CRD -- "policy (spec)" --> REC
  REC -- "live status" --> CRD
```

### One reconcile cycle

```mermaid
sequenceDiagram
  autonumber
  participant OP as Kopf operator
  participant AG as Agent (driver :8090)
  participant MS as metrics-server
  participant SP as Spark (K8s scheduler backend)
  loop every 10 seconds
    OP->>AG: GET /metrics
    AG-->>OP: batchDurationMs, lag, stateCommitMs, activeExecutors, shufflePartitions
    OP->>MS: executor pod CPU usage
    MS-->>OP: cpuRatio
    OP->>OP: evaluate signals, update streaks, check cooldown
    alt streak reached and not in cooldown
      OP->>AG: POST /scale {targetExecutors: N}
      AG->>SP: requestExecutors(delta) or killExecutors(ids)
      SP-->>AG: pods created / decommissioned
    end
    OP->>OP: patch CR .status + Prometheus gauges
  end
```

---

## 3. Component deep-dive

### 3.1 Spark agent (`spark_agent/autoscaler_agent.py`)

Runs **inside the driver process**.

* `StatefulAutoscalerListener` is a PySpark `StreamingQueryListener`. The job registers it with `spark.streams.addListener(StatefulAutoscalerListener())`.
  *Note:* `spark.sql.streaming.streamingQueryListeners` only loads **JVM** classes, so it cannot be used for a Python listener.
* On `onQueryProgress` it records `batchId`, `batchDurationMs`, `numInputRows`, `inputRowsPerSecond`, `processedRowsPerSecond`, Kafka `maxOffsetsBehindLatest` / `avgOffsetsBehindLatest`, and the RocksDB state operator's `commitTimeMs`, `numRowsTotal`, `memoryUsedBytes`.
* A `ThreadingHTTPServer` on port `8090` serves:
  * `GET /metrics`: the snapshot above plus `shufflePartitions`, `coresPerExecutor`, `triggerIntervalMs`, `activeExecutors`, `executorIds`.
  * `POST /scale` with `{"targetExecutors": N}`: scales **up** with `requestExecutors(delta)`; scales **down** by `killExecutors` on the highest-numbered executor IDs (newest first).
* **Thread-safety detail:** `SparkSession.getActiveSession()` is thread-local and is `None` on the HTTP server thread. The agent captures the session once on the main thread (when the listener is constructed) and reads executor IDs / calls the scheduler through the JVM `SparkContext`. `requestExecutors` and `killExecutors` are not PySpark APIs, so they are invoked on `sparkContext._jsc.sc()`.

### 3.2 Kopf operator (`operator/kopf_autoscaler.py`)

* A `@kopf.timer` runs `reconcile_autoscaler` every 10 s per `SparkStreamingAutoscaler` resource.
* Locates the driver pod by labels `spark-role=driver,spark-app-selector=<targetAppSelector>` and calls its agent by pod IP.
* Reads executor CPU from `metrics.k8s.io/v1beta1` for pods labelled `spark-role=executor,spark-app-selector=<selector>`: `cpuRatio = sum(usage millicores) / (executors × coresPerExecutor × 1000)`.
* Tracks **breach streaks** and the **cooldown** in memory, calls `POST /scale`, and writes `.status` for `kubectl get ssa`.
* Exports Prometheus gauges on `:9090`.
* Status phases: `WaitingForDriver` (no running driver pod), `AgentUnreachable` (the agent endpoint refused or timed out), `WarmingUp` (agent up, no micro-batch yet), `Active`.

### 3.3 Sample job (`streaming_app/stateful_kafka_job.py`)

Reads JSON events from Kafka topic `events`, keeps a per-user counter in a `transformWithState` `StatefulProcessor` (`ValueState`, 60 s TTL) stored in RocksDB, and writes to the `noop` sink. Per-event CPU cost is configurable with `WORK_ITERS` (default `60000`), so a Kafka burst creates real backlog on a small cluster. Key settings: `spark.sql.shuffle.partitions=4`, 5 s processing-time trigger, `maxOffsetsPerTrigger=2000`.

### 3.4 Images and code delivery

| Image | Contains | Rebuild needed when |
| :--- | :--- | :--- |
| `spark-stateful-demo` | Spark 4.1.1, Kafka connector jars, `pandas`, `pyarrow`, `protobuf` | dependencies change |
| `spark-kopf-autoscaler` | Python 3.12, `kopf`, `kubernetes`, `requests`, `prometheus-client` | dependencies change |

**Application code is not baked into images.** The repo is mounted into the kind node (`kind-config.yaml` → `/repo`) and hostPath-mounted into the driver, executors and operator. Changing code only needs `make reload` (a pod restart), not an image rebuild or `kind load`.

---

## 4. Scaling logic

Evaluated every 10 s. Notation: `ratio = batchDurationMs / triggerIntervalMs`.

### 4.1 Hard ceiling

```
effectiveMax = min(maxExecutors, shufflePartitions / coresPerExecutor)
```
With `shuffle.partitions=4` and 1 core per executor the cap is 4, even if `maxExecutors` is higher.

### 4.2 Scale-up ("struggling") signal

A tick counts as a **breach** if **any** of these hold:

| Signal | Condition |
| :--- | :--- |
| Backpressure | `ratio > batchRatioScaleUp` **and** `lag > lagScaleUp` |
| Compute saturation | `cpuRatio > cpuRatioScaleUp` **and** `ratio > 0.8 × batchRatioScaleUp` |
| State bottleneck | `stateCommitTimeMs > 0.40 × triggerIntervalMs` |

After `consecutiveBreachesToScaleUp` consecutive breaches (and no cooldown) → `target = min(effectiveMax, current + 1)`.

### 4.3 Scale-down ("underutilised") signal

A tick counts as **underutilised** only if **all** hold: `ratio < batchRatioScaleDown`, `lag == 0`, `cpuRatio < cpuRatioScaleDown`.
After `consecutiveBreachesToScaleDown` consecutive ticks (and no cooldown) → `target = max(minExecutors, current - 1)`.

### 4.4 Rules that apply to both

* **One executor per step.** Scaling moves by ±1, never a jump.
* **Cooldown.** After any scale action, no further action for `cooldownSeconds`.
* **Streaks reset** whenever the signal flips or a scale action fires, so a single noisy tick never scales.
* **Asymmetric patience:** scale-up needs few breaches (default 2); scale-down needs many (default 4).

### 4.5 Choosing `batchRatioScaleDown`

Even with no input, a micro-batch is not free: state-store timers/TTL, empty batches and Python worker round-trips cost a fixed amount per trigger. On the demo job an idle batch takes about **2 s of a 5 s trigger (ratio ≈ 0.4)**. `batchRatioScaleDown` must sit **above your job's idle ratio** (the sample policy uses `0.5`), otherwise the "all of" condition can never be met and the job never scales down. Measure your idle ratio first (`make status`, with no load) and set the threshold above it.

### 4.6 Observed behaviour (local `kind`, 20,000-message burst)

* Scale-up: `1 → 2 → 3 → 4` executors in about 90 s, one step per cooldown. Kafka lag fell `5648 → 4036 → 2424 → 812 → 0` as executors were added.
* The ceiling held at 4 (= `shuffle.partitions`).
* Scale-down (with `batchRatioScaleDown: 0.5`): once lag hit 0 and CPU dropped, the operator went `4 → 3 → 2 → 1` in about 80 s (`4->3` at 16:39:06Z, `2->1` at 16:40:27Z), then stayed at `minExecutors=1`. The driver never restarted and the query kept running throughout.
* With the original `batchRatioScaleDown: 0.25` the job sat at 4 executors indefinitely, because the idle ratio (~0.4) never fell below it (see 4.5).

---

## 5. Repository structure

```text
spark-stateful-autoscaler/
├── .github/workflows/            # quality-checks.yml: Ruff, syntax, manifests, shell/Docker lint
├── Makefile                      # kind lifecycle, deploy, reload, spike, status
├── kind-config.yaml              # kind node config: mounts the repo at /repo
├── README.md
├── docs/assets/                  # demo.tape (VHS), demo-session.sh + demo-narrator.sh (tmux layout), demo.gif
├── bootstrap.sh                  # legacy one-shot generator; NOT kept in sync, use the repo files directly
├── docker/
│   ├── Dockerfile.spark          # Spark 4.1.1 + Kafka jars + pandas/pyarrow/protobuf (no app code)
│   └── Dockerfile.operator       # Python 3.12 + operator dependencies (no app code)
├── k8s/
│   ├── 00-namespace-rbac-crd.yaml    # namespace, ServiceAccount, RBAC, SSA CRD
│   ├── 01-kafka.yaml                 # single-node KRaft Kafka
│   ├── 02-spark-driver.yaml          # driver Deployment + headless Service
│   └── 03-kopf-operator-and-cr.yaml  # operator Deployment + sample SSA policy
├── operator/
│   ├── kopf_autoscaler.py        # reconcile loop, scaling decisions, Prometheus exporter
│   └── requirements.txt
├── spark_agent/
│   ├── __init__.py
│   └── autoscaler_agent.py       # StreamingQueryListener + HTTP agent
└── streaming_app/
    └── stateful_kafka_job.py     # transformWithState + RocksDB demo job
```

---

## 6. Quick start (local `kind`)

### Prerequisites
`docker` (or Colima), `kind`, `kubectl`, `make`. **On Apple Silicon use a native `aarch64` Docker VM** (see [section 10](#10-local-dev-notes-and-troubleshooting)); an emulated `x86_64` VM makes every build and JVM start many times slower.

```bash
make up           # kind cluster (repo mounted at /repo) + metrics-server
make build-load   # build Spark + operator images, load into kind (one-time)
make deploy       # CRD/RBAC, Kafka (+ creates topic "events"), driver, operator
```

Healthy end state in `kubectl --kubeconfig ./.kubeconfig get pods -n spark-autoscale`: `kafka`, `spark-kopf-autoscaler`, `spark-stateful-driver`, and one executor pod, all `Running`. The SSA moves `AgentUnreachable → WarmingUp → Active` over the first minute or two while the driver and first executor start.

### Iterating on code

```bash
make reload       # restarts driver + operator; picks up edited code. No image rebuild.
```
Rebuild images (`make build-load`) only when dependencies in the Dockerfiles / `requirements.txt` change.

### Makefile targets

| Target | Purpose |
| :--- | :--- |
| `up` / `down` | create / delete the kind cluster |
| `build-load` | build and load images (one-time / on dependency change) |
| `deploy` | apply manifests, wait for Kafka, create the `events` topic |
| `reload` | restart driver and operator to pick up code changes |
| `status` | `kubectl get ssa -w` (live autoscaler status, **runs until Ctrl-C**) |
| `pods` | `kubectl get pods -w` (**runs until Ctrl-C**) |
| `spike` | produce a 20,000-event burst into topic `events` |
| `logs-operator` | follow operator logs |

All `kubectl` calls use the project's own `./.kubeconfig`, so they never touch your default kube-context.

---

## 7. Running a load test

Use three terminals:

```bash
make status    # 1: autoscaler view
make pods      # 2: executor pods appearing / disappearing
make spike     # 3: inject the burst (run once the SSA is Active with 1 executor)
```

Expected sequence:

1. `LAG` jumps to several thousand, `BATCHRATIO` goes above 1, `CPU` approaches 0.8–0.9.
2. After two consecutive breaches the operator scales `1 → 2`; further steps follow every cooldown until 4 (the shuffle-partition cap) or the backlog clears.
3. Once `LAG` is 0 and `BATCHRATIO` / `CPU` fall below the scale-down thresholds for `consecutiveBreachesToScaleDown` ticks, executors are removed one at a time back to `minExecutors`.

Status example:
```text
NAME                        PHASE    EXECUTORS   MAXCAP   LAG    BATCHRATIO   CPU     COMMITMS   LASTACTION
stateful-kafka-autoscaler   Active   3           4        2424   1.52         0.875   298        2->3 at 16:34:15Z
```

If `LASTACTION` or the executor count looks wrong, read the full status (it has a `message` field):
```bash
kubectl --kubeconfig ./.kubeconfig get ssa -n spark-autoscale -o jsonpath='{.items[0].status}'
```

---

## 8. `SparkStreamingAutoscaler` CRD reference

```yaml
apiVersion: autoscale.spark.io/v1alpha1
kind: SparkStreamingAutoscaler
metadata:
  name: stateful-kafka-autoscaler
  namespace: spark-autoscale
spec:
  targetAppSelector: spark-stateful-demo   # label spark-app-selector on driver and executors
  minExecutors: 1
  maxExecutors: 4                          # further capped by shuffle.partitions / coresPerExecutor
  cooldownSeconds: 20                      # minimum gap between scale actions
  agentPort: 8090
  thresholds:
    batchRatioScaleUp: 0.75                # ratio above this counts toward scale-up
    lagScaleUp: 500                        # minimum Kafka lag for the backpressure signal
    cpuRatioScaleUp: 0.75                  # executor CPU above this counts toward scale-up
    batchRatioScaleDown: 0.5               # must be ABOVE the job's idle ratio (see 4.5)
    cpuRatioScaleDown: 0.30
    consecutiveBreachesToScaleUp: 2        # consecutive 10 s ticks before +1 executor
    consecutiveBreachesToScaleDown: 4      # consecutive 10 s ticks before -1 executor
```

Printer columns (`kubectl get ssa`): `PHASE`, `EXECUTORS`, `MAXCAP`, `LAG`, `BATCHRATIO`, `CPU`, `COMMITMS` (RocksDB state-commit latency of the latest batch, in ms), `LASTACTION`.

---

## 9. Observability and Prometheus metrics

The operator exposes `/metrics` on port **9090**, labelled by `namespace` and `name`:

| Metric | Description |
| :--- | :--- |
| `spark_autoscaler_current_executors` | Executors currently attached to the driver |
| `spark_autoscaler_effective_max_executors` | Max allowed after the shuffle-partition cap |
| `spark_autoscaler_batch_duration_ratio` | `batchDurationMs / triggerIntervalMs` |
| `spark_autoscaler_max_offsets_behind` | Max Kafka partition lag |
| `spark_autoscaler_executor_cpu_ratio` | Average executor CPU utilisation |
| `spark_autoscaler_state_commit_ms` | RocksDB state commit latency in the latest batch |

Quick checks:
```bash
make logs-operator
kubectl --kubeconfig ./.kubeconfig exec -n spark-autoscale deploy/spark-kopf-autoscaler -- \
  python -c "import requests;print(requests.get('http://spark-stateful-driver.spark-autoscale.svc.cluster.local:8090/metrics').text)"
```

---

## 10. Local-dev notes and troubleshooting

* **Use a native Docker VM on Apple Silicon.** With Colima: `colima start <profile> --arch aarch64 --vm-type vz --cpu 6 --memory 8`. An `x86_64` VM on an arm64 Mac emulates everything and is very slow. Give the VM at least 8 GB: driver + up to 4 executors + Kafka + operator + metrics-server need it.
* **Your default kubectl context may be a real cluster.** Use `make` targets or `--kubeconfig ./.kubeconfig`.
* **`make status` / `make pods` never exit** (`-w`). Ctrl-C to stop.
* **First start is slow** (image pulls, JVM startup, executor registration). Allow 1–3 minutes before the SSA reaches `Active`.

| Symptom | Cause / fix |
| :--- | :--- |
| Driver `CrashLoopBackOff`, `PACKAGE_NOT_INSTALLED pandas` | `transformWithState` needs `pandas`, `pyarrow`, `protobuf` in the image (they are in `Dockerfile.spark`). |
| `ImportError: cannot import name 'descriptor' from 'google.protobuf'` | `protobuf` missing from the image. |
| `ClassNotFoundException: spark_agent.StatefulAutoscalerListener` | Do not use `spark.sql.streaming.streamingQueryListeners` for a Python listener; register with `spark.streams.addListener(...)`. |
| `UnknownTopicOrPartitionException` | Topic `events` missing. `make deploy` creates it; Spark's Kafka reader does not auto-create topics. |
| SSA `AgentUnreachable` | Driver not up yet or restarting. Read `.status.message` and `kubectl logs deploy/spark-stateful-driver --previous`. |
| SSA `WarmingUp` for a long time | No micro-batch completed yet; check the driver log and that executors are `Running`. |
| `EXECUTORS` stuck at 0 / `POST /scale` 503 | Agent running without a captured SparkSession (fixed; see 3.1). |
| Never scales down | `batchRatioScaleDown` is below the job's idle ratio (see 4.5). |
| Kopf `kopf.logging` AttributeError | Use stdlib `logging.INFO` for `settings.posting.level`. |

---

## 11. CI checks

`.github/workflows/quality-checks.yml` runs on every push and pull request to `main` (and on demand):

| Job | What it checks |
| :--- | :--- |
| Ruff Lint & Format | `ruff format --check` and `ruff check`, pinned to the same version as the pre-commit hook |
| Python Syntax Check | byte-compiles the operator, agent and job on Python 3.12 |
| Validate Kubernetes Manifests | YAML syntax for `k8s/`, then `kubeconform -strict` against the Kubernetes schemas (the custom `SparkStreamingAutoscaler` resource has no published schema and is skipped) |
| Shell, Dockerfile & Makefile Lint | `shellcheck` on the demo scripts, `hadolint` on both Dockerfiles, and a `make -n` dry run |

Run the same checks locally:
```bash
uvx ruff@0.17.6 format --check . && uvx ruff@0.17.6 check .
python -m compileall -q operator spark_agent streaming_app
make -n up build-load deploy reload spike >/dev/null
```

---

## 12. Production considerations

* **Durable checkpoints.** Point `CHECKPOINT_DIR` at object storage (`s3a://`, `gs://`, `abfss://`) or an RWX PVC, not `/tmp`. With `/tmp`, a driver restart loses state and resumes at the latest Kafka offset.
* **Protect the driver.** Annotate the driver pod with `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"` (or `karpenter.sh/do-not-disrupt: "true"`).
* **Align shuffle partitions with target scale.** Set `spark.sql.shuffle.partitions` to a multiple of `maxExecutors × coresPerExecutor` (e.g. 16 or 32 for up to 8 single-core executors) so state spreads evenly at every step.
* **Bake code into images.** The hostPath mounts are for local iteration only. In production, build the app and agent into the image and drop the `/repo` mounts and `volumes`.
* **Operator state is in memory.** Streaks and cooldown reset if the operator restarts; run a single replica.
* **Agent is unauthenticated** on port 8090; restrict it with a `NetworkPolicy` so only the operator can reach it.
* **Tune thresholds to your job**, in particular `batchRatioScaleDown` (idle ratio) and `lagScaleUp` (your normal Kafka lag).

<!-- sync check: 2026-12-26 #2 -->
