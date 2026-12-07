import datetime
import logging
import time

import kopf
import kubernetes
import requests
import urllib3
from prometheus_client import Gauge, start_http_server

kubernetes.config.load_incluster_config()
core_v1 = kubernetes.client.CoreV1Api()
custom_api = kubernetes.client.CustomObjectsApi()

# Prometheus metrics exposed on :9090 for Grafana / Alertmanager
PROM_CURRENT_EXEC = Gauge(
    "spark_autoscaler_current_executors",
    "Current active executors",
    ["namespace", "name"],
)
PROM_EFFECTIVE_MAX = Gauge(
    "spark_autoscaler_effective_max_executors",
    "Max executors capped by shuffle partitions",
    ["namespace", "name"],
)
PROM_BATCH_RATIO = Gauge(
    "spark_autoscaler_batch_duration_ratio",
    "batchDurationMs / triggerIntervalMs",
    ["namespace", "name"],
)
PROM_KAFKA_LAG = Gauge(
    "spark_autoscaler_max_offsets_behind",
    "Max Kafka offsets behind latest",
    ["namespace", "name"],
)
PROM_EXEC_CPU = Gauge(
    "spark_autoscaler_executor_cpu_ratio",
    "Average executor CPU utilization",
    ["namespace", "name"],
)
PROM_STATE_COMMIT = Gauge(
    "spark_autoscaler_state_commit_ms",
    "RocksDB state commit latency in ms",
    ["namespace", "name"],
)

RUNTIME_STATE = {}


@kopf.on.startup()
def configure(settings: kopf.OperatorSettings, **_):
    settings.posting.level = logging.INFO
    start_http_server(9090)


def parse_cpu_millicores(cpu_str: str) -> int:
    if cpu_str.endswith("n"):
        return int(int(cpu_str[:-1]) / 1_000_000)
    if cpu_str.endswith("u"):
        return int(int(cpu_str[:-1]) / 1_000)
    if cpu_str.endswith("m"):
        return int(cpu_str[:-1])
    return int(float(cpu_str) * 1000)


def get_executor_cpu_ratio(
    namespace: str, app_selector: str, cores_per_executor: int
) -> float:
    try:
        metrics = custom_api.list_namespaced_custom_object(
            group="metrics.k8s.io",
            version="v1beta1",
            namespace=namespace,
            plural="pods",
            label_selector=f"spark-role=executor,spark-app-selector={app_selector}",
        )
        items = metrics.get("items", [])
        if not items:
            return 0.0

        total_millicores = 0
        for pod in items:
            for c in pod.get("containers", []):
                total_millicores += parse_cpu_millicores(c["usage"]["cpu"])

        capacity_millicores = len(items) * cores_per_executor * 1000
        return round(total_millicores / max(capacity_millicores, 1), 3)
    except (
        kubernetes.client.ApiException,
        urllib3.exceptions.HTTPError,
        KeyError,
        ValueError,
    ):
        # metrics-server not ready / pod metrics missing or malformed: treat as "no CPU signal"
        return 0.0


def find_driver_pod(namespace: str, app_selector: str):
    pods = core_v1.list_namespaced_pod(
        namespace=namespace,
        label_selector=f"spark-role=driver,spark-app-selector={app_selector}",
    ).items
    for p in pods:
        if p.status.phase == "Running" and p.status.pod_ip:
            return p
    return None


@kopf.timer(
    "autoscale.spark.io", "v1alpha1", "sparkstreamingautoscalers", interval=10.0
)
def reconcile_autoscaler(spec, meta, patch, logger, **kwargs):
    name = meta["name"]
    namespace = meta["namespace"]
    key = f"{namespace}/{name}"

    app_selector = spec["targetAppSelector"]
    min_exec = int(spec.get("minExecutors", 1))
    max_exec = int(spec.get("maxExecutors", 4))
    cooldown_sec = int(spec.get("cooldownSeconds", 25))
    agent_port = int(spec.get("agentPort", 8090))

    thresholds = spec.get("thresholds", {})
    batch_ratio_up = float(thresholds.get("batchRatioScaleUp", 0.75))
    lag_up = int(thresholds.get("lagScaleUp", 500))
    cpu_up = float(thresholds.get("cpuRatioScaleUp", 0.75))
    batch_ratio_down = float(thresholds.get("batchRatioScaleDown", 0.25))
    cpu_down = float(thresholds.get("cpuRatioScaleDown", 0.30))
    up_streaks_needed = int(thresholds.get("consecutiveBreachesToScaleUp", 2))
    down_streaks_needed = int(thresholds.get("consecutiveBreachesToScaleDown", 4))

    state = RUNTIME_STATE.setdefault(
        key,
        {"up_streak": 0, "down_streak": 0, "last_scale_ts": 0.0, "last_action": "None"},
    )

    driver_pod = find_driver_pod(namespace, app_selector)
    if not driver_pod:
        patch.status["phase"] = "WaitingForDriver"
        patch.status["message"] = f"No Running driver pod for selector '{app_selector}'"
        return

    pod_ip = driver_pod.status.pod_ip
    try:
        resp = requests.get(f"http://{pod_ip}:{agent_port}/metrics", timeout=3)
        resp.raise_for_status()
        m = resp.json()
    except (requests.RequestException, ValueError) as exc:
        patch.status["phase"] = "AgentUnreachable"
        patch.status["message"] = str(exc)
        return

    if m.get("status") != "running" or m.get("batchId", -1) < 0:
        patch.status["phase"] = "WarmingUp"
        patch.status["message"] = "Waiting for first micro-batch to complete"
        return

    current_exec = int(m["activeExecutors"])
    cores_per_exec = max(int(m.get("coresPerExecutor", 1)), 1)
    shuffle_partitions = max(int(m.get("shufflePartitions", 4)), 1)

    # Enforce stateful shuffle partition ceiling
    partition_cap = max(1, shuffle_partitions // cores_per_exec)
    effective_max = min(max_exec, partition_cap)

    trigger_ms = max(int(m.get("triggerIntervalMs", 5000)), 1)
    batch_ratio = round(m["batchDurationMs"] / trigger_ms, 3)
    lag = int(m["maxOffsetsBehindLatest"])
    commit_ms = int(m["stateCommitTimeMs"])
    cpu_ratio = get_executor_cpu_ratio(namespace, app_selector, cores_per_exec)

    # Update Prometheus gauges
    PROM_CURRENT_EXEC.labels(namespace=namespace, name=name).set(current_exec)
    PROM_EFFECTIVE_MAX.labels(namespace=namespace, name=name).set(effective_max)
    PROM_BATCH_RATIO.labels(namespace=namespace, name=name).set(batch_ratio)
    PROM_KAFKA_LAG.labels(namespace=namespace, name=name).set(lag)
    PROM_EXEC_CPU.labels(namespace=namespace, name=name).set(cpu_ratio)
    PROM_STATE_COMMIT.labels(namespace=namespace, name=name).set(commit_ms)

    is_struggling = (
        (batch_ratio > batch_ratio_up and lag > lag_up)
        or (cpu_ratio > cpu_up and batch_ratio > (batch_ratio_up * 0.8))
        or (commit_ms > trigger_ms * 0.40)
    )
    is_underutilized = (
        batch_ratio < batch_ratio_down and lag == 0 and cpu_ratio < cpu_down
    )

    if is_struggling:
        state["up_streak"] += 1
        state["down_streak"] = 0
    elif is_underutilized:
        state["down_streak"] += 1
        state["up_streak"] = 0
    else:
        state["up_streak"] = 0
        state["down_streak"] = 0

    now = time.time()
    in_cooldown = (now - state["last_scale_ts"]) < cooldown_sec
    target = current_exec

    if not in_cooldown:
        if state["up_streak"] >= up_streaks_needed and current_exec < effective_max:
            target = min(effective_max, current_exec + 1)
        elif state["down_streak"] >= down_streaks_needed and current_exec > min_exec:
            target = max(min_exec, current_exec - 1)

    if target != current_exec:
        try:
            scale_resp = requests.post(
                f"http://{pod_ip}:{agent_port}/scale",
                json={"targetExecutors": target},
                timeout=5,
            )
            scale_resp.raise_for_status()
            state["last_scale_ts"] = now
            state["up_streak"] = 0
            state["down_streak"] = 0
            state["last_action"] = (
                f"{current_exec}->{target} at {datetime.datetime.now(datetime.UTC).strftime('%H:%M:%SZ')}"
            )
            kopf.info(
                spec,
                reason="ScaledExecutors",
                message=f"Scaled executors from {current_exec} to {target} (lag={lag}, batchRatio={batch_ratio}, cpu={cpu_ratio})",
            )
            current_exec = target
        except requests.RequestException as exc:
            logger.error(f"[{key}] Scaling API call failed: {exc}")

    # Patch CR status so `kubectl get ssa` shows live telemetry
    patch.status["phase"] = "Active"
    patch.status["currentExecutors"] = current_exec
    patch.status["effectiveMaxExecutors"] = effective_max
    patch.status["shufflePartitions"] = shuffle_partitions
    patch.status["batchRatio"] = str(batch_ratio)
    patch.status["kafkaLag"] = lag
    patch.status["executorCpuRatio"] = str(cpu_ratio)
    patch.status["stateCommitMs"] = commit_ms
    patch.status["lastScaleAction"] = state["last_action"]
