import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener

_LOCK = threading.Lock()
_LATEST_METRICS = {
    "status": "initializing",
    "batchId": -1,
    "batchDurationMs": 0,
    "triggerIntervalMs": int(os.getenv("SPARK_TRIGGER_INTERVAL_MS", "5000")),
    "shufflePartitions": 4,
    "coresPerExecutor": int(os.getenv("SPARK_EXECUTOR_CORES", "1")),
    "numInputRows": 0,
    "inputRowsPerSecond": 0.0,
    "processedRowsPerSecond": 0.0,
    "maxOffsetsBehindLatest": 0,
    "avgOffsetsBehindLatest": 0.0,
    "stateCommitTimeMs": 0,
    "stateRowsTotal": 0,
    "stateMemoryBytes": 0,
}


# SparkSession.getActiveSession() is thread-local, so it is None inside the HTTP server
# thread. Capture the session once (listener is built on the main thread) and reuse it.
_SPARK = None


def _spark():
    return _SPARK or SparkSession._instantiatedSession


def _executor_ids(spark) -> list:
    """Executor IDs (without the driver) via the JVM SparkContext, which owns the scheduler backend."""
    seq = spark.sparkContext._jsc.sc().getExecutorIds()
    return [
        str(seq.apply(i)) for i in range(seq.length()) if str(seq.apply(i)) != "driver"
    ]


def _request_executors(spark, n: int) -> None:
    spark.sparkContext._jsc.sc().requestExecutors(int(n))


def _kill_executors(spark, ids: list) -> None:
    jlist = spark._jvm.java.util.ArrayList()
    for i in ids:
        jlist.add(str(i))
    seq = spark._jvm.org.apache.spark.api.python.PythonUtils.toSeq(jlist)
    spark.sparkContext._jsc.sc().killExecutors(seq)


class _AgentHTTPHandler(BaseHTTPRequestHandler):
    def _send_json(self, status_code: int, payload: dict) -> None:
        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        spark = _spark()
        executor_ids = _executor_ids(spark) if spark is not None else []

        with _LOCK:
            snapshot = dict(_LATEST_METRICS)

        snapshot["activeExecutors"] = len(executor_ids)
        snapshot["executorIds"] = executor_ids

        if self.path in ("/metrics", "/lag", "/healthz", "/"):
            self._send_json(200, snapshot)
        else:
            self._send_json(404, {"error": "Not found"})

    def do_POST(self) -> None:
        spark = _spark()
        if spark is None:
            self._send_json(503, {"error": "No active SparkSession"})
            return

        content_length = int(self.headers.get("Content-Length", 0))
        raw_body = (
            self.rfile.read(content_length).decode("utf-8") if content_length else "{}"
        )
        data = json.loads(raw_body)
        target_executors = int(data.get("targetExecutors", 1))

        current_ids = _executor_ids(spark)
        current_count = len(current_ids)

        if target_executors > current_count:
            delta = target_executors - current_count
            _request_executors(spark, delta)
            self._send_json(
                200,
                {
                    "action": "scale_up",
                    "previous": current_count,
                    "requestedTotal": target_executors,
                },
            )
        elif target_executors < current_count:
            delta = current_count - target_executors
            to_kill = sorted(
                current_ids,
                key=lambda x: int(x) if x.isdigit() else 0,
                reverse=True,
            )[:delta]
            _kill_executors(spark, to_kill)
            self._send_json(
                200,
                {
                    "action": "scale_down",
                    "previous": current_count,
                    "killed": to_kill,
                    "target": target_executors,
                },
            )
        else:
            self._send_json(200, {"action": "noop", "current": current_count})

    def log_message(self, format, *args) -> None:
        pass


def _ensure_server_started() -> None:
    if getattr(_ensure_server_started, "_started", False):
        return
    port = int(os.getenv("AUTOSCALER_AGENT_PORT", "8090"))
    server = ThreadingHTTPServer(("0.0.0.0", port), _AgentHTTPHandler)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    _ensure_server_started._started = True
    print(f"[AutoscalerAgent] Listening on 0.0.0.0:{port}")


class StatefulAutoscalerListener(StreamingQueryListener):
    def __init__(self) -> None:
        super().__init__()
        global _SPARK
        _SPARK = SparkSession.getActiveSession() or SparkSession._instantiatedSession
        _ensure_server_started()

    def onQueryStarted(self, event) -> None:
        spark = _spark()
        shuffle_parts = (
            int(spark.conf.get("spark.sql.shuffle.partitions", "4")) if spark else 4
        )
        with _LOCK:
            _LATEST_METRICS["status"] = "running"
            _LATEST_METRICS["shufflePartitions"] = shuffle_parts

    def onQueryProgress(self, event) -> None:
        progress = json.loads(event.progress.json)
        sources = progress.get("sources", [])
        kafka_metrics = sources[0].get("metrics", {}) if sources else {}
        state_ops = progress.get("stateOperators", [])

        commit_time = sum(op.get("commitTimeMs", 0) for op in state_ops)
        total_rows = sum(op.get("numRowsTotal", 0) for op in state_ops)
        mem_bytes = sum(op.get("memoryUsedBytes", 0) for op in state_ops)

        with _LOCK:
            _LATEST_METRICS.update(
                {
                    "status": "running",
                    "batchId": progress.get("batchId", -1),
                    "batchDurationMs": progress.get("batchDuration", 0),
                    "numInputRows": progress.get("numInputRows", 0),
                    "inputRowsPerSecond": round(
                        progress.get("inputRowsPerSecond", 0.0), 2
                    ),
                    "processedRowsPerSecond": round(
                        progress.get("processedRowsPerSecond", 0.0), 2
                    ),
                    "maxOffsetsBehindLatest": int(
                        kafka_metrics.get("maxOffsetsBehindLatest", 0)
                    ),
                    "avgOffsetsBehindLatest": float(
                        kafka_metrics.get("avgOffsetsBehindLatest", 0.0)
                    ),
                    "stateCommitTimeMs": commit_time,
                    "stateRowsTotal": total_rows,
                    "stateMemoryBytes": mem_bytes,
                }
            )

    def onQueryTerminated(self, event) -> None:
        with _LOCK:
            _LATEST_METRICS["status"] = "terminated"
