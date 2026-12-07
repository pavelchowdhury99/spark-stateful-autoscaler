import os
from collections.abc import Iterator

from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming.stateful_processor import (
    StatefulProcessor,
    StatefulProcessorHandle,
)

from spark_agent import StatefulAutoscalerListener

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP", "kafka.spark-autoscale.svc.cluster.local:9092"
)
TOPIC = os.getenv("KAFKA_TOPIC", "events")
WORK_ITERS = int(os.getenv("WORK_ITERS", "60000"))  # CPU cost per event
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/spark-checkpoints/stateful-job")


class UserSessionProcessor(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
        state_schema = T.StructType([T.StructField("count", T.IntegerType(), True)])
        self.state = handle.getValueState(
            "user_count", state_schema, ttlDurationMs=60000
        )

    def handleInputRows(
        self, key: tuple, rows: Iterator[Row], timerValues
    ) -> Iterator[Row]:
        user_name = key[0]
        curr = self.state.get()[0] if self.state.exists() else 0

        for _ in rows:
            # Simulate CPU & state serialization workload
            _ = sum(i * i for i in range(WORK_ITERS))
            curr += 1

        self.state.update((curr,))
        yield Row(name=user_name, count=curr)

    def close(self) -> None:
        pass


def main() -> None:
    spark = (
        SparkSession.builder.appName("Spark41StatefulKafkaAutoscaled")
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .getOrCreate()
    )
    spark.streams.addListener(StatefulAutoscalerListener())
    spark.sparkContext.setLogLevel("WARN")

    schema = T.StructType(
        [
            T.StructField("user", T.StringType(), True),
            T.StructField("value", T.IntegerType(), True),
        ]
    )

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", "2000")
        .load()
    )

    parsed_stream = (
        raw_stream.select(
            F.from_json(F.col("value").cast("string"), schema).alias("data")
        )
        .select("data.*")
        .filter(F.col("user").isNotNull())
    )

    stateful_stream = parsed_stream.groupBy("user").transformWithState(
        statefulProcessor=UserSessionProcessor(),
        outputMode="Complete",
        outputStructType=T.StructType(
            [
                T.StructField("name", T.StringType(), nullable=False),
                T.StructField("count", T.IntegerType(), nullable=False),
            ]
        ),
        timeMode="ProcessingTime",
    )

    query = (
        stateful_stream.writeStream.outputMode("update")
        .format("noop")
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="5 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
