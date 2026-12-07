"""
PySpark AML consumer for the Hybrid Cloud AML PoC.

Pulls a bounded batch of transaction events from GCP Pub/Sub subscription `spark-aml-sub`,
acknowledges received messages, loads them into a Spark DataFrame with an explicit schema,
aggregates over a sliding 1-minute event-time window, and flags potential smurfing accounts
where `unique_senders >= 3` AND `total_amount >= 30,000,000` VND.
"""
import argparse
import json
import os
import sys
from typing import Any, Dict, List

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from config import MAX_MESSAGES_PER_RUN, POC_ROOT, load_dotenv_file, load_pubsub_settings

TXN_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("source_account", StringType(), False),
    StructField("destination_account", StringType(), False),
    StructField("amount", LongType(), False),
    StructField("currency", StringType(), False),
    StructField("channel", StringType(), False),
    StructField("location", StringType(), False),
])


def pull_pubsub_batch(
    max_messages_per_pull: int = 30,
    max_pulls: int = 5,
) -> List[Dict[str, Any]]:
    """Pull bounded batches from GCP Pub/Sub and acknowledge successfully decoded messages."""
    try:
        from google.api_core.exceptions import DeadlineExceeded
        from google.cloud import pubsub_v1
    except ImportError as exc:
        raise RuntimeError(
            "Missing dependency 'google-cloud-pubsub'. Install with: pip install -r requirements.txt"
        ) from exc

    settings = load_pubsub_settings(require_credentials=True)
    subscriber = pubsub_v1.SubscriberClient()
    sub_path = subscriber.subscription_path(settings.project_id, settings.subscription_id)

    events: List[Dict[str, Any]] = []
    with subscriber:
        for _ in range(max_pulls):
            remaining = MAX_MESSAGES_PER_RUN - len(events)
            if remaining <= 0:
                break
            batch_limit = min(max_messages_per_pull, remaining)
            try:
                response = subscriber.pull(
                    request={"subscription": sub_path, "max_messages": batch_limit},
                    timeout=5.0,
                )
            except DeadlineExceeded:
                break

            if not response.received_messages:
                break

            ack_ids: List[str] = []
            for received in response.received_messages:
                raw_text = received.message.data.decode("utf-8")
                events.append(json.loads(raw_text))
                ack_ids.append(received.ack_id)

            if ack_ids:
                subscriber.acknowledge(request={"subscription": sub_path, "ack_ids": ack_ids})

    print(f"Pulled and acknowledged {len(events)} message(s) from {sub_path}.")
    return events


def create_spark_session(app_name: str = "poc-aml-pubsub-consumer") -> SparkSession:
    """Create a local SparkSession keeping scratch dirs off drive C."""
    load_dotenv_file()
    local_dir = os.environ.get(
        "SPARK_LOCAL_DIRS",
        str(POC_ROOT.parent / "_tmp" / "poc_aml_spark"),
    )
    os.makedirs(local_dir, exist_ok=True)
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.local.dir", local_dir)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def detect_aml_smurfing(
    spark: SparkSession,
    events: List[Dict[str, Any]],
    window_duration: str = "60 seconds",
    slide_duration: str = "15 seconds",
    min_unique_senders: int = 3,
    min_total_amount: int = 30_000_000,
) -> DataFrame:
    """Detect smurfing bursts per destination_account over an event-time sliding window."""
    if not events:
        return spark.createDataFrame(
            [],
            schema=(
                "destination_account STRING, window_start TIMESTAMP, window_end TIMESTAMP, "
                "total_txns BIGINT, unique_senders BIGINT, total_amount BIGINT"
            ),
        )

    df = spark.createDataFrame(events, schema=TXN_SCHEMA).withColumn(
        "event_ts", F.to_timestamp("timestamp")
    )

    windowed = (
        df.groupBy(
            F.window("event_ts", window_duration, slide_duration).alias("win"),
            F.col("destination_account"),
        )
        .agg(
            F.count("*").alias("total_txns"),
            F.countDistinct("source_account").alias("unique_senders"),
            F.sum("amount").cast("bigint").alias("total_amount"),
        )
        .filter(
            (F.col("unique_senders") >= min_unique_senders)
            & (F.col("total_amount") >= min_total_amount)
        )
    )

    # Keep the highest-risk window per destination_account so one burst emits one alert
    rank_spec = Window.partitionBy("destination_account").orderBy(
        F.col("unique_senders").desc(),
        F.col("total_amount").desc(),
        F.col("total_txns").desc(),
        F.col("win.start").asc(),
    )
    return (
        windowed.withColumn("_rn", F.row_number().over(rank_spec))
        .filter(F.col("_rn") == 1)
        .select(
            "destination_account",
            F.col("win.start").alias("window_start"),
            F.col("win.end").alias("window_end"),
            "total_txns",
            "unique_senders",
            "total_amount",
        )
        .orderBy(F.col("total_amount").desc())
    )


def print_alerts(alerts_df: DataFrame) -> int:
    """Display formatted AML alerts on stdout and return alert count."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    rows = alerts_df.collect()
    if not rows:
        print("No AML alerts triggered.")
        return 0

    print("\n" + "=" * 72)
    print(f"AML SMURFING ALERTS DETECTED: {len(rows)}")
    print("=" * 72)
    for row in rows:
        print(
            f"  Account        : {row['destination_account']}\n"
            f"  Window (UTC)   : {row['window_start']} .. {row['window_end']}\n"
            f"  Unique Senders : {row['unique_senders']}\n"
            f"  Total Txns     : {row['total_txns']}\n"
            f"  Total Amount   : {row['total_amount']:,} VND\n"
            f"  [ACTION] Tạm khóa chiều ghi nợ tài khoản {row['destination_account']}"
        )
        print("-" * 72)
    return len(rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Pull banking events from GCP Pub/Sub and run PySpark AML detection."
    )
    parser.add_argument(
        "--max-pulls",
        type=int,
        default=5,
        help="Maximum bounded Pub/Sub pull calls per run (default: 5)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        events = pull_pubsub_batch(max_messages_per_pull=30, max_pulls=args.max_pulls)
        if not events:
            print("Subscription queue is empty. Run producer.py first.")
            return 0
        spark = create_spark_session()
        try:
            alerts_df = detect_aml_smurfing(spark, events)
            print_alerts(alerts_df)
        finally:
            spark.stop()
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
