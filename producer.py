"""
Simulated banking transaction producer for the Hybrid Cloud AML PoC.

Generates 25 bounded transactions (20 normal + 5 smurfing fraud events targeting ACC_9999
under the 10,000,000 VND threshold within < 30 seconds) and publishes UTF-8 JSON payloads
to GCP Pub/Sub topic `bank-transactions`.
"""
import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

from config import MAX_MESSAGES_PER_RUN, load_pubsub_settings

CHANNELS = ("MOBILE_APP", "IBANKING", "ATM", "POS")
LOCATIONS = ("Ha Noi, VN", "Ho Chi Minh, VN", "Da Nang, VN", "Hai Phong, VN")
FRAUD_SOURCES = ("ACC_2001", "ACC_2002", "ACC_2003", "ACC_2004", "ACC_2005")
FRAUD_TARGET = "ACC_9999"


def build_transactions(
    normal_count: int = 20,
    fraud_count: int = 5,
    base_time: Optional[datetime] = None,
    seed: Optional[int] = None,
) -> List[Tuple[str, Dict[str, object]]]:
    """Build bounded (label, event_dict) pairs. Never generates more than MAX_MESSAGES_PER_RUN."""
    total = normal_count + fraud_count
    if total <= 0:
        raise ValueError("total message count must be positive")
    if total > MAX_MESSAGES_PER_RUN:
        raise ValueError(
            f"Safety cap exceeded: requested {total} messages > limit {MAX_MESSAGES_PER_RUN}"
        )
    if fraud_count > len(FRAUD_SOURCES):
        raise ValueError(f"fraud_count ({fraud_count}) cannot exceed {len(FRAUD_SOURCES)}")

    rng = random.Random(seed)
    start_ts = (base_time or datetime.now(timezone.utc)).astimezone(timezone.utc)
    normal_pool = [f"ACC_{i}" for i in range(1001, 1051)]
    events: List[Tuple[str, Dict[str, object]]] = []
    seq = 10001

    for idx in range(normal_count):
        src, dst = rng.sample(normal_pool, 2)
        ev_ts = start_ts + timedelta(seconds=idx * 0.5)
        events.append((
            "NORMAL",
            {
                "transaction_id": f"TXN_{seq}",
                "timestamp": ev_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "source_account": src,
                "destination_account": dst,
                "amount": rng.randrange(50_000, 5_000_001, 10_000),
                "currency": "VND",
                "channel": rng.choice(CHANNELS),
                "location": rng.choice(LOCATIONS),
            },
        ))
        seq += 1

    # 5 smurfing transfers from distinct senders to ACC_9999 within < 30 seconds
    fraud_start = start_ts + timedelta(seconds=10)
    for idx in range(fraud_count):
        ev_ts = fraud_start + timedelta(seconds=idx * 4)
        events.append((
            "SIMULATED_FRAUD",
            {
                "transaction_id": f"TXN_{seq}",
                "timestamp": ev_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "source_account": FRAUD_SOURCES[idx],
                "destination_account": FRAUD_TARGET,
                "amount": rng.randrange(9_200_000, 9_900_001, 50_000),
                "currency": "VND",
                "channel": "MOBILE_APP",
                "location": "Ha Noi, VN",
            },
        ))
        seq += 1

    return events


def publish_events(
    events: List[Tuple[str, Dict[str, object]]],
    delay_seconds: float = 0.5,
) -> int:
    """Publish each transaction JSON to the configured GCP Pub/Sub topic."""
    if len(events) > MAX_MESSAGES_PER_RUN:
        raise ValueError(f"Refusing to publish {len(events)} > {MAX_MESSAGES_PER_RUN} messages")

    try:
        from google.cloud import pubsub_v1
    except ImportError as exc:
        raise RuntimeError(
            "Missing dependency 'google-cloud-pubsub'. Install with: pip install -r requirements.txt"
        ) from exc

    settings = load_pubsub_settings(require_credentials=True)
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(settings.project_id, settings.topic_id)
    print(f"Publishing {len(events)} event(s) to {topic_path} (delay={delay_seconds}s)...")

    published = 0
    for idx, (label, event) in enumerate(events):
        payload = json.dumps(event, ensure_ascii=False).encode("utf-8")
        future = publisher.publish(topic_path, payload)
        msg_id = future.result(timeout=15)
        published += 1
        print(
            f"  [{idx + 1:02d}/{len(events)}] [{label}] "
            f"{event['transaction_id']} {event['source_account']} -> {event['destination_account']} "
            f"{event['amount']:,.0f} {event['currency']} @ {event['timestamp']} (msg_id={msg_id})"
        )
        if delay_seconds > 0 and idx < len(events) - 1:
            time.sleep(delay_seconds)

    print(f"Done: {published} message(s) published.")
    return published


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish 25 bounded banking transactions (20 normal + 5 smurfing) to GCP Pub/Sub."
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.5,
        help="Seconds to wait between messages (default: 0.5)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional random seed for reproducible test runs",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        events = build_transactions(seed=args.seed)
        publish_events(events, delay_seconds=args.delay)
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
