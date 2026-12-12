"""Reply recorded transaction events into Redpanda in realistic order. """
import json
import random
from datetime import datetime
from pathlib import Path
from typing import NamedTuple
from datetime import date, datetime, timedelta

import os
import uuid
from dotenv import load_dotenv
from common.log_config import setup_logging

import logging
import time
from typing import Any
from confluent_kafka import Producer

logger = logging.getLogger(__name__)

class Event(NamedTuple):
    """One good event: its timestamp (for ordering) and the original line (sent unchanged)"""
    event_ts: datetime
    raw: str

def load_events(streaming_dir: Path) -> list[Event]:

    """
    Load all events from the given directory, parse them, and return a list of Event objects.
    Read every transactio_events_*.jsonl file in the directory and return all events sorted by event_ts.
    The original line is kept unchanged, so the producer sends exactly what the source wrote.
    """

    events: list[Event] = []
    for file_path in sorted(streaming_dir.glob("transaction_events_*.jsonl")):
        with file_path.open(encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line.strip():
                    continue
                record = json.loads(line)
                ts = datetime.fromisoformat(record["event_ts"])
                events.append(Event(event_ts=ts, raw=line))
    events.sort(key=lambda e: e.event_ts)
    return events


def message_key(raw: str) -> str:
    """
    Return a key for the given raw event line.
    The key is used to ensure that events with the same key are sent to the same partition in Redpanda.
    """
    try:
        record = json.loads(raw)
    except json.JSONDecodeError:
        return None
    account_id = record.get("account_id") if isinstance(record, dict) else None
    if not account_id:
        return None
    return str(account_id).encode("utf-8")

class ReplayItem(NamedTuple):
    """One event to be sent to Redpanda, with its key and the original line (sent unchanged)"""
    arrival_ts: datetime
    raw: str

def load_malformed(streaming_dir: Path) -> dict[date, list[str]]:
    """
    Load all malformed events from the given directory, parse them, and return a dictionary of date to list of raw lines.
    Read every malformed_events_*.jsonl file in the directory and return all events grouped by date.
    The original line is kept unchanged, so the producer sends exactly what the source wrote.
    """
    by_day: dict[date, list[str]] = {}
    for file_path in sorted(streaming_dir.glob("malformed_events_*.jsonl")):
        day = date.fromisoformat(file_path.stem.split("_")[-1])    
        with file_path.open(encoding="utf-8") as f:
            by_day[day] = [line.rstrip("\n") for line in f if line.strip()]
    return by_day


def schedule_malformed(by_day: dict[date, list[str]], rng: random.Random) -> list[ReplayItem]:
    """
    Schedule the malformed events to be sent to Redpanda in a realistic order.
    The events are scheduled to arrive at random times within the day they were recorded.
    """
    items: list[ReplayItem] = []
    for day, lines in sorted(by_day.items()):
        start = datetime.combine(day, datetime.min.time())        # 00:00:00 that day
        for raw in lines:
            offset = timedelta(seconds=rng.uniform(0, 86399))           # BLANK 2
            items.append(ReplayItem(arrival_ts=start + offset, raw=raw))
    return items

def schedule_events(events: list[Event], jitter_fraction: float, max_jitter: timedelta, rng: random.Random) -> list[ReplayItem]:
    """
    Schedule the events to be sent to Redpanda in a realistic order.
    The events are scheduled to arrive at random times within a jitter window around their original timestamp.

    Give each good event an arrival time: its event_ts, plus a random delay for a small fraction.
    """
    items: list[ReplayItem] = []
    for event in events:
        arrival = event.event_ts
        if rng.random() < jitter_fraction:
            arrival += timedelta(seconds=rng.uniform(0, max_jitter.total_seconds()))
        items.append(ReplayItem(arrival_ts=arrival, raw=event.raw))
    return items

def build_replay(events: list[Event], malformed_by_day: dict[date, list[str]], jitter_fraction: float, max_jitter: timedelta, seed: int) -> list[ReplayItem]:
    """
    Build a replay schedule for all events and malformed events.
    The events are scheduled to arrive at random times within a jitter window around their original timestamp.
    The malformed events are scheduled to arrive at random times within the day they were recorded.

    Build the final send order: good events (with jitter) + malformed lines, sorted by arrival time.
    """
    rng = random.Random(seed)
    items = schedule_events(events, jitter_fraction, max_jitter, rng) + schedule_malformed(malformed_by_day, rng)
    items.sort(key=lambda item: item.arrival_ts)
    return items


def make_producer(bootstrap_servers: str) -> Producer:
    """Kafka producer that waits for safe storage and never duplicates on retry."""
    return Producer({
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",                 # confirmed only once safely stored
        "enable.idempotence": True,    # retries can't create duplicates in the topic
        "linger.ms": 20,               # wait up to 20 ms to group messages into batches (faster)
    })

def send_replay(producer: Any, topic: str, items: list[ReplayItem], rate: float | None) -> dict[str, int]:
    """
    Send the replay items to Redpanda at the given rate.
    If rate is None, send as fast as possible.
    Send every item in order; return how many were sent, delieverd and failed.
    """
    counts = {"sent": 0, "delivered": 0, "failed": 0}

    def on_Delivery(err: Any, msg: Any) -> None:
        """ Called by the Kafka client when the broker confirms (or rejects) a message"""
        if err is not None:
            counts["failed"] += 1
            logger.error("event=delivery_failed error=%s", err)
        else:
            counts["delivered"] += 1
    started = time.monotonic()
    for item in items:
        key = message_key(item.raw)
        value = item.raw.encode("utf-8")
        try: 
            producer.produce(topic, value=value, key=key, on_delivery=on_Delivery)
        except BufferError as e:
            producer.poll(1)  # Wait for the producer to free up space in the buffer
            producer.produce(topic, value=value, key=key, on_delivery=on_Delivery)
        counts["sent"] += 1
        producer.poll(0)  # Trigger delivery callbacks

        if rate:
            ahead = counts["sent"] / rate - (time.monotonic() - started)
            if ahead > 0:
                time.sleep(ahead)

    producer.flush()  # Wait for all messages to be delivered
    return counts


def main() -> int:
    """ Entry point: build the replay playlist from data/streaming and send it to Redpanda. """
    load_dotenv()
    setup_logging()
    run_id = uuid.uuid4().hex[:8]
    streaming_dir = Path(os.environ["DATA_DIR"]) / "streaming"
    topic = os.environ["RAW_TOPIC"]
    rate = float(os.getenv("REPLAY_RATE", "2000"))
    seed = int(os.getenv("REPLAY_SEED", "42"))
    jitter_fraction = float(os.getenv("REPLAY_JITTER_FRACTION", "0.02"))
    max_jitter = timedelta(minutes=float(os.getenv("REPLAY_MAX_JITTER_MINUTES", "5")))
    logger.info("run_id=%s event=replay_started topic=%s rate=%s seed=%s", run_id, topic, rate, seed)

    events = load_events(streaming_dir)
    malformed = load_malformed(streaming_dir)
    if not events and not malformed:
        logger.error("run_id=%s event=replay_aborted reason=no_events_found dir=%s", run_id, streaming_dir)
        return 1

    items = build_replay(events, malformed, jitter_fraction, max_jitter, seed)
    logger.info("run_id=%s event=playlist_built events=%d malformed=%d total=%d", run_id, len(events), sum(len(v) for v in malformed.values()), len(items))

    started = time.monotonic()
    producer = make_producer(os.environ["KAFKA_BOOTSTRAP_SERVERS"])
    counts = send_replay(producer, topic, items, rate or None)
    duration = time.monotonic() - started

    logger.info("run_id=%s event=replay_finished sent=%d delivered=%d failed=%d duration_s=%.1f",run_id, counts["sent"], counts["delivered"], counts["failed"], duration)
    ok = counts["failed"] == 0 and counts["delivered"] == len(items)
    return 0 if ok else 1

if __name__ == "__main__":
    raise SystemExit(main())
    

    