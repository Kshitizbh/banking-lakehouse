"""Reply recorded transaction events into Redpanda in realistic order. """
import json
from datetime import datetime
from pathlib import Path
from typing import NamedTuple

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