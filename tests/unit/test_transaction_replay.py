import pytest
import json
from pathlib import Path

from producers.transaction_replay import load_events, message_key


def write_jsonl(path: Path, lines: list[str]) -> None:
    """Helper function to write a list of lines to a JSONL file.""" 
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_load_events_merges_files_and_sorts_by_event_ts(tmp_path: Path) -> None:
    """Test that load_events correctly merges multiple files and sorts events by event_ts."""
    write_jsonl(tmp_path/ "transaction_events_2026-01-01.jsonl", [
        '{"event_id": "b", "event_ts": "2026-01-01T16:00:00"}',
        '{"event_id": "a", "event_ts": "2026-01-01T09:00:00"}',
        '{"event_id": "d", "event_ts": "2026-01-03T08:00:00"}',  #delayed posting
    ])
    write_jsonl(tmp_path/ "transaction_events_2026-01-02.jsonl", [
        '{"event_id": "c", "event_ts": "2026-01-02T12:00:00"}',
    ])
    write_jsonl(tmp_path/ "malformed_events_2026-01-01.jsonl", ["{this is not valid JSON}"])

    events = load_events(tmp_path)

    ids = [json.loads(e.raw)["event_id"] for e in events]
    assert ids == ["a", "b", "c", "d"]
    assert len(events) == 4


def test_load_events_keep_original_line_unchanged(tmp_path: Path) -> None:
    """Test that load_events keeps the original line unchanged"""
    line = '{"event_id": "x",   "event_ts": "2026-01-01T10:00:00"}'  #odd spacing on purpose
    write_jsonl(tmp_path/ "transaction_events_2026-01-01.jsonl", [line])
    assert load_events(tmp_path)[0].raw == line


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ('{"event_id": "e1", "account_id": "ACC0000002934"}', b"ACC0000002934"),
        ("{this is not valid json}", None),
        ('{"event_id": "bad-1", "transaction_id": null, "amount": "not-a-number"}', None),
        ('{"event_id": "e2", "account_id": null}', None),
        ("[1,2,3]", None),
    ],
)
def test_message_key(raw: str, expected: bytes | None) -> None:
    """Test that message_key returns the correct key for valid events and None for invalid events."""
    assert message_key(raw) == expected