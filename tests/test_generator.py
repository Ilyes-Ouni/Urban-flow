from datetime import datetime

from data_generator.generator import generate_events


def test_generate_events_count():
    events = list(generate_events(10, datetime(2026, 6, 24, 10, 0, 0)))
    assert len(events) == 10
    assert all(event.event_id.startswith("EVT-20260624") for event in events)
    assert all(event.speed > 0 for event in events)
