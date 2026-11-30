"""Fault injection in the sample generator (standard library only)."""

import json
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, timedelta

from src.devdata.generate_sample import REPOS, Builder, _hour, inject_faults

START, END = date(2023, 10, 16), date(2023, 10, 29)
LATENESS = 1


def build_files():
    b = Builder(7, START, END)
    for i, spec in enumerate(REPOS):
        b.repo(i, *spec)
    b.noise()
    files = defaultdict(list)
    for e in b.events:
        files[_hour(e)].append(e)
    return files, b.end


def where(files):
    return {(e["id"], h) for h, events in files.items() for e in events}


def test_injection_does_not_change_the_base_data_and_is_reproducible():
    base, end = build_files()
    again, _ = build_files()
    assert where(base) == where(again)
    a, b = build_files()[0], build_files()[0]
    m1 = inject_faults(a, 10, LATENESS, 8, end)
    m2 = inject_faults(b, 10, LATENESS, 8, end)
    assert m1 == m2 and where(a) == where(b)


def test_each_kind_is_placed_in_a_later_file():
    files, end = build_files()
    before = Counter(e["id"] for events in files.values() for e in events)
    manifest = inject_faults(files, 10, LATENESS, 8, end)
    kinds = manifest["kinds"]
    assert manifest["lateness_hours"] == LATENESS
    assert [len(v["event_ids"]) for v in kinds.values()] == [10, 10, 10]
    by_id = defaultdict(list)
    for hour, events in files.items():
        for e in events:
            by_id[e["id"]].append((hour, e))
    for kind, info in kinds.items():
        for event_id in info["event_ids"]:
            created = datetime.strptime(by_id[event_id][0][1]["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
            hours = sorted(h for h, _ in by_id[event_id])
            assert hours[-1] == created.replace(minute=0, second=0) + timedelta(hours=info["shift_hours"]), kind
            assert hours[-1] < end
            if kind == "duplicate":
                assert len(hours) == before[event_id] + 1
    assert set(kinds["too_late"]["event_ids"]).isdisjoint(kinds["out_of_order"]["event_ids"])
    assert set(kinds["too_late"]["event_ids"]).isdisjoint(kinds["duplicate"]["event_ids"])


def test_too_late_events_are_older_than_the_watermark_when_they_arrive():
    files, end = build_files()
    manifest = inject_faults(files, 15, LATENESS, 8, end)
    late = set(manifest["kinds"]["too_late"]["event_ids"])
    assert late
    for hour, events in files.items():
        for e in events:
            if e["id"] not in late:
                continue
            newest = max(x["created_at"] for h, evs in files.items() if h < hour for x in evs)
            watermark = datetime.strptime(newest, "%Y-%m-%dT%H:%M:%SZ") - timedelta(hours=LATENESS)
            assert datetime.strptime(e["created_at"], "%Y-%m-%dT%H:%M:%SZ") < watermark
            assert sum(1 for evs in files.values() for x in evs if x["id"] == e["id"]) == 1


def test_manifest_is_json_serialisable():
    files, end = build_files()
    json.dumps(inject_faults(files, 3, LATENESS, 8, end))
