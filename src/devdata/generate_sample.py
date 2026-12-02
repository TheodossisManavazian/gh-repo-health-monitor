"""Generate fake GH Archive data in the same layout `make ingest` writes, so the stack runs without AWS.

    python3 -m src.devdata.generate_sample                 # writes data/sample/{raw/,repos.csv}
    make batch-local ARGS="--start 2023-10-16 --end 2023-11-12"
    make sample-data-faults                                # same data plus injected arrival faults, see inject_faults

Standard library only. Output is deterministic for a given seed. Repos get different behaviours (busy, quiet,
dormant, one-person, slow to respond) so every dashboard state has something to show.
"""

import argparse
import csv
import gzip
import json
import random
import shutil
import zlib
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

# name, items opened per day, contributor pool, top-heavy (0..1), median first-response hours, unanswered prob
REPOS = [
    ("sample-org/engine", 6.0, 40, 0.2, 5, 0.05),
    ("sample-org/web-ui", 4.0, 25, 0.3, 12, 0.10),
    ("sample-org/cli", 2.5, 15, 0.4, 20, 0.15),
    ("sample-org/docs", 1.5, 10, 0.5, 30, 0.20),
    ("sample-org/plugins", 3.0, 18, 0.35, 8, 0.08),
    ("sample-org/one-person", 1.2, 3, 0.9, 60, 0.50),
    ("sample-org/slow-reviews", 2.0, 12, 0.4, 150, 0.35),
    ("sample-org/quiet", 0.2, 4, 0.6, 40, 0.30),
    ("sample-org/dormant", 0.0, 0, 0.0, 0, 0.0),
    ("sample-org/bursty", 1.0, 20, 0.5, 15, 0.12),
    ("sample-org/mature", 2.0, 30, 0.25, 10, 0.05),
    ("sample-org/new-project", 3.5, 8, 0.7, 25, 0.25),
]
BASE_ID = 1_000_000

QUALIFYING = {
    "PullRequestEvent": "opened",
    "IssuesEvent": "opened",
    "IssueCommentEvent": "created",
    "PullRequestReviewEvent": "created",
    "PullRequestReviewCommentEvent": "created",
}


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _user(login: str) -> dict:
    return {"login": login}


class Builder:
    def __init__(self, seed: int, start: date, end: date):
        self.rng = random.Random(seed)
        self.start = datetime(start.year, start.month, start.day, tzinfo=UTC)
        self.end = datetime(end.year, end.month, end.day, tzinfo=UTC) + timedelta(days=1)
        self.events: list[dict] = []
        self.next_id = 30_000_000_000

    def _emit(self, kind: str, repo_id: int, repo: str, actor: str, at: datetime, payload: dict) -> None:
        if not (self.start <= at < self.end):
            return  # beyond the data range: the real raw/ would not hold it either
        self.next_id += 1
        self.events.append(
            {
                "id": str(self.next_id),
                "type": kind,
                "actor": {"id": zlib.crc32(actor.encode()) % 10_000_000, "login": actor},
                "repo": {"id": repo_id, "name": repo},
                "created_at": _iso(at),
                "payload": payload,
            }
        )

    def _pick(self, pool: list[str], top_heavy: float) -> str:
        # top_heavy pushes most picks onto the first few people
        if self.rng.random() < top_heavy:
            return self.rng.choice(pool[:3])
        return self.rng.choice(pool)

    def repo(self, idx: int, name: str, rate: float, n_people: int, top_heavy: float, resp_h: float, p_none: float):
        if rate <= 0:
            return
        rng, repo_id = self.rng, BASE_ID + idx
        people = [f"{name.split('/')[1][:6]}-dev{i}" for i in range(n_people)]
        day = self.start
        number = 0
        while day < self.end:
            weekend = day.weekday() >= 5
            burst = 3.0 if name.endswith("bursty") and day.day % 9 == 0 else 1.0
            lam = rate * (0.35 if weekend else 1.0) * burst
            n_items = sum(1 for _ in range(int(lam * 4) + 4) if rng.random() < lam / (int(lam * 4) + 4)) if lam else 0
            for _ in range(n_items):
                number += 1
                opened = day + timedelta(seconds=rng.randrange(86400))
                author = self._pick(people, top_heavy)
                is_pr = rng.random() < 0.55
                self._item(repo_id, name, number, is_pr, author, opened, people, top_heavy, resp_h, p_none)
            day += timedelta(days=1)

    def _item(self, repo_id, name, number, is_pr, author, opened, people, top_heavy, resp_h, p_none):
        rng = self.rng
        ts = _iso(opened)
        item = {"number": number, "user": _user(author), "created_at": ts}
        if is_pr:
            self._emit("PullRequestEvent", repo_id, name, author, opened, {"action": "opened", "pull_request": item})
        else:
            self._emit("IssuesEvent", repo_id, name, author, opened, {"action": "opened", "issue": item})
        if rng.random() < 0.25:  # a bot answers instantly; must not count as a response
            bot = rng.choice(["dependabot[bot]", "github-actions[bot]"])
            self._reply(repo_id, name, is_pr, item, bot, opened + timedelta(seconds=rng.randrange(30, 600)))
        if rng.random() < p_none:
            return
        # first human response: log-normal around the repo's median
        lag_h = rng.lognormvariate(0, 1.0) * resp_h
        replier = self._pick([p for p in people if p != author] or ["outside-helper"], top_heavy)
        at = opened + timedelta(hours=lag_h)
        self._reply(repo_id, name, is_pr, item, replier, at)
        for _ in range(rng.choice([0, 0, 1, 2, 4])):  # follow-up chatter, including by the author
            who = rng.choice([author, replier, self._pick(people, top_heavy)])
            self._reply(repo_id, name, is_pr, item, who, at + timedelta(hours=rng.uniform(0.1, 72)))

    def _reply(self, repo_id, name, is_pr, item, actor, at):
        rng, ts = self.rng, _iso(at)
        if is_pr:
            kind = rng.choice(["PullRequestReviewEvent", "PullRequestReviewCommentEvent", "IssueCommentEvent"])
        else:
            kind = "IssueCommentEvent"
        if kind == "IssueCommentEvent":
            issue = dict(item)
            if is_pr:
                issue["pull_request"] = {"url": f"https://api.github.com/repos/{name}/pulls/{item['number']}"}
            payload = {"action": "created", "issue": issue, "comment": {"created_at": ts}}
        elif kind == "PullRequestReviewEvent":
            payload = {"action": "created", "pull_request": item, "review": {"submitted_at": ts}}
        else:
            payload = {"action": "created", "pull_request": item, "comment": {"created_at": ts}}
        self._emit(kind, repo_id, name, actor, at, payload)

    def noise(self) -> None:
        """Events the job must ignore or dedupe: other types, non-cohort repos, closed actions, repeats."""
        rng = self.rng
        extra = []
        for e in rng.sample(self.events, k=len(self.events) // 50):
            extra.append(dict(e))  # exact duplicate (GH Archive does repeat events)
        for i in range(len(self.events) // 20):
            at = self.start + timedelta(seconds=rng.randrange(int((self.end - self.start).total_seconds())))
            kind = rng.choice(["PushEvent", "WatchEvent", "ForkEvent", "IssuesEvent"])
            payload = {"action": "closed"} if kind == "IssuesEvent" else {}
            extra.append(
                {
                    "id": str(40_000_000_000 + i),
                    "type": kind,
                    "actor": {"id": 1, "login": "noise-user"},
                    "repo": {"id": BASE_ID + rng.choice([1, 2, 99_999]), "name": "sample-org/noise"},
                    "created_at": _iso(at),
                    "payload": payload,
                }
            )
        self.events += extra


def _hour(event: dict) -> datetime:
    return datetime.strptime(event["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(minute=0, second=0, tzinfo=UTC)


def inject_faults(files: dict[datetime, list[dict]], count: int, lateness_hours: int, seed: int, end: datetime) -> dict:
    """Move or copy human qualifying events into LATER hourly files, so the streaming replay sees them arrive late.

    out_of_order  moved `lateness_hours` files later. Still inside the watermark allowance: must be counted.
    duplicate     copied one file later (same event id twice). Must be counted once.
    too_late      moved `lateness_hours + 2` files later and only kept if the watermark has certainly passed the event
                  by then (checked against the newest event time in the earlier files). The streaming app must drop
                  it, so the comparison leaves these out of the batch input.

    Uses its own random stream, so the base data is the same with or without injection. `files` is changed in place.
    Returns the manifest (kinds -> event ids) that `make compare` reads.
    """
    rng = random.Random(seed)
    candidates = sorted(
        (e for events in files.values() for e in events
         if QUALIFYING.get(e["type"]) == e["payload"].get("action") and not e["actor"]["login"].endswith("[bot]")),
        key=lambda e: e["id"],
    )
    rng.shuffle(candidates)
    one = timedelta(hours=1)
    shifts = {"out_of_order": max(1, lateness_hours), "duplicate": 1, "too_late": lateness_hours + 2}
    chosen: dict[str, list[dict]] = {kind: [] for kind in shifts}
    pool = iter(candidates)

    def target(event: dict, kind: str) -> datetime:
        return _hour(event) + shifts[kind] * one

    for kind in ("out_of_order", "duplicate"):
        for event in pool:
            if target(event, kind) < end:
                chosen[kind].append(event)
                if len(chosen[kind]) == count:
                    break
    for event in chosen["out_of_order"]:
        files[_hour(event)].remove(event)
        files[target(event, "out_of_order")].append(event)
    for event in chosen["duplicate"]:
        files[target(event, "duplicate")].append(dict(event))

    # an event the base data also repeats on time would still be counted, so it cannot be a "too late" one
    seen = Counter(e["id"] for events in files.values() for e in events)

    def is_late(event: dict) -> bool:
        """The watermark is (newest event time in the earlier files) - lateness: the event must be older than that."""
        earlier = [e["created_at"] for h, evs in files.items() if h < target(event, "too_late") for e in evs]
        if not earlier:
            return False
        limit = datetime.strptime(max(earlier), "%Y-%m-%dT%H:%M:%SZ") - timedelta(hours=lateness_hours)
        return datetime.strptime(event["created_at"], "%Y-%m-%dT%H:%M:%SZ") < limit

    late: list[dict] = []
    for event in pool:
        if len(late) == count:
            break
        if target(event, "too_late") >= end or seen[event["id"]] != 1:
            continue
        files[_hour(event)].remove(event)  # out of its file first, so it cannot vouch for its own lateness
        if is_late(event):
            late.append(event)
        else:
            files[_hour(event)].append(event)  # quiet hours: the watermark would not pass it
    for event in list(late):  # a later removal can lower the newest time an earlier pick relied on: check again
        if not is_late(event):
            late.remove(event)
            files[_hour(event)].append(event)
    for event in late:
        files[target(event, "too_late")].append(event)
    chosen["too_late"] = late
    return {
        "lateness_hours": lateness_hours,
        "kinds": {
            kind: {"shift_hours": shifts[kind], "event_ids": sorted(e["id"] for e in events)}
            for kind, events in chosen.items()
        },
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", type=date.fromisoformat, default=date(2023, 10, 16))
    ap.add_argument("--end", type=date.fromisoformat, default=date(2023, 11, 12))
    ap.add_argument("--out", type=Path, default=Path("data/sample"))
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--inject-faults", type=int, default=0, metavar="N", help="N events of each fault kind, see inject_faults")
    ap.add_argument("--lateness-hours", type=int, help="the streaming lateness allowance, in hours (needed with --inject-faults)")
    args = ap.parse_args()
    if args.inject_faults and args.lateness_hours is None:
        ap.error("--inject-faults needs --lateness-hours (streaming.lateness in config/config.yaml)")

    b = Builder(args.seed, args.start, args.end)
    for i, spec in enumerate(REPOS):
        b.repo(i, *spec)
    b.noise()

    files: dict[datetime, list[dict]] = defaultdict(list)
    for e in b.events:
        files[_hour(e)].append(e)
    manifest = inject_faults(files, args.inject_faults, args.lateness_hours, args.seed + 1, b.end) if args.inject_faults else None

    raw = args.out / "raw"
    shutil.rmtree(raw, ignore_errors=True)  # generator-owned: files from an earlier run must not leak into this one
    (args.out / "injected.json").unlink(missing_ok=True)
    for hour, events in sorted(files.items()):  # oldest hour first, so file times follow event time (streaming replays by file time)
        if not events:
            continue
        path = raw / f"year={hour:%Y}/month={hour:%m}/day={hour:%d}/hour={hour:%H}.json.gz"
        path.parent.mkdir(parents=True, exist_ok=True)
        with gzip.open(path, "wt") as f:
            f.writelines(json.dumps(e) + "\n" for e in sorted(events, key=lambda e: e["created_at"]))

    args.out.mkdir(parents=True, exist_ok=True)
    with open(args.out / "repos.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["repo_id", "repo_name"])
        w.writerows((BASE_ID + i, spec[0]) for i, spec in enumerate(REPOS))
    if manifest:
        (args.out / "injected.json").write_text(json.dumps(manifest, indent=1))
    n_files = sum(1 for events in files.values() if events)
    print(f"wrote {len(b.events):,} events in {n_files} hourly files + repos.csv under {args.out}")
    if manifest:
        print("injected: " + ", ".join(f"{k}={len(v['event_ids'])}" for k, v in manifest["kinds"].items()) + f" ({args.out}/injected.json)")


if __name__ == "__main__":
    main()
