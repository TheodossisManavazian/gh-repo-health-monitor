"""Generate fake GH Archive data in the same layout `make ingest` writes, so the stack runs without AWS.

    python3 -m src.devdata.generate_sample                 # writes data/sample/{raw/,repos.csv}
    make batch-local ARGS="--start 2023-10-16 --end 2023-11-12"

Standard library only. Output is deterministic for a given seed. Repos get different behaviours (busy, quiet,
dormant, one-person, slow to respond) so every dashboard state has something to show.
"""

import argparse
import csv
import gzip
import json
import random
import zlib
from collections import defaultdict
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


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", type=date.fromisoformat, default=date(2023, 10, 16))
    ap.add_argument("--end", type=date.fromisoformat, default=date(2023, 11, 12))
    ap.add_argument("--out", type=Path, default=Path("data/sample"))
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()

    b = Builder(args.seed, args.start, args.end)
    for i, spec in enumerate(REPOS):
        b.repo(i, *spec)
    b.noise()

    by_hour: dict[str, list[dict]] = defaultdict(list)
    for e in b.events:
        t = datetime.strptime(e["created_at"], "%Y-%m-%dT%H:%M:%SZ")
        by_hour[f"year={t:%Y}/month={t:%m}/day={t:%d}/hour={t:%H}.json.gz"].append(e)

    raw = args.out / "raw"
    for rel, events in sorted(by_hour.items()):  # oldest hour first, so file times follow event time (streaming replays by file time)
        path = raw / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        with gzip.open(path, "wt") as f:
            f.writelines(json.dumps(e) + "\n" for e in sorted(events, key=lambda e: e["created_at"]))

    args.out.mkdir(parents=True, exist_ok=True)
    with open(args.out / "repos.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["repo_id", "repo_name"])
        w.writerows((BASE_ID + i, spec[0]) for i, spec in enumerate(REPOS))
    print(f"wrote {len(b.events):,} events in {len(by_hour)} hourly files + repos.csv under {args.out}")


if __name__ == "__main__":
    main()
