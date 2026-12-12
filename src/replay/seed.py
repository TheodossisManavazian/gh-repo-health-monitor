"""Start the replay at the demo cutoff instead of the first raw file.

    python3 -m src.replay.seed --start 2023-10-23

Writes replay_state as if the producer had already published every hour before the cutoff (the Monday on or before
--start), and sets the anchor to --start. The producer (`--follow`) resumes after that hour, so it publishes only
from the cutoff on. `make demo-prep` has loaded everything before the cutoff with the batch jobs. Run it after
`make live-reset`: a replay that has gone further than the cutoff is left alone (the command fails).
"""

import argparse
import sys
from datetime import UTC, date, datetime, timedelta

import psycopg

from src.common.settings import load_settings
from src.common.through import demo_cutoff
from src.replay.producer import parse_anchor, read_state, write_state


def seed_hour(start: date) -> datetime:
    """The last hour that counts as already published: the one just before the cutoff."""
    cutoff = demo_cutoff(start)
    return datetime(cutoff.year, cutoff.month, cutoff.day, tzinfo=UTC) - timedelta(hours=1)


def main(argv: list[str] | None = None) -> int:
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", type=date.fromisoformat, required=True, help="the simulated day the demo starts at")
    args = ap.parse_args(argv)
    last_hour = seed_hour(args.start)
    existing, _ = read_state(s.psycopg_conninfo)
    if existing and existing > last_hour:
        print(f"[seed] the replay is already at {existing:%Y-%m-%d %H:00} UTC, past {last_hour:%Y-%m-%d %H:00}: run `make live-reset` first", file=sys.stderr)
        return 1
    write_state(s.psycopg_conninfo, last_hour, parse_anchor(args.start.isoformat()), "catching_up", s.replay_seconds_per_hour)
    with psycopg.connect(s.psycopg_conninfo) as conn:  # the stream must not overwrite what the batch jobs loaded
        conn.execute("UPDATE replay_state SET history_before = %s WHERE id = 1", (demo_cutoff(args.start),))
    print(f"[seed] replay starts after {last_hour:%Y-%m-%d %H:00} UTC, anchor {args.start}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
