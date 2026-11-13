"""Smoke test: can our code reach Postgres, and does the schema exist? Run with `make smoke-db`."""

import psycopg

from src.common.settings import load_settings

EXPECTED_TABLES = {"repos", "repo_week_metrics", "repo_response_metrics", "events", "coverage_hours"}


def main() -> None:
    s = load_settings()
    with psycopg.connect(s.psycopg_conninfo) as conn:
        found = {
            r[0]
            for r in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
            )
        }
        missing = EXPECTED_TABLES - found
        assert not missing, f"missing tables: {sorted(missing)}"

        # Idempotent upsert check (rolled back, leaves no data behind).
        for name in ("first", "second"):
            conn.execute(
                "INSERT INTO repos (repo_id, repo_name) VALUES (-1, %s) "
                "ON CONFLICT (repo_id) DO UPDATE SET repo_name = EXCLUDED.repo_name",
                (name,),
            )
        row = conn.execute("SELECT repo_name FROM repos WHERE repo_id = -1").fetchone()
        assert row == ("second",), f"upsert did not overwrite: {row}"
        conn.rollback()
    print(f"OK postgres reachable at {s.pg_host}:{s.pg_port}, tables present: {sorted(found)}, upsert works")


if __name__ == "__main__":
    main()
