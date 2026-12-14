"""Clear the Alpha bot's staking-era counters on its stopped Render instance.

Run with --data-dir /var/data to inspect first. Add --apply only after the
Alpha service has been suspended and the staking site is in maintenance.
Unrelated bot databases and non-alpha reputation kinds are preserved.
"""

from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path


ENGAGEMENT_TABLES = (
    "engagement_events",
    "message_state",
    "tweet_engage_posts",
    "tweet_engage_claims",
    "tweet_engage_starts",
)
ALPHA_TABLES = ("alpha_posts", "alpha_votes", "alpha_scores", "alpha_score_events")


def table_exists(db: sqlite3.Connection, schema: str, table: str) -> bool:
    row = db.execute(
        f"SELECT 1 FROM {schema}.sqlite_master WHERE type='table' AND name=?",
        (table,),
    ).fetchone()
    return row is not None


def counts(db: sqlite3.Connection) -> dict[str, int]:
    result = {
        table: db.execute(f"SELECT count(*) FROM main.{table}").fetchone()[0]
        for table in ENGAGEMENT_TABLES
    }
    result.update(
        {
            "alpha_posts": db.execute(
                "SELECT count(*) FROM alpha.alpha_posts WHERE kind='alpha'"
            ).fetchone()[0],
            "alpha_votes": db.execute(
                "SELECT count(*) FROM alpha.alpha_votes v JOIN alpha.alpha_posts p "
                "ON p.id=v.post_id WHERE p.kind='alpha'"
            ).fetchone()[0],
            "alpha_scores": db.execute(
                "SELECT count(*) FROM alpha.alpha_scores WHERE kind='alpha'"
            ).fetchone()[0],
            "alpha_score_events": db.execute(
                "SELECT count(*) FROM alpha.alpha_score_events WHERE kind='alpha'"
            ).fetchone()[0],
        }
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--apply", action="store_true", help="Permanently erase the listed Beta counters")
    args = parser.parse_args()
    engagement = args.data_dir / "engagement.db"
    alpha = args.data_dir / "user_stats.db"
    if not engagement.is_file() or not alpha.is_file():
        parser.error("Both existing bot databases are required; nothing was created")

    with sqlite3.connect(engagement, timeout=30) as db:
        db.execute("ATTACH DATABASE ? AS alpha", (str(alpha),))
        missing = [
            name for schema, tables in (("main", ENGAGEMENT_TABLES), ("alpha", ALPHA_TABLES))
            for name in tables if not table_exists(db, schema, name)
        ]
        if missing:
            raise RuntimeError(f"Bot schema changed; missing tables: {', '.join(missing)}")

        before = counts(db)
        print("Before:", before)
        if not args.apply:
            print("Inspect only. Pass --apply after the Alpha service is stopped.")
            return

        # The bot must be stopped first, so it cannot rewrite these tables.
        db.execute("BEGIN IMMEDIATE")
        try:
            db.execute(
                "DELETE FROM alpha.alpha_votes WHERE post_id IN "
                "(SELECT id FROM alpha.alpha_posts WHERE kind='alpha')"
            )
            db.execute("DELETE FROM alpha.alpha_score_events WHERE kind='alpha'")
            db.execute("DELETE FROM alpha.alpha_scores WHERE kind='alpha'")
            db.execute("DELETE FROM alpha.alpha_posts WHERE kind='alpha'")
            for table in ENGAGEMENT_TABLES:
                db.execute(f"DELETE FROM main.{table}")
            after = counts(db)
            if any(after.values()):
                raise RuntimeError(f"Bot reset verification failed: {after}")
            db.commit()
        except BaseException:
            db.rollback()
            raise
        print("After:", after)


if __name__ == "__main__":
    main()
