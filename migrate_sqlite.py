"""One-off copy of data/att.db (SQLite, schema v2) into PostgreSQL. Idempotent, keeps ids.

    python migrate_sqlite.py [path/to/att.db]

The SQLite file is opened read-only and is not modified or deleted.
"""
from __future__ import annotations

import sqlite3
import sys

from dotenv import load_dotenv
from psycopg import sql

from db import DB, TABLES, adapt

ID_COL = {"raw_messages": "id", "observations": "id", "acoustic": "observation_id", "impulses": "id"}


def main(path: str = "data/att.db"):
    load_dotenv()
    src = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    if src.execute("SELECT name FROM sqlite_master WHERE name='events'").fetchone():
        sys.exit(f"{path} has the old v1 schema, nothing to migrate")
    db = DB()
    before = db.counts()
    sqlite_counts = {}
    with db.lock, db.conn.transaction():
        c = db.conn
        for t in TABLES:
            cur = src.execute(f"SELECT * FROM {t} ORDER BY {ID_COL[t]}")
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
            sqlite_counts[t] = len(rows)
            q = sql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT DO NOTHING").format(
                sql.Identifier(t), sql.SQL(",").join(map(sql.Identifier, cols)),
                sql.SQL(",").join(sql.Placeholder() * len(cols)))
            with c.cursor() as cur2:
                cur2.executemany(q, [[adapt(k, v) for k, v in zip(cols, r)] for r in rows])
        # explicit ids were inserted: move identity sequences past them
        for t in ("raw_messages", "observations", "impulses"):
            c.execute(sql.SQL("SELECT setval(pg_get_serial_sequence({}, 'id'), "
                              "GREATEST((SELECT max(id) FROM {}), 1))").format(sql.Literal(t), sql.Identifier(t)))
    after = db.counts()
    print(f"{'table':<14}{'sqlite':>8}{'pg before':>11}{'pg after':>10}")
    for t in TABLES:
        print(f"{t:<14}{sqlite_counts[t]:>8}{before[t]:>11}{after[t]:>10}")
    sim = db.conn.execute("SELECT count(*) FILTER (WHERE simulated), count(*) FROM raw_messages").fetchone()
    print(f"raw_messages simulated: {sim[0]} of {sim[1]}")


if __name__ == "__main__":
    main(*sys.argv[1:])
