import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

SCHEMA = Path(__file__).with_name("schema.sql")


def initialize(path):
    with closing(sqlite3.connect(path, timeout=5)) as db:
        db.execute("PRAGMA foreign_keys = ON")
        db.executescript(SCHEMA.read_text(encoding="utf-8"))


@contextmanager
def transaction(path, *, write=False):
    db = sqlite3.connect(path, timeout=5)
    db.row_factory = sqlite3.Row
    try:
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        yield db
        db.commit()
    except BaseException:
        db.rollback()
        raise
    finally:
        db.close()


def check_health(path):
    with transaction(path) as db:
        db.execute("SELECT id FROM bundles LIMIT 1")


def find_bundle(db, component, input_hash):
    return db.execute(
        "SELECT * FROM bundles WHERE component = ? AND input_hash = ?",
        (component, input_hash),
    ).fetchone()


def find_lease(db, deployment):
    return db.execute(
        "SELECT * FROM leases WHERE deployment = ?", (str(deployment),)
    ).fetchone()


def register_lease(db, deployment, bundle_id, now, expires):
    db.execute(
        """INSERT INTO leases VALUES (?, ?, ?)
           ON CONFLICT(deployment) DO UPDATE SET expires = excluded.expires""",
        (str(deployment), bundle_id, expires),
    )
    db.execute("UPDATE bundles SET last_used = ? WHERE id = ?", (now, bundle_id))


def release_lease(path, deployment):
    with transaction(path, write=True) as db:
        db.execute("DELETE FROM leases WHERE deployment = ?", (str(deployment),))


def find_leased_bundle(db, deployment, now):
    return db.execute(
        """SELECT bundles.* FROM bundles JOIN leases ON leases.bundle_id = bundles.id
           WHERE leases.deployment = ? AND leases.expires > ?""",
        (str(deployment), now),
    ).fetchone()


def insert_bundle(db, component, input_hash, blob, checksum, size, now):
    db.execute(
        """INSERT INTO bundles (component, input_hash, blob, checksum, size, last_used)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (component, input_hash, blob, checksum, size, now),
    )


def remove_expired_bundles(path, now, cutoff):
    with transaction(path, write=True) as db:
        db.execute("DELETE FROM leases WHERE expires <= ?", (now,))
        return db.execute(
            """DELETE FROM bundles
               WHERE last_used < ? AND NOT EXISTS (
                   SELECT 1 FROM leases WHERE leases.bundle_id = bundles.id
               ) RETURNING blob""",
            (cutoff,),
        ).fetchall()
