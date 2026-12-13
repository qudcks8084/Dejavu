import sqlite3
from contextlib import closing, contextmanager, nullcontext
from pathlib import Path
from threading import Lock

SCHEMA = Path(__file__).with_name("schema.sql")
WRITE_LOCK = Lock()
BUSY_TIMEOUT = 5


class CacheBusy(Exception):
    pass


def initialize(path, *, require_existing=False):
    if require_existing and not path.exists():
        raise RuntimeError("Restore the missing cache database before starting with existing ZIPs")
    with closing(sqlite3.connect(path, timeout=BUSY_TIMEOUT)) as db:
        if require_existing:
            # Never initialize an empty index and sweep all existing ZIPs as orphans.
            db.execute("SELECT blob FROM bundles LIMIT 1")
        if db.execute("PRAGMA journal_mode = WAL").fetchone()[0] != "wal":
            raise RuntimeError("Cache database requires WAL on a local volume")
        db.execute("PRAGMA foreign_keys = ON")
        db.executescript(SCHEMA.read_text(encoding="utf-8"))


@contextmanager
def writer():
    # Queue local writers before opening connections. SQLite also arbitrates external writers.
    if not WRITE_LOCK.acquire(timeout=BUSY_TIMEOUT):
        raise CacheBusy
    try:
        yield
    finally:
        WRITE_LOCK.release()


@contextmanager
def transaction(path, *, write=False):
    try:
        with writer() if write else nullcontext():
            uri = Path(path).absolute().as_uri() + "?mode=rw"
            with closing(sqlite3.connect(uri, uri=True, timeout=BUSY_TIMEOUT)) as db, db:
                db.row_factory = sqlite3.Row
                db.execute("PRAGMA foreign_keys = ON")
                db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                yield db
    except sqlite3.OperationalError as error:
        code = getattr(error, "sqlite_errorcode", 0) & 0xff
        if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise CacheBusy from error
        raise


def check_health(path):
    with transaction(path) as db:
        db.execute("SELECT id FROM bundles LIMIT 1")


def find_bundle(db, component, input_hash):
    return db.execute(
        "SELECT * FROM bundles WHERE component = ? AND input_hash = ?",
        (component, input_hash),
    ).fetchone()


def find_lease(db, deployment, now):
    return db.execute(
        "SELECT * FROM leases WHERE deployment = ? AND expires > ?", (str(deployment), now)
    ).fetchone()


def register_lease(db, deployment, bundle_id, now, expires):
    db.execute(
        """INSERT INTO leases VALUES (?, ?, ?)
           ON CONFLICT(deployment) DO UPDATE SET
               bundle_id = excluded.bundle_id, expires = excluded.expires""",
        (str(deployment), bundle_id, expires),
    )
    touch_bundle(db, bundle_id, now)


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


def remove_expired_bundles(db, now, cutoff):
    db.execute("DELETE FROM leases WHERE expires <= ?", (now,))
    return db.execute(
        """DELETE FROM bundles
           WHERE last_used < ? AND NOT EXISTS (
               SELECT 1 FROM leases WHERE leases.bundle_id = bundles.id
           )""",
        (cutoff,),
    ).rowcount


def referenced_blobs(db):
    return {row["blob"] for row in db.execute("SELECT blob FROM bundles")}


def touch_bundle(db, bundle_id, now):
    db.execute("UPDATE bundles SET last_used = ? WHERE id = ?", (now, bundle_id))
