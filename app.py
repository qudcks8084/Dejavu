import asyncio
import hmac
import logging
import os
import sqlite3
import tempfile
import time
import zipfile
from contextlib import asynccontextmanager, contextmanager, suppress
from hashlib import sha256
from pathlib import Path
from re import fullmatch
from typing import Optional
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask
from starlette.concurrency import run_in_threadpool

DATA = Path(os.environ.get("CACHE_DATA_DIR", "data"))
BLOBS = DATA / "blobs"
LEASE_SECONDS = int(os.environ.get("LEASE_SECONDS", "3600"))
RETENTION_SECONDS = int(os.environ.get("RETENTION_DAYS", "30")) * 86400
MAX_BYTES = int(os.environ.get("MAX_BUNDLE_BYTES", str(50 * 1024**2)))
CHUNK = 256 * 1024
HASH_PATTERN = r"^[0-9a-f]{64}$"
COMPONENT_PATTERN = r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$"
bearer = HTTPBearer(auto_error=False)


@contextmanager
def transaction(write=False):
    connection = sqlite3.connect(DATA / "cache.sqlite3", timeout=5)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        yield connection
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def require_token(setting):
    def check(credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer)):
        if credentials is None or not hmac.compare_digest(
            credentials.credentials.encode(), os.environ[setting].encode()
        ):
            raise HTTPException(401, "Invalid credentials", {"WWW-Authenticate": "Bearer"})

    return check


client = Depends(require_token("CACHE_CLIENT_TOKEN"))
publisher = Depends(require_token("CACHE_PUBLISH_TOKEN"))


def prune():
    now = time.time()
    with transaction(write=True) as db:
        db.execute("DELETE FROM leases WHERE expires <= ?", (now,))
        obsolete = db.execute(
            """DELETE FROM bundles
               WHERE last_used < ? AND NOT EXISTS (
                   SELECT 1 FROM leases WHERE leases.bundle_id = bundles.id
               ) RETURNING blob""",
            (now - RETENTION_SECONDS,),
        ).fetchall()
    # Unique blob names prevent a later publish from reusing a path being removed.
    for row in obsolete:
        (BLOBS / row["blob"]).unlink(missing_ok=True)
    return {"deleted": len(obsolete)}


async def periodic_cleanup():
    while True:
        await asyncio.sleep(3600)
        try:
            await run_in_threadpool(prune)
        except (OSError, sqlite3.Error):
            logging.getLogger(__name__).exception("Cache cleanup failed")


@asynccontextmanager
async def lifespan(_app):
    tokens = [os.environ.get(name, "") for name in ("CACHE_CLIENT_TOKEN", "CACHE_PUBLISH_TOKEN")]
    if any(len(token) < 32 for token in tokens) or tokens[0] == tokens[1]:
        raise RuntimeError("Configure two distinct API tokens of at least 32 characters")
    if min(LEASE_SECONDS, RETENTION_SECONDS, MAX_BYTES) <= 0:
        raise RuntimeError("Lease, retention, and size limits must be positive")
    BLOBS.mkdir(parents=True, exist_ok=True)
    with transaction(write=True) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS bundles (
            id INTEGER PRIMARY KEY, component TEXT NOT NULL, input_hash TEXT NOT NULL,
            blob TEXT NOT NULL, checksum TEXT NOT NULL, size INTEGER NOT NULL,
            last_used REAL NOT NULL, UNIQUE(component, input_hash)
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS leases (
            deployment TEXT PRIMARY KEY, bundle_id INTEGER NOT NULL REFERENCES bundles(id),
            expires REAL NOT NULL
        )""")
        db.execute("CREATE INDEX IF NOT EXISTS leases_bundle ON leases(bundle_id)")
    task = asyncio.create_task(periodic_cleanup())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


app = FastAPI(title="Fixture Cache", lifespan=lifespan)


class BundleKey(BaseModel):
    component: str = Field(pattern=COMPONENT_PATTERN)
    input_hash: str = Field(pattern=HASH_PATTERN)


def metadata(bundle, deployment):
    return {
        "component": bundle["component"],
        "input_hash": bundle["input_hash"],
        "bundle_sha256": bundle["checksum"],
        "size": bundle["size"],
        "download_path": f"/v1/deployments/{deployment}/fixture.zip",
        "lease_seconds": LEASE_SECONDS,
    }


@app.get("/health")
def health():
    with transaction() as db:
        db.execute("SELECT id FROM bundles LIMIT 1")
    return {"status": "ok"}


@app.post("/v1/deployments/{deployment}/fixture", dependencies=[client])
def acquire(deployment: UUID, key: BundleKey):
    now = time.time()
    with transaction(write=True) as db:
        bundle = db.execute(
            "SELECT * FROM bundles WHERE component = ? AND input_hash = ?",
            (key.component, key.input_hash),
        ).fetchone()
        lease = db.execute("SELECT * FROM leases WHERE deployment = ?", (str(deployment),)).fetchone()
        if lease and (bundle is None or lease["bundle_id"] != bundle["id"]):
            raise HTTPException(409, "Deployment already references a different fixture")
        if bundle is None:
            raise HTTPException(404, "Cache miss")
        db.execute(
            """INSERT INTO leases VALUES (?, ?, ?)
               ON CONFLICT(deployment) DO UPDATE SET expires = excluded.expires""",
            (str(deployment), bundle["id"], now + LEASE_SECONDS),
        )
        db.execute("UPDATE bundles SET last_used = ? WHERE id = ?", (now, bundle["id"]))
        return metadata(bundle, deployment)


@app.delete("/v1/deployments/{deployment}/fixture", status_code=204, dependencies=[client])
def release(deployment: UUID):
    with transaction(write=True) as db:
        db.execute("DELETE FROM leases WHERE deployment = ?", (str(deployment),))
    return Response(status_code=204)


@app.get("/v1/deployments/{deployment}/fixture.zip", dependencies=[client])
def download(deployment: UUID):
    with transaction() as db:
        bundle = db.execute(
            """SELECT bundles.* FROM bundles JOIN leases ON leases.bundle_id = bundles.id
               WHERE leases.deployment = ? AND leases.expires > ?""",
            (str(deployment), time.time()),
        ).fetchone()
        if bundle is None:
            raise HTTPException(404, "Active fixture lease not found")
        # Open inside the transaction so cleanup cannot remove the path before we open it.
        try:
            file = (BLOBS / bundle["blob"]).open("rb")
        except FileNotFoundError:
            raise HTTPException(503, "Fixture data unavailable")

    def chunks():
        with file:
            while chunk := file.read(CHUNK):
                yield chunk

    return StreamingResponse(
        chunks(),
        media_type="application/zip",
        headers={
            "Content-Length": str(bundle["size"]),
            "Content-Disposition": 'attachment; filename="fixtures.zip"',
            "Cache-Control": "no-store",
        },
        background=BackgroundTask(file.close),
    )


def publish(temp, component, input_hash, checksum, size):
    if not zipfile.is_zipfile(temp):
        raise HTTPException(422, "Expected a ZIP bundle")
    with transaction(write=True) as db:
        existing = db.execute(
            "SELECT checksum FROM bundles WHERE component = ? AND input_hash = ?",
            (component, input_hash),
        ).fetchone()
        if existing:
            if existing["checksum"] != checksum:
                raise HTTPException(409, "Fixture key already has different bytes")
            return {"status": "already_published", "bundle_sha256": checksum}
        blob = uuid4().hex + ".zip"
        os.replace(temp, BLOBS / blob)
        db.execute(
            """INSERT INTO bundles (component, input_hash, blob, checksum, size, last_used)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (component, input_hash, blob, checksum, size, time.time()),
        )
    return {"status": "published", "bundle_sha256": checksum}


@app.put("/v1/bundles/{component}/{input_hash}", dependencies=[publisher])
async def upload(component: str, input_hash: str, request: Request):
    if not fullmatch(COMPONENT_PATTERN, component) or not fullmatch(HASH_PATTERN, input_hash):
        raise HTTPException(422, "Invalid component or input hash")
    checksum = sha256()
    size = 0
    with tempfile.NamedTemporaryFile(dir=BLOBS, delete=False) as file:
        temp = Path(file.name)
        try:
            async for chunk in request.stream():
                size += len(chunk)
                if size > MAX_BYTES:
                    raise HTTPException(413, "Bundle exceeds size limit")
                checksum.update(chunk)
                await run_in_threadpool(file.write, chunk)
            await run_in_threadpool(file.close)
            return await run_in_threadpool(
                publish, temp, component, input_hash, checksum.hexdigest(), size
            )
        finally:
            temp.unlink(missing_ok=True)


@app.post("/v1/maintenance/prune", dependencies=[publisher])
def prune_now():
    return prune()
