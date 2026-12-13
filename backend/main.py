import asyncio
import hmac
import logging
import os
import sqlite3
import tempfile
import time
import zipfile
from contextlib import asynccontextmanager, suppress
from hashlib import sha256
from pathlib import Path
from re import fullmatch
from threading import Lock
from typing import Optional
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask
from starlette.concurrency import run_in_threadpool

from database import store

DATA = Path(os.environ.get("CACHE_DATA_DIR", "data"))
BLOBS = DATA / "blobs"
DATABASE = DATA / "cache.sqlite3"
LEASE_SECONDS = int(os.environ.get("LEASE_SECONDS", "3600"))
RETENTION_SECONDS = int(os.environ.get("RETENTION_DAYS", "30")) * 86400
MAX_BYTES = int(os.environ.get("MAX_BUNDLE_BYTES", str(50 * 1024**2)))
CHUNK = 256 * 1024
HASH_PATTERN = r"^[0-9a-f]{64}$"
COMPONENT_PATTERN = r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$"
bearer = HTTPBearer(auto_error=False)
logger = logging.getLogger(__name__)
# A WAL reader can still see a row just deleted by prune. Pin its file until open().
open_lock = Lock()


def require_token(setting):
    def check(credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer)):
        if credentials is None or not hmac.compare_digest(
            credentials.credentials.encode(), os.environ[setting].encode()
        ):
            raise HTTPException(401, "Invalid credentials", {"WWW-Authenticate": "Bearer"})

    return check


client = Depends(require_token("CACHE_CLIENT_TOKEN"))
publisher = Depends(require_token("CACHE_PUBLISH_TOKEN"))


def managed_blobs():
    return {path.name for path in BLOBS.iterdir() if fullmatch(r"[0-9a-f]{32}\.zip", path.name)}


def remove_file(path):
    try:
        path.unlink(missing_ok=True)
    except OSError:
        logger.exception("Could not remove cache file %s", path)


def prune():
    # Snapshot names first. BEGIN IMMEDIATE waits for any publisher that has
    # already moved a file. Later publications use fresh, unique names.
    candidates = managed_blobs()
    with store.transaction(DATABASE, write=True) as db:
        now = time.time()
        deleted = store.remove_expired_bundles(db, now, now - RETENTION_SECONDS)
        candidates.difference_update(store.referenced_blobs(db))
    for name in candidates:
        with open_lock:
            remove_file(BLOBS / name)
    return {"deleted": deleted}


async def periodic_cleanup():
    while True:
        await asyncio.sleep(3600)
        try:
            await run_in_threadpool(prune)
        except (OSError, sqlite3.Error, store.CacheBusy):
            logger.exception("Cache cleanup failed")


@asynccontextmanager
async def lifespan(_app):
    tokens = [os.environ.get(name, "") for name in ("CACHE_CLIENT_TOKEN", "CACHE_PUBLISH_TOKEN")]
    if any(len(token) < 32 for token in tokens) or tokens[0] == tokens[1]:
        raise RuntimeError("Configure two distinct API tokens of at least 32 characters")
    if min(LEASE_SECONDS, RETENTION_SECONDS, MAX_BYTES) <= 0:
        raise RuntimeError("Lease, retention, and size limits must be positive")
    BLOBS.mkdir(parents=True, exist_ok=True)
    store.initialize(DATABASE, require_existing=bool(managed_blobs()))
    # The single worker has not accepted any uploads yet. Include old tempfile names.
    for path in BLOBS.iterdir():
        if fullmatch(r"tmp[a-z0-9_]{8}|upload-[a-z0-9_]+\.part", path.name):
            remove_file(path)
    prune()
    task = asyncio.create_task(periodic_cleanup())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


app = FastAPI(title="Fixture Cache", lifespan=lifespan)


@app.exception_handler(store.CacheBusy)
async def cache_busy(_request, _error):
    return JSONResponse(
        status_code=503, content={"detail": "Cache database busy"}, headers={"Retry-After": "1"}
    )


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
    store.check_health(DATABASE)
    return {"status": "ok"}


def available(bundle):
    try:
        return (BLOBS / bundle["blob"]).stat().st_size == bundle["size"]
    except FileNotFoundError:
        return False


@app.post("/v1/deployments/{deployment}/fixture", dependencies=[client])
def acquire(deployment: UUID, key: BundleKey):
    with store.transaction(DATABASE, write=True) as db:
        now = time.time()
        bundle = store.find_bundle(db, key.component, key.input_hash)
        lease = store.find_lease(db, deployment, now)
        if lease and (bundle is None or lease["bundle_id"] != bundle["id"]):
            raise HTTPException(409, "Deployment already references a different fixture")
        if bundle is None or not available(bundle):
            raise HTTPException(404, "Cache miss")
        store.register_lease(db, deployment, bundle["id"], now, now + LEASE_SECONDS)
        return metadata(bundle, deployment)


@app.delete("/v1/deployments/{deployment}/fixture", status_code=204, dependencies=[client])
def release(deployment: UUID):
    store.release_lease(DATABASE, deployment)
    return Response(status_code=204)


@app.get("/v1/deployments/{deployment}/fixture.zip", dependencies=[client])
def download(deployment: UUID):
    with open_lock, store.transaction(DATABASE) as db:
        bundle = store.find_leased_bundle(db, deployment, time.time())
        if bundle is None:
            raise HTTPException(404, "Active fixture lease not found")
        try:
            file = (BLOBS / bundle["blob"]).open("rb")
        except FileNotFoundError:
            raise HTTPException(503, "Fixture data unavailable")
        if os.fstat(file.fileno()).st_size != bundle["size"]:
            file.close()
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
    with store.transaction(DATABASE, write=True) as db:
        existing = store.find_bundle(db, component, input_hash)
        if existing:
            if existing["checksum"] != checksum:
                raise HTTPException(409, "Fixture key already has different bytes")
            # Replacing identical bytes also repairs same-length disk corruption.
            status = "already_published" if available(existing) else "repaired"
            blob = existing["blob"]
            store.touch_bundle(db, existing["id"], time.time())
        else:
            status = "published"
            blob = uuid4().hex + ".zip"
            store.insert_bundle(db, component, input_hash, blob, checksum, size, time.time())
        os.replace(temp, BLOBS / blob)
    return {"status": status, "bundle_sha256": checksum}


@app.put("/v1/bundles/{component}/{input_hash}", dependencies=[publisher])
async def upload(component: str, input_hash: str, request: Request):
    if not fullmatch(COMPONENT_PATTERN, component) or not fullmatch(HASH_PATTERN, input_hash):
        raise HTTPException(422, "Invalid component or input hash")
    checksum = sha256()
    size = 0
    with tempfile.NamedTemporaryFile(dir=BLOBS, prefix="upload-", suffix=".part", delete=False) as file:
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
