import os
import sqlite3
import unittest
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4
from zipfile import ZipFile

from fastapi import HTTPException

from backend import main
from database import store


class CacheTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.multiple(main, DATABASE=root / "cache.sqlite3", BLOBS=root / "blobs"))
        self.enterContext(patch.dict(os.environ, {
            "CACHE_CLIENT_TOKEN": "a" * 32, "CACHE_PUBLISH_TOKEN": "b" * 32
        }))
        main.BLOBS.mkdir()
        store.initialize(main.DATABASE)
        self.deployment = uuid4()
        self.key = main.BundleKey(component="demo", input_hash="a" * 64)
        self.temp = root / "sample.zip"
        with ZipFile(self.temp, "w") as archive:
            archive.writestr("fixture", b"example")
        self.data = self.temp.read_bytes()
        self.publish(self.key, self.data)
        self.blob = next(main.BLOBS.glob("*.zip"))
        main.acquire(self.deployment, self.key)

    def publish(self, key, data):
        self.temp.write_bytes(data)
        return main.publish(self.temp, key.component, key.input_hash, sha256(data).hexdigest(), len(data))

    def check_status(self, status, function, *args):
        with self.assertRaises(HTTPException) as error:
            function(*args)
        self.assertEqual(error.exception.status_code, status)

    async def test_repair_preserves_binding_and_rejects_different_bytes(self):
        for damage in ("missing", "truncated"):
            with self.subTest(damage=damage):
                if damage == "missing":
                    self.blob.unlink()
                else:
                    self.blob.write_bytes(self.data[:10])
                self.check_status(404, main.acquire, self.deployment, self.key)
                self.check_status(503, main.download, self.deployment)
                self.check_status(409, self.publish, self.key, self.data + b"changed")
                self.assertEqual(self.publish(self.key, self.data)["status"], "repaired")
                response = main.download(self.deployment)
                self.assertEqual(b"".join([chunk async for chunk in response.body_iterator]), self.data)

    def test_expired_lease_rebinds_before_cleanup(self):
        second = main.BundleKey(component="other", input_hash="b" * 64)
        self.publish(second, self.data)
        self.check_status(409, main.acquire, self.deployment, second)
        with store.transaction(main.DATABASE, write=True) as db:
            db.execute("UPDATE leases SET expires = 0")
        self.check_status(404, main.download, self.deployment)
        main.acquire(self.deployment, second)
        with store.transaction(main.DATABASE) as db:
            bundle = store.find_leased_bundle(db, self.deployment, 0)
            self.assertEqual(bundle["component"], second.component)

    async def test_cleanup_protects_live_download_and_recovers_after_restart(self):
        orphan = main.BLOBS / (uuid4().hex + ".zip")
        pending = main.BLOBS / "upload-test.part"
        unrelated = main.BLOBS / "other.zip"
        for path in (orphan, pending, unrelated):
            path.touch()
        with store.transaction(main.DATABASE, write=True) as db:
            db.execute("UPDATE bundles SET last_used = 0")
        self.assertEqual(main.prune()["deleted"], 0)
        self.assertFalse(orphan.exists())
        self.assertTrue(pending.exists())
        async with main.lifespan(main.app):
            self.assertFalse(pending.exists())
            self.assertTrue(unrelated.exists())
            response = main.download(self.deployment)
            main.release(self.deployment)
            self.assertEqual(main.prune()["deleted"], 1)
            self.assertFalse(self.blob.exists())
            self.assertEqual(b"".join([chunk async for chunk in response.body_iterator]), self.data)

    async def test_missing_index_does_not_destroy_zips(self):
        main.DATABASE.rename(main.DATABASE.with_suffix(".backup"))
        with self.assertRaises(RuntimeError):
            async with main.lifespan(main.app):
                self.fail("Unexpected startup")
        self.assertEqual(self.blob.read_bytes(), self.data)

    async def test_upgrade_keeps_existing_bundle_and_lease(self):
        with closing(sqlite3.connect(main.DATABASE)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode = DELETE").fetchone()[0], "delete")
        async with main.lifespan(main.app):
            with store.transaction(main.DATABASE) as db:
                self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            response = main.download(self.deployment)
            self.assertEqual(b"".join([chunk async for chunk in response.body_iterator]), self.data)

    def test_read_snapshot_does_not_block_writer(self):
        with store.transaction(main.DATABASE) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            self.assertIsNotNone(store.find_lease(db, self.deployment, 0))
            main.release(self.deployment)
            self.assertIsNotNone(store.find_lease(db, self.deployment, 0))
        self.check_status(404, main.download, self.deployment)

    def test_busy_writer_is_retryable(self):
        with patch.object(store, "BUSY_TIMEOUT", 0), store.transaction(main.DATABASE, write=True):
            with self.assertRaises(store.CacheBusy):
                main.release(self.deployment)
