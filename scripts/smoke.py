import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from io import BytesIO
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4
from zipfile import ZipFile

BASE = sys.argv[1].rstrip("/")
CLIENT = os.environ["CACHE_CLIENT_TOKEN"]
PUBLISHER = os.environ["CACHE_PUBLISH_TOKEN"]


def call(method, path, *, token=CLIENT, data=None, content_type=None, expected=200):
    headers = {"Authorization": f"Bearer {token}"}
    if content_type:
        headers["Content-Type"] = content_type
    request = Request(BASE + path, data=data, headers=headers, method=method)
    try:
        response = urlopen(request, timeout=60)
    except HTTPError as error:
        response = error
    with response:
        body = response.read()
        if response.status != expected:
            raise AssertionError((method, path, response.status, body[:300]))
        return body


def main():
    call("GET", "/health")
    key = sha256(uuid4().bytes).hexdigest()
    deployment = f"/v1/deployments/{uuid4()}/fixture"
    publish = f"/v1/bundles/demo/{key}"
    lookup = json.dumps({"component": "demo", "input_hash": key}).encode()
    params = {"data": lookup, "content_type": "application/json"}
    archive = BytesIO()
    with ZipFile(archive, "w") as bundle:
        bundle.writestr("sample.bin", bytes(20_000_000))
        bundle.writestr("sample.tsv", "name\tvalue\nsample\t1\n")
    data = archive.getvalue()
    digest = sha256(data).hexdigest()
    call("POST", deployment, expected=404, **params)
    call("PUT", publish, token=CLIENT, data=b"", expected=401)

    def upload(_):
        result = call("PUT", publish, token=PUBLISHER, data=data)
        return json.loads(result)["status"]

    with ThreadPoolExecutor(max_workers=3) as pool:
        statuses = sorted(pool.map(upload, range(3)))
    assert statuses == ["already_published", "already_published", "published"], statuses
    call("PUT", publish, token=PUBLISHER, data=b"invalid-zip", expected=422)
    call("PUT", publish, token=PUBLISHER, data=data + b"changed", expected=409)
    bundle = json.loads(call("POST", deployment, **params))
    try:
        assert bundle["bundle_sha256"] == digest and bundle["size"] == len(data)

        def download(_):
            return sha256(call("GET", bundle["download_path"])).hexdigest()

        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(download, range(3)))
        assert results == [digest] * 3, results
    finally:
        call("DELETE", deployment, expected=204)
    call("GET", bundle["download_path"], expected=404)
    print("Passed cache miss, concurrent publish, immutable key, and 3 parallel 20 MB downloads.")


if __name__ == "__main__":
    main()
