"""Unit tests for ETag-incremental snapshot sync, same-bucket copy, 404 skipping, and pruning."""

from __future__ import annotations

import http.server
import io
import json
import socketserver
import threading
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError
from botocore.stub import ANY, Stubber
from ddk.catalog_access import CatalogError

from spicy_regs_ddk_bridge import r2_store
from spicy_regs_ddk_bridge.r2_store import R2ObjectStore, UpstreamHttpStorageAdapter
from spicy_regs_ddk_bridge.snapshots import (
    empty_snapshot_state,
    prune_expired_snapshots,
    record_release_in_state,
    snapshot_key_for_probe,
    sync_snapshots,
)
from spicy_regs_ddk_bridge.tables import TableSpec, resolve_selected_tables
from spicy_regs_ddk_bridge.upstream import (
    HttpRangeParquetReader,
    UpstreamProbe,
    discover_upstream_tables,
    inspect_remote_parquet,
)


def _make_parquet_bytes(tbl: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(tbl, buf)
    return buf.getvalue()


class _FakeS3Body:
    def __init__(self, data: bytes) -> None:
        self._stream = io.BytesIO(data)

    def read(self, amt: int = -1) -> bytes:
        return self._stream.read(amt)

    def close(self) -> None:
        self._stream.close()


class _FakeBoto3S3Client:
    """Thread-safe fake boto3 S3 client simulating R2 CAS headers and pagination."""

    def __init__(self, shared_state: dict[str, Any]) -> None:
        self._state = shared_state
        self.thread_id = threading.get_ident()

    def _objects(self) -> dict[str, dict[str, Any]]:
        return self._state["objects"]

    def _lock(self) -> threading.Lock:
        return self._state["lock"]

    def _err(self, code: str, status: int, message: str) -> ClientError:
        return ClientError(
            {"Error": {"Code": code, "Message": message}, "ResponseMetadata": {"HTTPStatusCode": status}},
            "S3Mock",
        )

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        with self._lock():
            obj = self._objects().get((Bucket, Key))
            if obj is None:
                raise self._err("404", 404, f"Missing {Key}")
            return {
                "ContentLength": len(obj["data"]),
                "ETag": obj["etag"],
                "ContentType": obj["content_type"],
                "LastModified": obj["last_modified"],
            }

    def get_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Range: str | None = None,
        IfMatch: str | None = None,
    ) -> dict[str, Any]:
        with self._lock():
            obj = self._objects().get((Bucket, Key))
            if obj is None:
                raise self._err("NoSuchKey", 404, f"Missing {Key}")
            self._state["gets"].append((Key, IfMatch))
            if IfMatch is not None and obj["etag"] != IfMatch:
                raise self._err("PreconditionFailed", 412, "ETag mismatch")
            data = obj["data"]
            if Range is not None:
                # bytes=start-end
                spec = Range.removeprefix("bytes=")
                s_str, e_str = spec.split("-", 1)
                data = data[int(s_str) : int(e_str) + 1]
            return {"Body": _FakeS3Body(data), "ETag": obj["etag"]}

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: Any,
        ContentType: str = "application/octet-stream",
        CacheControl: str | None = None,
        IfMatch: str | None = None,
        IfNoneMatch: str | None = None,
    ) -> dict[str, Any]:
        raw = Body if isinstance(Body, (bytes, bytearray)) else Body.read()
        raw = bytes(raw)
        with self._lock():
            existing = self._objects().get((Bucket, Key))
            if IfNoneMatch == "*" and existing is not None:
                raise self._err("PreconditionFailed", 412, f"Object {Key} already exists")
            if IfMatch is not None and (existing is None or existing["etag"] != IfMatch):
                raise self._err("PreconditionFailed", 412, f"If-Match failed for {Key}")
            etag = f'"{sha256(raw).hexdigest()[:32]}"'
            self._objects()[(Bucket, Key)] = {
                "data": raw,
                "etag": etag,
                "content_type": ContentType,
                "cache_control": CacheControl,
                "last_modified": datetime.now(timezone.utc),
            }
            self._state["puts"].append(Key)
            return {"ETag": etag}

    def list_objects_v2(
        self,
        *,
        Bucket: str,
        Prefix: str = "",
        ContinuationToken: str | None = None,
    ) -> dict[str, Any]:
        with self._lock():
            matched = sorted(
                (k, meta)
                for (b, k), meta in self._objects().items()
                if b == Bucket and k.startswith(Prefix)
            )
        start = int(ContinuationToken) if ContinuationToken else 0
        page_size = 2  # force pagination in tests!
        page = matched[start : start + page_size]
        next_idx = start + page_size
        is_trunc = next_idx < len(matched)
        return {
            "Contents": [
                {
                    "Key": k,
                    "Size": len(meta["data"]),
                    "ETag": meta["etag"],
                    "LastModified": meta["last_modified"],
                }
                for k, meta in page
            ],
            "IsTruncated": is_trunc,
            **({"NextContinuationToken": str(next_idx)} if is_trunc else {}),
        }

    def delete_objects(self, *, Bucket: str, Delete: dict[str, Any]) -> dict[str, Any]:
        deleted = []
        with self._lock():
            for entry in Delete.get("Objects") or ():
                key = entry["Key"]
                if (Bucket, key) in self._objects():
                    del self._objects()[(Bucket, key)]
                deleted.append({"Key": key})
                self._state["deletes"].append(key)
        return {"Deleted": deleted, "Errors": []}


def _make_fake_r2_store(bucket: str = "test-bkt") -> tuple[R2ObjectStore, dict[str, Any]]:
    shared: dict[str, Any] = {
        "objects": {},
        "lock": threading.Lock(),
        "puts": [],
        "gets": [],
        "deletes": [],
    }
    store = R2ObjectStore(bucket=bucket, client_factory=lambda: _FakeBoto3S3Client(shared))
    return store, shared


class _SimpleHttpFixtureServer:
    def __init__(self) -> None:
        self.files: dict[str, tuple[bytes, str]] = {}
        self.get_paths: list[str] = []
        self.head_paths: list[str] = []
        self.conditions: list[str | None] = []
        self.ranges: list[tuple[int, int]] = []
        self.honor_condition = False
        parent = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_HEAD(self) -> None:
                path = self.path.lstrip("/")
                parent.head_paths.append(path)
                entry = parent.files.get(path)
                if entry is None:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                raw, etag = entry
                self.send_response(200)
                self.send_header("Content-Length", str(len(raw)))
                if etag:
                    self.send_header("ETag", etag)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Last-Modified", "Wed, 02 Dec 2026 12:00:00 GMT")
                self.end_headers()

            def do_GET(self) -> None:
                path = self.path.lstrip("/")
                rng = self.headers.get("Range")
                if rng is None:
                    parent.get_paths.append(path)
                entry = parent.files.get(path)
                if entry is None:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                raw, etag = entry
                condition = self.headers.get("If-Match")
                parent.conditions.append(condition)
                if parent.honor_condition and condition and condition != etag:
                    self.send_error(412)
                    return
                if rng and rng.startswith("bytes="):
                    s_str, e_str = rng.removeprefix("bytes=").split("-", 1)
                    s, e = int(s_str), min(int(e_str), len(raw) - 1)
                    parent.ranges.append((s, e + 1))
                    chunk = raw[s : e + 1]
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {s}-{e}/{len(raw)}")
                    self.send_header("Content-Length", str(len(chunk)))
                    if etag:
                        self.send_header("ETag", etag)
                    self.end_headers()
                    self.wfile.write(chunk)
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(raw)))
                if etag:
                    self.send_header("ETag", etag)
                self.end_headers()
                self.wfile.write(raw)

        class _Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True

        self._srv = _Server(("127.0.0.1", 0), _Handler)
        self.base_url = f"http://127.0.0.1:{self._srv.server_address[1]}"
        self._thread = threading.Thread(target=self._srv.serve_forever, daemon=True)

    def __enter__(self) -> _SimpleHttpFixtureServer:
        self._thread.start()
        return self

    def __exit__(self, *args: Any) -> None:
        self._srv.shutdown()
        self._srv.server_close()


def test_r2_store_cas_and_thread_isolation() -> None:
    store, _shared = _make_fake_r2_store("bkt")
    assert store.thread_safe is True

    # Missing key raises CATALOG-OBJECT-MISSING
    with pytest.raises(CatalogError) as missing:
        store.head_object("does/not/exist.json")
    assert missing.value.code == "CATALOG-OBJECT-MISSING"

    res1 = store.put_bytes("a/b.json", b'{"v":1}', content_type="application/json", if_none_match=True)
    with pytest.raises(CatalogError) as conflict:
        store.put_bytes("a/b.json", b'{"v":2}', content_type="application/json", if_none_match=True)
    assert conflict.value.code == "CATALOG-REMOTE-CONFLICT"

    with pytest.raises(CatalogError) as mismatch:
        store.put_bytes("a/b.json", b'{"v":2}', content_type="application/json", if_match='"wrong"')
    assert mismatch.value.code == "CATALOG-REMOTE-CONFLICT"

    res2 = store.put_bytes("a/b.json", b'{"v":2}', content_type="application/json", if_match=res1["etag"])
    assert res2["etag"] != res1["etag"]
    assert store.get_bytes("a/b.json") == b'{"v":2}'

    # Distinct thread-local S3 clients across concurrent threads + intra-thread reuse
    clients: list[tuple[Any, bool]] = []
    lock = threading.Lock()
    barrier = threading.Barrier(4)

    def _worker() -> None:
        c1 = store._client()
        c2 = store._client()
        barrier.wait(timeout=10)
        with lock:
            clients.append((c1, c1 is c2))

    threads = [threading.Thread(target=_worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(clients) == 4
    assert all(same for _, same in clients)
    assert len({id(client) for client, _ in clients}) == 4


def test_etag_incremental_sync_and_same_bucket_copy() -> None:
    dockets_v1 = _make_parquet_bytes(pa.table({"docket_id": ["D1"]}))
    dockets_v2 = _make_parquet_bytes(pa.table({"docket_id": ["D1", "D2"]}))
    stats_v1 = _make_parquet_bytes(pa.table({"agency_code": ["EPA"], "docket_count": [1]}))

    with _SimpleHttpFixtureServer() as srv:
        srv.files["dockets.parquet"] = (dockets_v1, '"etag-d-1"')
        srv.files["agency_stats.parquet"] = (stats_v1, '"etag-s-1"')

        store, shared = _make_fake_r2_store("sync-bkt")
        specs = (
            TableSpec("dockets", "dockets.parquet", required=True),
            TableSpec("agency_stats", "agency_stats.parquet", required=True),
        )
        probes1, warnings1 = discover_upstream_tables(
            specs, base_url=srv.base_url, allow_insecure_http=True, max_workers=4
        )
        assert warnings1 == []
        flat_probes1 = [probes1["dockets"][0], probes1["agency_stats"][0]]

        # 1. Initial sync downloads & uploads both
        synced1, state1 = sync_snapshots(
            flat_probes1,
            store=store,
            state=empty_snapshot_state(),
            snapshot_prefix="ddk/snapshots",
            max_workers=4,
        )
        assert len(srv.get_paths) == 2
        assert all(not s.reused and s.copy_mode == "stream-upload" for s in synced1)
        snap_d1 = synced1[0].snapshot_key
        snap_s1 = synced1[1].snapshot_key
        assert snap_d1.startswith("ddk/snapshots/dockets/")
        assert len(shared["puts"]) == 2

        # 2. Second run with unchanged ETags reuses zero-copy without ANY full HTTP GET!
        srv.get_paths.clear()
        shared["puts"].clear()
        synced2, state2 = sync_snapshots(
            flat_probes1,
            store=store,
            state=state1,
            snapshot_prefix="ddk/snapshots",
            max_workers=4,
        )
        assert srv.get_paths == []
        assert shared["puts"] == []
        assert all(s.reused and s.copy_mode == "reused" for s in synced2)
        assert synced2[0].snapshot_key == snap_d1
        assert synced2[1].snapshot_key == snap_s1

        # 3. Only dockets changes -> only dockets is re-downloaded; agency_stats stays reused
        srv.files["dockets.parquet"] = (dockets_v2, '"etag-d-2"')
        probes3, _ = discover_upstream_tables(
            specs, base_url=srv.base_url, allow_insecure_http=True, max_workers=4
        )
        flat_probes3 = [probes3["dockets"][0], probes3["agency_stats"][0]]
        synced3, _state3 = sync_snapshots(
            flat_probes3,
            store=store,
            state=state2,
            snapshot_prefix="ddk/snapshots",
            max_workers=4,
        )
        assert srv.get_paths == ["dockets.parquet"]
        assert synced3[0].reused is False
        assert synced3[0].snapshot_key != snap_d1
        assert synced3[1].reused is True
        assert synced3[1].snapshot_key == snap_s1

        # 4. Same-bucket mode reads via R2 and uploads those bytes without a full HTTP GET.
        srv.get_paths.clear()
        shared["gets"].clear()
        store.put_bytes("dockets.parquet", dockets_v2)
        head_r2 = store.head_object("dockets.parquet")
        probe_sb = UpstreamProbe(
            table_name="dockets",
            upstream_key="dockets.parquet",
            url=f"{srv.base_url}/dockets.parquet",
            size=len(dockets_v2),
            etag=head_r2["etag"],
            last_modified="2026-12-02T12:00:00Z",
            rows=2,
            footer_sha256=probes3["dockets"][0].footer_sha256,
            arrow_schema=probes3["dockets"][0].arrow_schema,
            partition_values={},
        )
        synced_sb, _ = sync_snapshots(
            [probe_sb],
            store=store,
            state=empty_snapshot_state(),
            snapshot_prefix="ddk/same-bucket-snapshots",
            same_bucket_copy=True,
            max_workers=2,
        )
        assert srv.get_paths == []
        snapshot = synced_sb[0]
        assert snapshot.copy_mode == "stream-upload"
        assert shared["gets"] == [
            ("dockets.parquet", head_r2["etag"]),
            (snapshot.snapshot_key, snapshot.snapshot_etag),
        ]
        assert shared["puts"][-1] == snapshot.snapshot_key


def _versions() -> tuple[bytes, bytes]:
    # Changing only the middle value preserves length, row count, min/max and footer bytes.
    def encode(value: int) -> bytes:
        buf = io.BytesIO()
        pq.write_table(pa.table({"value": [1, value, 9]}), buf, compression="NONE", use_dictionary=False)
        return buf.getvalue()

    return encode(2), encode(7)


def _inspect(server: _SimpleHttpFixtureServer) -> UpstreamProbe:
    return inspect_remote_parquet(
        f"{server.base_url}/test.parquet",
        table_name="test",
        upstream_key="test.parquet",
        allow_insecure_http=True,
    )


@pytest.mark.parametrize("honor_condition", [True, False])
def test_sync_refuses_changed_bytes_and_requires_fresh_discovery(honor_condition: bool) -> None:
    first, second = _versions()
    store, shared = _make_fake_r2_store()
    with _SimpleHttpFixtureServer() as server:
        server.honor_condition = honor_condition
        server.files["test.parquet"] = (first, '"A"')
        stale = _inspect(server)
        server.files["test.parquet"] = (second, '"B"')
        state = empty_snapshot_state()
        with pytest.raises(CatalogError, match="(?i)reinspect"):
            sync_snapshots([stale], store=store, state=state, snapshot_prefix="snapshots")
        assert len(server.conditions) == len(server.ranges) + 1
        assert set(server.conditions) == {'"A"'}
        server.conditions.clear()
        assert not shared["puts"] and not state["objects"]
        current = _inspect(server)
        assert stale.size == current.size and stale.footer_sha256 == current.footer_sha256
        assert sha256(first).digest() != sha256(second).digest()
        result, _ = sync_snapshots([current], store=store, state=state, snapshot_prefix="snapshots")
        assert set(server.conditions) == {'"B"'}
        assert result[0].etag == '"B"' and result[0].sha256 == sha256(second).hexdigest()


@pytest.mark.parametrize("rows", [3, 50_000])
def test_unchanged_discovery_and_sync_do_not_read_full_source(rows: int) -> None:
    data = _make_parquet_bytes(pa.table({"value": range(rows)}))
    store, shared = _make_fake_r2_store()
    with _SimpleHttpFixtureServer() as server:
        server.files["test.parquet"] = (data, '"A"')
        _, state = sync_snapshots(
            [_inspect(server)], store=store, state=empty_snapshot_state(), snapshot_prefix="snap"
        )
        server.ranges.clear()
        server.get_paths.clear()
        shared["puts"].clear()
        snapshots, _ = sync_snapshots([_inspect(server)], store=store, state=state, snapshot_prefix="snap")
        assert snapshots[0].reused and not server.get_paths and not shared["puts"]
        size = len(data)
        footer_size = int.from_bytes(data[-8:-4], "little")
        bytes_read = sum(end - start for start, end in server.ranges)
        assert bytes_read < size
        if rows == 3:
            assert bytes_read == footer_size + 12
        else:
            assert bytes_read <= 65536 + 4 and len(server.ranges) == 2


def test_http_requires_a_single_strong_matching_etag_for_every_read() -> None:
    data, _ = _versions()
    store, shared = _make_fake_r2_store()
    with _SimpleHttpFixtureServer() as server:
        server.files["test.parquet"] = (data, '"A"')
        probe = _inspect(server)
        for tag in ["", 'W/"A"', "A", '"A","B"', '"a"']:
            server.files["test.parquet"] = (data, tag)
            if tag != '"a"':
                with pytest.raises(CatalogError, match="ETag"):
                    _inspect(server)
            with pytest.raises(CatalogError, match="ETag"):
                HttpRangeParquetReader(
                    probe.url, expected_byte_size=probe.size, etag=probe.etag, allow_insecure_http=True
                )
            with pytest.raises(CatalogError, match="ETag"):
                sync_snapshots([probe], store=store, state=empty_snapshot_state(), snapshot_prefix="snap")
        assert not shared["puts"]


def test_http_adapter_checks_the_requested_version_on_ranges_and_full_reads() -> None:
    first, second = _versions()
    with _SimpleHttpFixtureServer() as server:
        server.files["test.parquet"] = (first, '"A"')
        adapter = UpstreamHttpStorageAdapter(server.base_url, allow_insecure_http=True)
        adapter.head_object("test.parquet")
        server.files["test.parquet"] = (second, '"B"')
        for byte_range in [None, (0, 3)]:
            with pytest.raises(CatalogError, match="ETag"):
                adapter.get_bytes("test.parquet", byte_range=byte_range, if_match='"B"')
            with pytest.raises(CatalogError, match="ETag"):
                adapter.get_bytes("test.parquet", byte_range=byte_range, if_match='"A"')
        assert server.conditions == ['"A"', '"A"']


def test_same_bucket_uploads_verified_bytes_even_if_source_changes_after_download(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, second = _versions()
    store, shared = _make_fake_r2_store()
    tag = store.put_bytes("test.parquet", first)["etag"]

    put = store.put_file

    def swap(key, path, **kwargs):
        assert kwargs["if_none_match"] is True
        assert shared["gets"] == [("test.parquet", tag)]
        store.put_bytes("test.parquet", second)
        return put(key, path, **kwargs)

    monkeypatch.setattr(store, "put_file", swap)
    with _SimpleHttpFixtureServer() as server:
        server.files["test.parquet"] = (first, tag)
        items, _ = sync_snapshots(
            [_inspect(server)], store=store, state=empty_snapshot_state(), snapshot_prefix="snap",
            same_bucket_copy=True,
        )
        assert items[0].copy_mode == "stream-upload"
        assert store.get_bytes(items[0].snapshot_key) == first
        assert store.get_bytes("test.parquet") == second
        assert not server.get_paths


@pytest.mark.parametrize("ignore_condition", [False, True])
def test_same_bucket_rejects_changed_source(ignore_condition: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    first, second = _versions()
    store, shared = _make_fake_r2_store()
    tag = store.put_bytes("test.parquet", first)["etag"]
    original = _FakeBoto3S3Client.get_object

    def swap(client: _FakeBoto3S3Client, **kwargs: Any) -> dict[str, Any]:
        assert kwargs["IfMatch"] == tag
        if ignore_condition:
            del kwargs["IfMatch"]
        store.put_bytes("test.parquet", second)
        return original(client, **kwargs)

    monkeypatch.setattr(_FakeBoto3S3Client, "get_object", swap)
    with _SimpleHttpFixtureServer() as server:
        server.files["test.parquet"] = (first, tag)
        with pytest.raises(CatalogError, match="ETag"):
            sync_snapshots(
                [_inspect(server)], store=store, state=empty_snapshot_state(), snapshot_prefix="snap",
                same_bucket_copy=True,
            )
        assert set(shared["puts"]) == {"test.parquet"}


def test_same_bucket_never_overwrites_competing_winner(monkeypatch: pytest.MonkeyPatch) -> None:
    first, second = _versions()
    store, shared = _make_fake_r2_store()
    tag = store.put_bytes("test.parquet", first)["etag"]
    with _SimpleHttpFixtureServer() as server:
        server.files["test.parquet"] = (first, tag)
        probe = _inspect(server)
        destination = snapshot_key_for_probe("snap", probe, sha256(first).hexdigest())
        original = store.put_file

        def race(key, path, **kwargs):
            assert key == destination
            store.put_bytes(key, second, if_none_match=True)
            return original(key, path, **kwargs)

        monkeypatch.setattr(store, "put_file", race)
        with pytest.raises(CatalogError, match="SHA-256"):
            sync_snapshots(
                [probe], store=store, state=empty_snapshot_state(), snapshot_prefix="snap",
                same_bucket_copy=True,
            )
        assert shared["puts"] == ["test.parquet", destination]
        assert store.get_bytes(destination) == second


@pytest.mark.parametrize("conflict", [False, True])
def test_multipart_conditions_apply_at_completion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, conflict: bool
) -> None:
    client = boto3.client(
        "s3", region_name="auto", aws_access_key_id="test", aws_secret_access_key="test",
        endpoint_url="http://127.0.0.1:1",
    )
    store = R2ObjectStore(bucket="test", client_factory=lambda: client)
    path = tmp_path / "large"
    with path.open("wb") as fh:
        fh.truncate((16 << 20) + 1)
    monkeypatch.setattr(r2_store, "_SINGLE_PUT_LIMIT_BYTES", 1)
    target = {"Bucket": "test", "Key": "large"}
    upload = {**target, "UploadId": "pending"}
    with Stubber(client) as stub:
        stub.add_response(
            "create_multipart_upload", {"UploadId": "pending"},
            {**target, "ContentType": "application/octet-stream", "CacheControl": "immutable"},
        )
        parts = []
        for number in [1, 2]:
            part = {"ETag": f'"part-{number}"'}
            stub.add_response("upload_part", part, {**upload, "PartNumber": number, "Body": ANY})
            parts.append({**part, "PartNumber": number})
        complete = {**upload, "MultipartUpload": {"Parts": parts}, "IfNoneMatch": "*"}
        if conflict:
            stub.add_client_error(
                "complete_multipart_upload", "PreconditionFailed", http_status_code=412,
                expected_params=complete,
            )
            stub.add_response("abort_multipart_upload", {}, upload)
            with pytest.raises(CatalogError) as exc:
                store.put_file("large", path, if_none_match=True, cache_control="immutable")
            assert exc.value.code == "CATALOG-REMOTE-CONFLICT"
        else:
            stub.add_response("complete_multipart_upload", {"ETag": '"done-2"'}, complete)
            result = store.put_file("large", path, if_none_match=True, cache_control="immutable")
            assert result == {"key": "large", "bytes": path.stat().st_size, "etag": '"done-2"'}
        stub.assert_no_pending_responses()


@pytest.mark.parametrize("when", ["existing", "conflict", "uploaded", "warm"])
def test_rejects_wrong_same_length_destination(when: str, monkeypatch: pytest.MonkeyPatch) -> None:
    first, second = _versions()
    store, _ = _make_fake_r2_store()
    with _SimpleHttpFixtureServer() as server:
        server.files["test.parquet"] = (first, '"A"')
        probe = _inspect(server)
        state = empty_snapshot_state()
        key = snapshot_key_for_probe("snap", probe, sha256(first).hexdigest())
        if when == "warm":
            _, state = sync_snapshots([probe], store=store, state=state, snapshot_prefix="snap")
        if when in {"warm", "existing"}:
            store.put_bytes(key, second)
        else:
            original = store.put_file

            def race(*args: Any, **kwargs: Any) -> dict[str, Any]:
                if when == "conflict":
                    store.put_bytes(key, second)
                    return original(*args, **kwargs)
                response = original(*args, **kwargs)
                store.put_bytes(key, second)
                return response

            monkeypatch.setattr(store, "put_file", race)
        with pytest.raises(CatalogError, match="SHA-256"):
            sync_snapshots([probe], store=store, state=state, snapshot_prefix="snap")
        assert store.get_bytes(key) == second


def test_reuse_requires_verified_state_and_unchanged_destination() -> None:
    first, _ = _versions()
    store, shared = _make_fake_r2_store()
    with _SimpleHttpFixtureServer() as server:
        server.files["test.parquet"] = (first, '"A"')
        probe = _inspect(server)
        result, state = sync_snapshots(
            [probe], store=store, state=empty_snapshot_state(), snapshot_prefix="snap"
        )
        key = result[0].snapshot_key
        assert shared["gets"] == [(key, store.head_object(key)["etag"])]
        server.get_paths.clear()
        shared["gets"].clear()
        shared["puts"].clear()
        warm, _ = sync_snapshots([probe], store=store, state=state, snapshot_prefix="snap")
        assert warm[0].reused and not server.get_paths and not shared["gets"] and not shared["puts"]
        for field, value in [
            ("snapshot_etag", None), ("snapshot_key", "alien"), ("sha256", "a" * 64),
            ("md5", "f" * 32), ("upstream_url", "https://different.test/"), ("rows", 42),
        ]:
            entry = state["objects"]["test.parquet"]
            damaged = {"objects": {"test.parquet": {**entry, field: value}}}
            _, repaired = sync_snapshots([probe], store=store, state=damaged, snapshot_prefix="snap")
            assert repaired["objects"] == state["objects"]
        assert not shared["puts"]


def test_comment_discovery_uses_the_published_files_even_without_monthly_groups() -> None:
    part = "comments/agency/agency_code=Z/part-0.parquet"
    daily = "docket_daily_comment_volume.parquet"
    tags = {"comments.parquet": '"flat"', part: '"Z-1"'}
    index = pa.table({"agency_code": pa.array([], type=pa.string())})
    with _SimpleHttpFixtureServer() as srv:
        srv.files[part] = (_make_parquet_bytes(pa.table({"comment_id": ["c"]})), tags[part])
        empty = pa.table({"comment_count": pa.array([], type=pa.int64())})
        srv.files[daily] = (_make_parquet_bytes(empty), '"daily"')
        # Earlier indexes list the partitions but leave daily counts to a separate publisher.
        for metadata in [
            {"spicy_regs.comments_etags": json.dumps(tags)},
            {
                "spicy_regs.comments_etags": json.dumps({**tags, daily: '"daily"'}),
                "spicy_regs.comments_agency_rows": '{"Z":1}',
            },
        ]:
            body = _make_parquet_bytes(index.replace_schema_metadata(metadata))
            srv.files["comments_index.parquet"] = (body, f'"{sha256(body).hexdigest()}"')
            probes, warnings = discover_upstream_tables(
                resolve_selected_tables("comments,docket_daily_comment_volume"),
                base_url=srv.base_url, allow_insecure_http=True,
            )
            assert not warnings and set(probes) == {"comments", "docket_daily_comment_volume"}
            assert [p.partition_values for p in probes["comments"]] == [{"agency_code": "Z"}]
        assert "comments.parquet" not in srv.head_paths and not srv.get_paths


def test_daily_only_checks_the_index_when_it_lists_the_daily_file() -> None:
    daily = "docket_daily_comment_volume"
    key = daily + ".parquet"
    part = "comments/agency/agency_code=A/part-0.parquet"
    tags = {"comments.parquet": '"flat"', part: '"agency"'}
    index = pa.table({"agency_code": ["A"]})
    with _SimpleHttpFixtureServer() as srv:
        def select_daily():
            probes, warnings = discover_upstream_tables(
                resolve_selected_tables(daily), base_url=srv.base_url, allow_insecure_http=True,
            )
            assert not warnings and list(probes) == [daily]

        def set_index(members):
            table = index.replace_schema_metadata({"spicy_regs.comments_etags": json.dumps(members)})
            data = _make_parquet_bytes(table)
            srv.files["comments_index.parquet"] = (data, f'"{sha256(data).hexdigest()}"')

        data = _make_parquet_bytes(pa.table({"comment_count": [2]}))
        srv.files[key] = (data, '"daily"')
        select_daily()  # Standalone feed with no monthly index.
        srv.files["comments_index.parquet"] = (_make_parquet_bytes(index), '"legacy"')
        select_daily()
        set_index(tags)
        select_daily()  # Separate daily publisher.
        set_index({**tags, key: '"daily"'})
        select_daily()
        srv.files[key] = (_make_parquet_bytes(pa.table({"comment_count": [77]})), '"changed"')
        with pytest.raises(CatalogError, match="ETag changed"):
            select_daily()
        del srv.files[key]
        with pytest.raises(CatalogError, match="missing file"):
            select_daily()
        assert set(srv.head_paths) == {"comments_index.parquet", key} and not srv.get_paths


def test_comment_discovery_refuses_incomplete_or_mixed_members_before_publication() -> None:
    part = "comments/agency/agency_code=A/part-0.parquet"
    daily = "docket_daily_comment_volume.parquet"
    tags = {"comments.parquet": '"flat"', part: '"A"', daily: '"daily"'}
    with _SimpleHttpFixtureServer() as srv:
        def discover(tables="comments", *, agency="A", rows='{"A":1}', etags=json.dumps(tags)):
            index = pa.table({"agency_code": [agency]}).replace_schema_metadata({
                "spicy_regs.comments_etags": etags, "spicy_regs.comments_agency_rows": rows,
            })
            body = _make_parquet_bytes(index)
            srv.files["comments_index.parquet"] = (body, f'"{sha256(body).hexdigest()}"')
            discover_upstream_tables(
                resolve_selected_tables(tables), base_url=srv.base_url, allow_insecure_http=True,
            )

        with pytest.raises(CatalogError, match="missing file"):
            discover()
        data = _make_parquet_bytes(pa.table({"comment_id": ["c"]}))
        srv.files[part] = (data, '"stale"')
        with pytest.raises(CatalogError, match="ETag changed"):
            discover()
        srv.files[part] = (data, tags[part])
        with pytest.raises(CatalogError, match="expected 2"):
            discover(rows='{"A":2}')
        with pytest.raises(CatalogError, match="counts disagree"):
            discover(rows='{"A":1,"Z":1}')
        with pytest.raises(CatalogError, match="Incomplete"):
            discover(agency="Z")
        with pytest.raises(CatalogError, match="invalid"):
            discover(etags="broken")
        with pytest.raises(CatalogError, match="missing file"):
            discover("comments_index,docket_daily_comment_volume")
        srv.files[daily] = (data, '"stale"')
        with pytest.raises(CatalogError, match="ETag changed"):
            discover("comments_index,docket_daily_comment_volume")


def test_discovery_404_skipping_for_optional_tables_and_missing_comment_agencies() -> None:
    dockets = _make_parquet_bytes(pa.table({"docket_id": ["D1"]}))
    idx = _make_parquet_bytes(pa.table({
        "agency_code": ["EPA", "MISSING_AG"],
        "docket_id": ["D1", "D2"],
        "year": [2026, 2026],
        "month": [12, 12],
        "row_count": [1, 1],
    }))
    epa_comments = _make_parquet_bytes(pa.table({"comment_id": ["C1"], "docket_id": ["D1"]}))

    with _SimpleHttpFixtureServer() as srv:
        srv.files["dockets.parquet"] = (dockets, '"e1"')
        srv.files["comments_index.parquet"] = (idx, '"e2"')
        srv.files["comments/agency/agency_code=EPA/part-0.parquet"] = (epa_comments, '"e3"')

        specs = (
            TableSpec("dockets", "dockets.parquet", required=True),
            TableSpec("comments_index", "comments_index.parquet", required=True),
            TableSpec(
                "comments",
                "comments/agency/agency_code={agency_code}/part-0.parquet",
                required=True,
                is_partitioned=True,
                partition_keys=("agency_code",),
            ),
            TableSpec("cfr_sections", "cfr_sections.parquet", required=False),
        )
        probes, warnings = discover_upstream_tables(
            specs, base_url=srv.base_url, allow_insecure_http=True, max_workers=4
        )
        assert "cfr_sections" not in probes
        assert [p.partition_values["agency_code"] for p in probes["comments"]] == ["EPA"]
        assert any("cfr_sections" in w and "404" in w for w in warnings)
        assert any("MISSING_AG" in w and "404" in w for w in warnings)

        # Required table 404 raises CATALOG-OBJECT-MISSING
        with pytest.raises(CatalogError) as req_exc:
            discover_upstream_tables(
                (TableSpec("documents", "documents.parquet", required=True),),
                base_url=srv.base_url,
                allow_insecure_http=True,
            )
        assert req_exc.value.code == "CATALOG-OBJECT-MISSING"


def test_prune_expired_snapshots_retains_releases_and_min_age_window() -> None:
    store, shared = _make_fake_r2_store("prune-bkt")
    now = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)
    old_ts = now - timedelta(hours=48)
    recent_ts = now - timedelta(hours=2)

    state = empty_snapshot_state()
    for rel_idx in range(1, 7):
        key = f"ddk/snapshots/dockets/{rel_idx:064x}.parquet"
        store.put_bytes(key, f"payload-{rel_idx}".encode())
        shared["objects"][("prune-bkt", key)]["last_modified"] = old_ts
        state = record_release_in_state(
            state,
            release_id=f"{rel_idx:064x}",
            snapshot_keys=[key],
        )

    # Add two unreferenced snapshots: one old (48h -> delete) and one recent (2h -> keep)
    orphan_old = f"ddk/snapshots/dockets/{'a' * 64}.parquet"
    orphan_recent = f"ddk/snapshots/dockets/{'b' * 64}.parquet"
    store.put_bytes(orphan_old, b"old-orphan")
    shared["objects"][("prune-bkt", orphan_old)]["last_modified"] = old_ts
    store.put_bytes(orphan_recent, b"recent-orphan")
    shared["objects"][("prune-bkt", orphan_recent)]["last_modified"] = recent_ts

    # Dry run deletes nothing but reports release #1 (oldest beyond retain_releases=5) + orphan_old
    dry_res = prune_expired_snapshots(
        store,
        snapshot_prefix="ddk/snapshots",
        state=state,
        retain_releases=5,
        min_age_hours=24.0,
        dry_run=True,
        now=now,
    )
    rel1_key = f"ddk/snapshots/dockets/{1:064x}.parquet"
    assert set(dry_res["candidates"]) == {rel1_key, orphan_old}
    assert dry_res["deleted"] == []
    assert dry_res["skipped_recent_count"] == 1
    assert store.head_object(rel1_key)["size"] > 0

    # Apply prune
    applied = prune_expired_snapshots(
        store,
        snapshot_prefix="ddk/snapshots",
        state=state,
        retain_releases=5,
        min_age_hours=24.0,
        dry_run=False,
        now=now,
    )
    assert set(applied["deleted"]) == {rel1_key, orphan_old}
    with pytest.raises(CatalogError):
        store.head_object(rel1_key)
    with pytest.raises(CatalogError):
        store.head_object(orphan_old)
    # Latest 5 releases + recent orphan remain intact
    for rel_idx in range(2, 7):
        assert store.head_object(f"ddk/snapshots/dockets/{rel_idx:064x}.parquet")["size"] > 0
    assert store.head_object(orphan_recent)["size"] > 0
