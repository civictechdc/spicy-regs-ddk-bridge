"""End-to-end tests for --dry-run, --publish, idempotent publish, updates, and --verify-live."""

from __future__ import annotations

import http.server
import io
import json
import socketserver
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError
from ddk.catalog_access import CatalogError, follow_catalog_relationship, serve_catalog_read
from ddk.documents import validate_document

from spicy_regs_ddk_bridge import cli
from spicy_regs_ddk_bridge.cli import run_dry_run, run_publish, run_verify_live
from spicy_regs_ddk_bridge.r2_store import R2ObjectStore


def _pq_bytes(tbl: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(tbl, buf)
    return buf.getvalue()


class _FakeS3Body:
    def __init__(self, data: bytes) -> None:
        self._buf = io.BytesIO(data)

    def read(self, amt: int = -1) -> bytes:
        return self._buf.read(amt)

    def close(self) -> None:
        self._buf.close()


class _MockR2AndUpstreamServer:
    """Single loopback HTTP server hosting `/upstream/*` and public R2 `/r2/*` backed by fake boto3 S3."""

    def __init__(self, bucket: str = "e2e-bkt") -> None:
        self.bucket = bucket
        self.upstream_files: dict[str, tuple[bytes, str]] = {}
        self.r2_objects: dict[tuple[str, str], dict[str, Any]] = {}
        self.lock = threading.Lock()
        self.upstream_full_gets: list[str] = []
        self.r2_full_gets: list[str] = []
        parent = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def _lookup(self, path: str) -> tuple[bytes, str, str] | None:
                clean = path.lstrip("/")
                if clean.startswith("upstream/"):
                    key = clean.removeprefix("upstream/")
                    entry = parent.upstream_files.get(key)
                    if entry is None:
                        return None
                    return entry[0], entry[1], "application/vnd.apache.parquet"
                if clean.startswith("r2/"):
                    key = clean.removeprefix("r2/")
                    with parent.lock:
                        obj = parent.r2_objects.get((parent.bucket, key))
                    if obj is None:
                        return None
                    return obj["data"], obj["etag"], obj["content_type"]
                return None

            def do_HEAD(self) -> None:
                found = self._lookup(self.path)
                if found is None:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                raw, etag, ctype = found
                self.send_response(200)
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("ETag", etag)
                self.send_header("Content-Type", ctype)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Last-Modified", "Wed, 02 Dec 2026 12:00:00 GMT")
                self.end_headers()

            def do_GET(self) -> None:
                clean = self.path.lstrip("/")
                rng = self.headers.get("Range")
                if rng is None:
                    if clean.startswith("upstream/"):
                        parent.upstream_full_gets.append(clean.removeprefix("upstream/"))
                    elif clean.startswith("r2/"):
                        parent.r2_full_gets.append(clean.removeprefix("r2/"))
                found = self._lookup(self.path)
                if found is None:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                raw, etag, ctype = found
                if rng and rng.startswith("bytes="):
                    s_str, e_str = rng.removeprefix("bytes=").split("-", 1)
                    s, e = int(s_str), min(int(e_str), len(raw) - 1)
                    chunk = raw[s : e + 1]
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {s}-{e}/{len(raw)}")
                    self.send_header("Content-Length", str(len(chunk)))
                    self.send_header("ETag", etag)
                    self.send_header("Content-Type", ctype)
                    self.end_headers()
                    self.wfile.write(chunk)
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("ETag", etag)
                self.send_header("Content-Type", ctype)
                self.end_headers()
                self.wfile.write(raw)

        class _Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True

        self._srv = _Server(("127.0.0.1", 0), _Handler)
        self.origin = f"http://127.0.0.1:{self._srv.server_address[1]}"
        self.upstream_base_url = f"{self.origin}/upstream"
        self.r2_public_url = f"{self.origin}/r2"
        self._thread = threading.Thread(target=self._srv.serve_forever, daemon=True)

    def __enter__(self) -> _MockR2AndUpstreamServer:
        self._thread.start()
        return self

    def __exit__(self, *args: Any) -> None:
        self._srv.shutdown()
        self._srv.server_close()

    def make_store(self) -> R2ObjectStore:
        parent = self

        class _Client:
            def _err(self, code: str, status: int, msg: str) -> ClientError:
                return ClientError(
                    {"Error": {"Code": code, "Message": msg}, "ResponseMetadata": {"HTTPStatusCode": status}},
                    "MockR2",
                )

            def head_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
                with parent.lock:
                    obj = parent.r2_objects.get((Bucket, Key))
                    if obj is None:
                        raise self._err("404", 404, f"Missing {Key}")
                    return {
                        "ContentLength": len(obj["data"]),
                        "ETag": obj["etag"],
                        "ContentType": obj["content_type"],
                        "LastModified": obj["last_modified"],
                    }

            def get_object(
                self, *, Bucket: str, Key: str, Range: str | None = None, IfMatch: str | None = None
            ) -> dict[str, Any]:
                with parent.lock:
                    obj = parent.r2_objects.get((Bucket, Key))
                    if obj is None:
                        raise self._err("NoSuchKey", 404, f"Missing {Key}")
                    if IfMatch is not None and obj["etag"] != IfMatch:
                        raise self._err("PreconditionFailed", 412, "ETag mismatch")
                    data = obj["data"]
                    if Range is not None:
                        s_str, e_str = Range.removeprefix("bytes=").split("-", 1)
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
                raw = bytes(Body if isinstance(Body, (bytes, bytearray)) else Body.read())
                with parent.lock:
                    existing = parent.r2_objects.get((Bucket, Key))
                    if IfNoneMatch == "*" and existing is not None:
                        raise self._err("PreconditionFailed", 412, f"Already exists: {Key}")
                    if IfMatch is not None and (existing is None or existing["etag"] != IfMatch):
                        raise self._err("PreconditionFailed", 412, f"ETag mismatch: {Key}")
                    etag = f'"{sha256(raw).hexdigest()[:32]}"'
                    parent.r2_objects[(Bucket, Key)] = {
                        "data": raw,
                        "etag": etag,
                        "content_type": ContentType,
                        "cache_control": CacheControl,
                        "last_modified": datetime.now(timezone.utc),
                    }
                    return {"ETag": etag}

            def list_objects_v2(
                self, *, Bucket: str, Prefix: str = "", ContinuationToken: str | None = None
            ) -> dict[str, Any]:
                with parent.lock:
                    items = sorted(
                        (k, meta)
                        for (b, k), meta in parent.r2_objects.items()
                        if b == Bucket and k.startswith(Prefix)
                    )
                return {
                    "Contents": [
                        {
                            "Key": k,
                            "Size": len(meta["data"]),
                            "ETag": meta["etag"],
                            "LastModified": meta["last_modified"],
                        }
                        for k, meta in items
                    ],
                    "IsTruncated": False,
                }

            def delete_objects(self, *, Bucket: str, Delete: dict[str, Any]) -> dict[str, Any]:
                deleted = []
                with parent.lock:
                    for entry in Delete.get("Objects") or ():
                        k = entry["Key"]
                        parent.r2_objects.pop((Bucket, k), None)
                        deleted.append({"Key": k})
                return {"Deleted": deleted, "Errors": []}

        return R2ObjectStore(bucket=self.bucket, client_factory=_Client)


def _seed_sample_corpus(srv: _MockR2AndUpstreamServer, tmp_path: Path) -> Path:
    dockets = _pq_bytes(pa.table({"docket_id": ["EPA-1", "FDA-1"], "agency_code": ["EPA", "FDA"]}))
    docs = _pq_bytes(pa.table({"document_id": ["DOC-1"], "docket_id": ["EPA-1"]}))
    stats = _pq_bytes(
        pa.table({"agency_code": ["EPA", "FDA"], "docket_count": [1, 1], "comment_count": [2, 1]})
    )
    idx = _pq_bytes(pa.table({
        "agency_code": ["EPA", "FDA", "GHOST"],
        "docket_id": ["EPA-1", "FDA-1", "GHOST-1"],
        "year": [2026, 2026, 2026],
        "month": [12, 12, 12],
        "row_count": [2, 1, 1],
    }))
    comment_cols = [
        "comment_id", "docket_id", "first_name", "last_name", "organization",
        "category", "title", "comment", "document_type", "posted_date",
        "modify_date", "receive_date", "attachments_json", "text_content", "text_extraction_status",
    ]
    c_epa = _pq_bytes(pa.table({
        col: pa.array([f"e1-{col}", f"e2-{col}"], type=pa.string()) for col in comment_cols
    }))
    c_fda = _pq_bytes(pa.table({
        col: pa.array([f"f1-{col}"], type=pa.string()) for col in comment_cols
    }))

    srv.upstream_files["dockets.parquet"] = (dockets, '"dockets-etag-1"')
    srv.upstream_files["documents.parquet"] = (docs, '"docs-etag-1"')
    srv.upstream_files["agency_stats.parquet"] = (stats, '"stats-etag-1"')
    srv.upstream_files["comments_index.parquet"] = (idx, '"idx-etag-1"')
    srv.upstream_files["comments/agency/agency_code=EPA/part-0.parquet"] = (c_epa, '"epa-etag-1"')
    srv.upstream_files["comments/agency/agency_code=FDA/part-0.parquet"] = (c_fda, '"fda-etag-1"')
    # Note: cfr_sections is intentionally absent (404) & GHOST partition is absent (404)!

    desc_path = tmp_path / "descriptions.yaml"
    desc_path.write_text(
        """tables:
  dockets:
    summary: "Dockets table."
    columns:
      docket_id: "Docket ID."
      agency_code: "Agency."
  documents:
    summary: "Documents table."
    columns:
      document_id: "Doc ID."
      docket_id: "Docket ID."
  agency_stats:
    summary: "Agency stats."
    columns:
      agency_code: "Agency."
      docket_count: "Dockets."
      comment_count: "Comments."
  comments_index:
    summary: "Comments index."
    columns:
      agency_code: "Agency."
      docket_id: "Docket."
      year: "Year."
      month: "Month."
      row_count: "Row count."
  comments:
    summary: "Public comments."
    columns:
      comment_id: "Comment ID."
      agency_code: "Partition agency code."
""",
        encoding="utf-8",
    )
    return desc_path


def _mount_published_catalog(
    srv: _MockR2AndUpstreamServer, mount_dir: Path
) -> tuple[Path, str]:
    mount_dir.mkdir(parents=True, exist_ok=True)
    ptr_raw = srv.r2_objects[(srv.bucket, "ddk-catalogs/civictechdc-spicy-regs/current.json")]["data"]
    ptr = json.loads(ptr_raw)
    man_key = ptr["release_manifest"]["remote_key"]
    manifest = json.loads(srv.r2_objects[(srv.bucket, man_key)]["data"])
    for art in manifest["catalog_artifacts"]:
        if art["name"].startswith("iceberg/"):
            continue
        out = mount_dir / art["name"]
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(srv.r2_objects[(srv.bucket, art["remote_key"])]["data"])
    lock_art = next(a for a in manifest["catalog_artifacts"] if a["name"] == "catalog.lock.json")
    return mount_dir, str(lock_art["sha256"])


def test_bridge_e2e_zero_copy_live_external_default(tmp_path: Path) -> None:
    tables_arg = "dockets,documents,agency_stats,comments_index,comments,cfr_sections"
    with _MockR2AndUpstreamServer() as srv:
        desc_path = _seed_sample_corpus(srv, tmp_path)
        store = srv.make_store()

        # 1. Credential-free default --dry-run (live_external zero-copy)
        cli_out = tmp_path / "dryrun_live_cli.json"
        proc = subprocess.run(
            [
                sys.executable, "-m", "spicy_regs_ddk_bridge.cli",
                "--dry-run",
                "--tables", tables_arg,
                "--upstream-base-url", srv.upstream_base_url,
                "--descriptions-path", str(desc_path),
                "--allow-insecure-http",
                "--output", str(cli_out),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"STDERR:\n{proc.stderr}\nSTDOUT:\n{proc.stdout}"
        dry_doc = json.loads(cli_out.read_text(encoding="utf-8"))
        assert dry_doc["action"] == "dry-run"
        assert dry_doc["status"] == "ok"
        assert dry_doc["source_mode"] == "live_external"
        assert dry_doc["mirror_snapshots"] is False
        assert dry_doc["digest_mode"] == "live-external-zero-copy"
        assert dry_doc["relationship_count"] == 6
        assert dry_doc["tables"]["comments"]["partitions"] == 2
        assert dry_doc["tables"]["comments"]["rows"] == 3
        assert any("cfr_sections" in w for w in dry_doc["warnings"])
        assert any("GHOST" in w for w in dry_doc["warnings"])
        assert srv.r2_objects == {}
        assert [p for p in srv.upstream_full_gets if p.endswith(".parquet")] == []

        # 2. Default --publish writes ONLY DDK + Iceberg JSON (0 Parquet files, 0 full GETs)
        srv.upstream_full_gets.clear()
        pub1 = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            allow_insecure_http=True,
            store=store,
        )
        assert pub1["status"] == "committed"
        assert pub1["relationship_count"] == 6
        assert pub1["source_mode"] == "live_external"
        assert pub1["mirror_snapshots"] is False
        assert pub1["snapshots_total"] == 0
        assert pub1["snapshots_uploaded"] == 0
        assert pub1["parquet_bytes_mirrored"] == 0
        assert [p for p in srv.upstream_full_gets if p.endswith(".parquet")] == []
        assert not any(k.endswith(".parquet") for _, k in srv.r2_objects)
        assert ("e2e-bkt", "ddk-catalogs/civictechdc-spicy-regs/snapshot-state.json") not in srv.r2_objects
        assert ("e2e-bkt", "ddk-catalogs/civictechdc-spicy-regs/current.json") in srv.r2_objects

        # 3. Unchanged second --publish returns already_published with identical release_id
        pub2 = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            allow_insecure_http=True,
            store=store,
        )
        assert pub2["status"] == "already_published"
        assert pub2["release_id"] == pub1["release_id"]

        # 4. --verify-live succeeds anonymously against live_external catalog & upstream members
        live_ver = run_verify_live(
            public_base_url=srv.r2_public_url,
            allow_insecure_http=True,
        )
        assert live_ver["status"] == "verified"
        assert live_ver["source_modes"] == ["live_external"]
        assert live_ver["verified_members_count"] == 6

        # 5. Mutate upstream dockets + FDA comments IN PLACE WITHOUT republishing catalog!
        srv.upstream_files["dockets.parquet"] = (
            _pq_bytes(
                pa.table({"docket_id": ["EPA-1", "FDA-1", "DOE-1"], "agency_code": ["EPA", "FDA", "DOE"]})
            ),
            '"dockets-etag-2"',
        )
        comment_cols = [
            "comment_id", "docket_id", "first_name", "last_name", "organization",
            "category", "title", "comment", "document_type", "posted_date",
            "modify_date", "receive_date", "attachments_json", "text_content", "text_extraction_status",
        ]
        srv.upstream_files["comments/agency/agency_code=FDA/part-0.parquet"] = (
            _pq_bytes(
                pa.table(
                    {col: pa.array([f"f1-{col}", f"f2-{col}"], type=pa.string()) for col in comment_cols}
                )
            ),
            '"fda-etag-2"',
        )

        # --verify-live and serve_catalog_read automatically reflect updated upstream rows!
        live_ver2 = run_verify_live(
            public_base_url=srv.r2_public_url,
            allow_insecure_http=True,
        )
        assert live_ver2["status"] == "verified"
        assert live_ver2["release_id"] == pub1["release_id"]

        cat_dir, lock_sha = _mount_published_catalog(srv, tmp_path / "mounted_cat")
        catalog_doc = json.loads((cat_dir / "catalog.ddk.json").read_text(encoding="utf-8"))
        assert [p["name"] for p in catalog_doc["products"]] == ["SpicyRegs"]
        ds_by_alias = {ds["alias"]: ds for ds in catalog_doc["datasets"]}
        versions = {version["id"]: version["dataset"] for version in catalog_doc["versions"]}
        for rep in catalog_doc["representations"]:
            table = versions[rep["version"]].replace("-", "_")
            observed = dry_doc["tables"][table]
            assert (rep["rowCount"], rep["byteSize"]) == (observed["rows"], observed["byte_size"])
        assert ds_by_alias["comments"]["rowMeaning"] == "One public comment submitted to Regulations.gov."
        index_key = next(i for i in catalog_doc["identities"] if i["dataset"] == "comments-index")
        assert [field["path"][0]["field"] for field in index_key["fields"]] == [
            "agency_code", "docket_id", "year", "month",
        ]
        assert ds_by_alias["dockets"]["role"] == "source_record"
        assert ds_by_alias["dockets"]["origin"] == "publisher"
        assert ds_by_alias["dockets"]["tags"] == ["layer:source"]
        assert ds_by_alias["comments"]["tags"] == ["layer:source"]
        assert ds_by_alias["agency-stats"]["role"] == "application"
        assert ds_by_alias["agency-stats"]["origin"] == "rule"
        assert ds_by_alias["agency-stats"]["tags"] == ["layer:answers"]
        assert ds_by_alias["comments-index"]["role"] == "application"
        assert ds_by_alias["comments-index"]["origin"] == "rule"
        assert ds_by_alias["comments-index"]["tags"] == ["layer:answers"]
        assert validate_document(catalog_doc, "catalog") == []
        assert len(catalog_doc["relationships"]) == 6
        assert {c["concept"] for c in catalog_doc["concepts"]} == {
            "urn:ddk:regulatory:concept:agency-code",
            "urn:ddk:regulatory:concept:docket-id",
            "urn:ddk:regulatory:concept:organization-name",
        }

        read_dockets = serve_catalog_read(
            cat_dir,
            expected_lock_sha256=lock_sha,
            dataset="dockets",
            allow_insecure_http=True,
        )
        assert [r["docket_id"] for r in read_dockets["rows"]] == ["EPA-1", "FDA-1", "DOE-1"]

        read_comments = serve_catalog_read(
            cat_dir,
            expected_lock_sha256=lock_sha,
            dataset="comments",
            allow_insecure_http=True,
        )
        assert [r["comment_id"] for r in read_comments["rows"]] == [
            "e1-comment_id",
            "e2-comment_id",
            "f1-comment_id",
            "f2-comment_id",
        ]
        assert [r["agency_code"] for r in read_comments["rows"]] == ["EPA", "EPA", "FDA", "FDA"]

        epa_comments = serve_catalog_read(
            cat_dir,
            expected_lock_sha256=lock_sha,
            dataset="comments",
            filters=[{"column": "agency_code", "op": "eq", "value": "EPA"}],
            allow_insecure_http=True,
        )
        # DDK checks both physical schemas before skipping the FDA row groups.
        assert epa_comments["telemetry"]["rowGroupsScanned"] == 1
        assert [r["comment_id"] for r in epa_comments["rows"]] == [
            "e1-comment_id",
            "e2-comment_id",
        ]
        assert all(r["agency_code"] == "EPA" for r in epa_comments["rows"])


def test_bridge_e2e_opt_in_mirror_snapshots_pinned(tmp_path: Path) -> None:
    tables_arg = "dockets,documents,agency_stats,comments_index,comments,cfr_sections"
    with _MockR2AndUpstreamServer() as srv:
        desc_path = _seed_sample_corpus(srv, tmp_path)
        store = srv.make_store()

        # 1. Credential-free --dry-run with --mirror-snapshots
        cli_out = tmp_path / "dryrun_pinned_cli.json"
        proc = subprocess.run(
            [
                sys.executable, "-m", "spicy_regs_ddk_bridge.cli",
                "--dry-run",
                "--mirror-snapshots",
                "--tables", tables_arg,
                "--upstream-base-url", srv.upstream_base_url,
                "--descriptions-path", str(desc_path),
                "--allow-insecure-http",
                "--output", str(cli_out),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"STDERR:\n{proc.stderr}\nSTDOUT:\n{proc.stdout}"
        dry_doc = json.loads(cli_out.read_text(encoding="utf-8"))
        assert dry_doc["action"] == "dry-run"
        assert dry_doc["status"] == "ok"
        assert dry_doc["source_mode"] == "pinned"
        assert dry_doc["mirror_snapshots"] is True
        assert dry_doc["tables"]["comments"]["partitions"] == 2
        assert dry_doc["tables"]["comments"]["rows"] == 3
        assert any("cfr_sections" in w for w in dry_doc["warnings"])
        assert any("GHOST" in w for w in dry_doc["warnings"])
        assert srv.r2_objects == {}
        assert [p for p in srv.upstream_full_gets if p.endswith(".parquet")] == []

        # 2. Programmatic dry-run matches deterministic release_id
        dry_prog = run_dry_run(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
        )
        assert dry_prog["release_id"] == dry_doc["release_id"]

        # 3. Initial --publish --mirror-snapshots to R2
        srv.upstream_full_gets.clear()
        pub1 = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub1["action"] == "publish"
        assert pub1["status"] == "committed"
        assert pub1["source_mode"] == "pinned"
        assert pub1["mirror_snapshots"] is True
        assert pub1["snapshots_total"] == 6  # 4 flat + 2 comment partitions
        assert pub1["snapshots_uploaded"] == 6
        assert pub1["snapshots_reused"] == 0
        assert len(srv.upstream_full_gets) == 6
        assert ("e2e-bkt", "ddk-catalogs/civictechdc-spicy-regs/current.json") in srv.r2_objects
        assert ("e2e-bkt", "ddk-catalogs/civictechdc-spicy-regs/snapshot-state.json") in srv.r2_objects

        # 4. Unchanged second --publish reuses ALL 6 snapshots with ZERO upstream downloads
        srv.upstream_full_gets.clear()
        srv.r2_full_gets.clear()
        pub2 = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub2["status"] == "already_published"
        assert pub2["release_id"] == pub1["release_id"]
        assert pub2["snapshots_reused"] == 6
        assert pub2["snapshots_uploaded"] == 0
        assert srv.upstream_full_gets == []
        assert [p for p in srv.r2_full_gets if p.endswith(".parquet")] == []

        # 5. Update ONLY dockets.parquet -> third --publish downloads ONLY dockets and advances CAS pointer
        srv.upstream_full_gets.clear()
        srv.upstream_files["dockets.parquet"] = (
            _pq_bytes(
                pa.table({"docket_id": ["EPA-1", "FDA-1", "DOE-1"], "agency_code": ["EPA", "FDA", "DOE"]})
            ),
            '"dockets-etag-2"',
        )
        pub3 = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub3["status"] == "committed"
        assert pub3["release_id"] != pub1["release_id"]
        assert srv.upstream_full_gets == ["dockets.parquet"]
        assert pub3["snapshots_uploaded"] == 1
        assert pub3["snapshots_reused"] == 5
        assert pub3["tables"]["dockets"]["rows"] == 3

        # 6. --verify-live verifies current.json, release.manifest.json, lock, catalog, and members
        srv.r2_full_gets.clear()
        live_ver = run_verify_live(
            public_base_url=srv.r2_public_url,
            allow_insecure_http=True,
        )
        assert live_ver["status"] == "verified"
        assert live_ver["source_modes"] == ["pinned"]
        assert live_ver["release_id"] == pub3["release_id"]
        assert live_ver["tables_count"] == 5
        assert live_ver["verified_members_count"] == 6
        assert [p for p in srv.r2_full_gets if p.endswith(".parquet")] == []


def test_pinned_register_links_survive_replay(tmp_path: Path) -> None:
    # 00-111 appeared twice. The references are synthetic, including a repeated docket.
    rule = {"document_number": "00-111", "publication_date": "2000-01-14"}
    notice = {**rule, "publication_date": "2000-01-18"}
    tables = {
        "federal_register": [
            dict(rule, document_type="Rule", title="First"),
            dict(notice, document_type="Notice", title="Second"),
        ],
        "fr_docket_links": [dict(row, docket_id="A") for row in (rule, rule, notice)],
        "state_program_approvals": [dict(row, jurisdiction="MD") for row in (rule, notice)],
    }
    descriptions = tmp_path / "descriptions.yaml"
    descriptions.write_text("tables: {}")
    with _MockR2AndUpstreamServer() as srv:
        for table, rows in tables.items():
            data = _pq_bytes(pa.Table.from_pylist(rows))
            srv.upstream_files[table + ".parquet"] = (data, f'"{sha256(data).hexdigest()}"')
        store = srv.make_store()
        for attempt in ("first", "repeat"):
            srv.upstream_full_gets.clear()
            result = run_publish(
                tables=",".join(tables),
                descriptions_path=descriptions,
                upstream_base_url=srv.upstream_base_url,
                public_base_url=srv.r2_public_url,
                mirror_snapshots=True,
                allow_insecure_http=True,
                store=store,
            )
            if attempt == "repeat":
                assert result["status"] == "already_published"
                assert srv.upstream_full_gets == []
            mounted, lock = _mount_published_catalog(srv, tmp_path / attempt)
            targets = {row["publication_date"]: row for row in tables["federal_register"]}
            for name in ("fr_docket_links", "state_program_approvals"):
                alias = name.replace("_", "-")
                selected = serve_catalog_read(
                    mounted, expected_lock_sha256=lock, dataset=alias, allow_insecure_http=True,
                )
                assert selected["rows"] == tables[name]
                for row in selected["rows"]:
                    match = follow_catalog_relationship(
                        mounted,
                        expected_lock_sha256=lock,
                        relationship_id=f"urn:civictechdc:spicy-regs:relationship:{alias}-federal-register",
                        source_row=row,
                        allow_insecure_http=True,
                    )
                    assert match["status"] == "ok"
                    assert match["rows"] == [targets[row["publication_date"]]]


_PREFIX = "ddk-catalogs/oira-canary"
_POINTER = f"{_PREFIX}/current.json"
_STATE = f"{_PREFIX}/snapshot-state.json"
_SOURCE = "oira_meetings.parquet"


def _meetings(value: int) -> bytes:
    buf = io.BytesIO()
    table = pa.table({
        "rin": ["A", "B", "C"],
        "meeting_date": ["1"] * 3,
        "requestor_organization": ["Foo"] * 3,
        "requestor_name": ["One"] * 3,
        "value": [1, value, 9],
    })
    pq.write_table(table, buf, compression="NONE", use_dictionary=False)
    return buf.getvalue()


@pytest.fixture
def mirror(tmp_path: Path):
    descriptions = tmp_path / "descriptions.yaml"
    descriptions.write_text("tables: {}")
    with _MockR2AndUpstreamServer() as srv:
        srv.upstream_files[_SOURCE] = (_meetings(2), '"A"')
        store = srv.make_store()

        def publish():
            return run_publish(
                tables="oira_meetings",
                mirror_snapshots=True,
                owned_prefix=_PREFIX,
                pointer_key=_POINTER,
                descriptions_path=descriptions,
                upstream_base_url=srv.upstream_base_url,
                public_base_url=srv.r2_public_url,
                allow_insecure_http=True,
                store=store,
            )

        yield srv, store, publish


@pytest.mark.parametrize("when", ["verification", "range", "staging", "public", "public_get"])
def test_snapshot_swap_refuses_pointer_and_state(mirror, monkeypatch: pytest.MonkeyPatch, when: str):
    srv, store, publish = mirror
    if when == "staging":
        srv.upstream_files[_SOURCE] = (_meetings(3), '"prior"')
        publish()
        srv.upstream_files[_SOURCE] = (_meetings(2), '"A"')
    before = {key: srv.r2_objects.get((srv.bucket, key)) for key in (_POINTER, _STATE)}
    first, second = srv.upstream_files[_SOURCE][0], _meetings(7)
    tail = int.from_bytes(first[-8:-4], "little") + 8
    assert first != second and len(first) == len(second) and first[-tail:] == second[-tail:]
    snapshot = f"{_PREFIX}/snapshots/oira_meetings/{sha256(first).hexdigest()}.parquet"
    put = store.put_bytes
    read = store.read_object

    def swap():
        put(snapshot, second, content_type="application/vnd.apache.parquet")

    def after_read(key, **kwargs):
        if when == "range" and key == snapshot and kwargs.get("byte_range"):
            assert kwargs["if_match"] == store.head_object(key)["etag"]
            swap()
        body = read(key, **kwargs)
        if when == "verification" and key == snapshot and kwargs["stream"]:
            close = body.close

            def swap_after_close():
                close()
                swap()

            body.close = swap_after_close
        return body

    def after_staging(key, data, **kwargs):
        result = put(key, data, **kwargs)
        if key.endswith("release.manifest.json"):
            swap()
        return result

    conditional_ranges = []

    def stale_public(request, path):
        if path == f"/r2/{snapshot}" and (when == "public" or request.command == "GET"):
            if match := request.headers.get("If-Match"):
                conditional_ranges.append((match, request.headers.get("Range")))
            return second, '"stale"', "application/vnd.apache.parquet"
        return lookup(request, path)

    if when == "staging":
        monkeypatch.setattr(store, "put_bytes", after_staging)
    elif when in {"public", "public_get"}:
        handler = srv._srv.RequestHandlerClass
        lookup = handler._lookup
        monkeypatch.setattr(handler, "_lookup", stale_public)
    else:
        monkeypatch.setattr(store, "read_object", after_read)
    with pytest.raises(CatalogError, match="ETag"):
        publish()
    assert store.get_bytes(snapshot) == (first if when in {"public", "public_get"} else second)
    if when == "public_get":
        expected = f"bytes={len(first) - 8}-{len(first) - 1}"
        assert conditional_ranges == [(store.head_object(snapshot)["etag"], expected)]
    for key, original in before.items():
        assert srv.r2_objects.get((srv.bucket, key)) == original


@pytest.mark.parametrize("change", ["legacy", "digest", "source_tag", "snapshot_tag"])
def test_already_published_repairs_state_once(mirror, monkeypatch: pytest.MonkeyPatch, change: str):
    srv, store, publish = mirror
    original = publish()
    state = json.loads(store.get_bytes(_STATE))
    entry = state["objects"][_SOURCE]
    snapshot = entry["snapshot_key"]
    state["releases"].insert(0, {"release_id": "previous", "snapshot_keys": ["keep"]})
    if change == "legacy":
        del entry["snapshot_etag"], entry["verified_entry_sha256"]
    elif change == "digest":
        entry["sha256"] = "0" * 64
    elif change == "source_tag":
        srv.upstream_files[_SOURCE] = (srv.upstream_files[_SOURCE][0], '"B"')
    else:
        srv.r2_objects[srv.bucket, snapshot]["etag"] = '"new-destination-tag"'
    prior = store.put_bytes(_STATE, json.dumps(state).encode())["etag"]
    writes = []
    put = store.put_object

    def track(key, *args, **kwargs):
        writes.append((key, kwargs.get("if_match")))
        return put(key, *args, **kwargs)

    monkeypatch.setattr(store, "put_object", track)
    repaired = publish()
    assert repaired["status"] == "already_published" and repaired["release_id"] == original["release_id"]
    assert writes == [(_STATE, prior)]
    saved = json.loads(store.get_bytes(_STATE))
    assert saved["releases"] == state["releases"]
    current = saved["objects"][_SOURCE]
    assert current["snapshot_etag"] == store.head_object(snapshot)["etag"]
    assert current["etag"] == srv.upstream_files[_SOURCE][1]
    assert current["sha256"] == sha256(srv.upstream_files[_SOURCE][0]).hexdigest()
    assert current["verified_entry_sha256"]
    srv.upstream_full_gets.clear()
    writes.clear()
    assert publish()["snapshots_reused"] == 1
    assert not srv.upstream_full_gets and not writes


def test_already_published_repair_respects_competing_state(mirror, monkeypatch: pytest.MonkeyPatch):
    srv, store, publish = mirror
    publish()
    pointer = store.get_bytes(_POINTER)
    state = json.loads(store.get_bytes(_STATE))
    del state["objects"][_SOURCE]["verified_entry_sha256"]
    store.put_bytes(_STATE, json.dumps(state).encode())
    winner = json.dumps({**state, "updated_at": "newer"}).encode()
    put = store.put_bytes

    def race(key, data, **kwargs):
        if key == _STATE:
            put(_STATE, winner)
        return put(key, data, **kwargs)

    monkeypatch.setattr(store, "put_bytes", race)
    with pytest.raises(CatalogError) as exc:
        publish()
    assert exc.value.code == "CATALOG-REMOTE-CONFLICT"
    assert store.get_bytes(_STATE) == winner
    assert store.get_bytes(_POINTER) == pointer


@pytest.mark.parametrize("pause", ["first_sync", "update_sync", "cleanup"])
def test_stale_writer_preserves_newer_release(mirror, monkeypatch: pytest.MonkeyPatch, pause: str):
    srv, store, publish = mirror
    if pause != "first_sync":
        publish()
    newest = _meetings(7)
    key = f"{_PREFIX}/snapshots/oira_meetings/{sha256(newest).hexdigest()}.parquet"
    winner = {}

    def publish_newer():
        srv.upstream_files[_SOURCE] = (newest, '"newest"')
        receipt = publish()
        assert receipt["status"] == "committed"
        winner[_POINTER] = store.get_bytes(_POINTER)
        winner[_STATE] = store.get_bytes(_STATE)
        assert json.loads(winner[_POINTER])["release_id"] == receipt["release_id"]
        assert json.loads(winner[_STATE])["objects"][_SOURCE]["snapshot_key"] == key

    if pause == "cleanup":
        # An old, untracked object becomes live after the first writer lists it for removal.
        store.put_bytes(key, newest, content_type="application/vnd.apache.parquet")
        srv.r2_objects[srv.bucket, key]["last_modified"] = datetime.now(timezone.utc) - timedelta(days=2)
        list_objects = store.list_objects

        def after_list(prefix):
            objects = list_objects(prefix)
            monkeypatch.setattr(store, "list_objects", list_objects)
            publish_newer()
            return objects

        monkeypatch.setattr(store, "list_objects", after_list)
    else:
        srv.upstream_files[_SOURCE] = (_meetings(3), '"older"')
        sync = cli.sync_snapshots

        def after_sync(*args, **kwargs):
            result = sync(*args, **kwargs)
            monkeypatch.setattr(cli, "sync_snapshots", sync)
            publish_newer()
            return result

        monkeypatch.setattr(cli, "sync_snapshots", after_sync)

    with pytest.raises(CatalogError) as conflict:
        publish()
    assert conflict.value.code == "CATALOG-REMOTE-CONFLICT"
    assert store.get_bytes(_POINTER) == winner[_POINTER]
    assert store.get_bytes(_STATE) == winner[_STATE]
    assert store.get_bytes(key) == newest
