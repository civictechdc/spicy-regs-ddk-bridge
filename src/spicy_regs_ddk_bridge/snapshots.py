"""ETag-incremental Parquet snapshot syncing and retention pruning in R2."""

from __future__ import annotations

import json
import tempfile
import urllib.request
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import md5, sha256
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from blake3 import blake3
from ddk.catalog_access import CatalogError
from ddk.catalog_query import compute_parquet_footer_sha256
from ddk.publication import PARQUET_CONTENT_TYPE

from .upstream import (
    USER_AGENT,
    HttpRangeParquetReader,
    UpstreamProbe,
    _urlopen_with_retry,
    require_strong_etag,
    response_etag,
)

SNAPSHOT_STATE_SCHEMA_VERSION = "spicy-regs-ddk-snapshot-state-v1"
_STREAM_CHUNK_BYTES = 1 << 20  # 1 MiB streaming buffer


@dataclass(frozen=True)
class SyncedSnapshot:
    """One upstream Parquet table/partition pinned to an immutable content-addressed snapshot key."""

    probe: UpstreamProbe
    snapshot_key: str
    snapshot_etag: str
    sha256: str
    blake3: str
    md5: str
    footer_sha256: str
    rows: int
    size: int
    etag: str | None
    updated_at: str
    reused: bool
    copy_mode: str  # "reused" or "stream-upload"


class SnapshotPublicationStore:
    """Bind DDK's storage reads and pointer write to the snapshots verified by this run."""

    def __init__(
        self, store: Any, snapshots: Sequence[SyncedSnapshot], *,
        pointer_key: str, public_urls: Mapping[str, str], max_workers: int,
        allow_insecure_http: bool, user_agent: str,
    ) -> None:
        self._store = store
        self._snapshots = {s.snapshot_key: s for s in snapshots}
        self._pointer_key = pointer_key
        self._public_urls = public_urls
        self._allow_insecure_http = allow_insecure_http
        self._user_agent = user_agent
        self.thread_safe = getattr(store, "thread_safe", False)
        self._workers = max_workers if self.thread_safe else 1

    def _check_head(self, key: str, head: Mapping[str, Any]) -> None:
        item = self._snapshots[key]
        require_strong_etag(head.get("etag"), key, item.snapshot_etag)
        if head.get("size") != item.size:
            raise CatalogError("CATALOG-REMOTE-INTEGRITY", f"Snapshot size mismatch for {key!r}")

    def head_object(self, key: str) -> Mapping[str, Any]:
        head = self._store.head_object(key)
        if key in self._snapshots:
            self._check_head(key, head)
        return head

    def get_bytes(self, key: str, *, if_match: str | None = None, **kwargs: Any) -> bytes:
        if item := self._snapshots.get(key):
            if_match = require_strong_etag(item.snapshot_etag, key, if_match)
        return self._store.get_bytes(key, if_match=if_match, **kwargs)

    def check_versions(self) -> None:
        """Recheck public and origin tags after DDK's public schema reads."""
        def check(key: str) -> None:
            # A cached GET can disagree with a fresh HEAD. Check both against
            # the stored version using just the eight-byte Parquet trailer.
            with HttpRangeParquetReader(
                self._public_urls[key], etag=self._snapshots[key].snapshot_etag,
                tail_preload_bytes=8, max_bytes_fetched=8,
                allow_insecure_http=self._allow_insecure_http, user_agent=self._user_agent,
            ) as reader:
                self._check_head(key, {"size": reader.size, "etag": reader.etag})
            self.head_object(key)

        with ThreadPoolExecutor(max_workers=self._workers) as pool:
            list(pool.map(check, self._snapshots))

    def put_bytes(self, key: str, data: bytes, **kwargs: Any) -> dict[str, Any]:
        if key == self._pointer_key:
            # DDK writes the pointer after staging. Its CAS applies only to the
            # pointer, so snapshot keys must stay immutable across writers.
            self.check_versions()
        return self._store.put_bytes(key, data, **kwargs)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def snapshot_key_for_probe(snapshot_prefix: str, probe: UpstreamProbe, sha256_hex: str) -> str:
    """Build deterministic content-addressed snapshot key under `snapshots/`."""
    prefix = snapshot_prefix.strip("/")
    if probe.partition_values:
        parts = [f"{k}={v}" for k, v in sorted(probe.partition_values.items())]
        return f"{prefix}/{probe.table_name}/{'/'.join(parts)}/{sha256_hex}.parquet"
    return f"{prefix}/{probe.table_name}/{sha256_hex}.parquet"


def empty_snapshot_state() -> dict[str, Any]:
    return {
        "schema_version": SNAPSHOT_STATE_SCHEMA_VERSION,
        "updated_at": _utc_now_iso(),
        "objects": {},
        "releases": [],
    }


def load_snapshot_state(store: Any, state_key: str) -> tuple[dict[str, Any], str | None]:
    """Read `snapshot-state.json` from R2 (returning empty state + None ETag when absent)."""
    try:
        head = store.head_object(state_key)
        etag = require_strong_etag(head.get("etag"), state_key)
        raw = store.get_bytes(state_key, if_match=etag)
    except CatalogError as exc:
        if exc.code == "CATALOG-OBJECT-MISSING":
            return empty_snapshot_state(), None
        raise
    doc = json.loads(raw.decode("utf-8"))
    if not isinstance(doc, dict):
        raise CatalogError("CATALOG-PUBLICATION", f"Invalid snapshot-state.json at {state_key!r}")
    doc.setdefault("schema_version", SNAPSHOT_STATE_SCHEMA_VERSION)
    doc.setdefault("objects", {})
    doc.setdefault("releases", [])
    return doc, etag


def save_snapshot_state(
    store: Any,
    state_key: str,
    state: Mapping[str, Any],
    *,
    prior_etag: str | None = None,
) -> dict[str, Any]:
    """Persist `snapshot-state.json` to R2 with CAS protection when prior_etag is known."""
    payload = dict(state)
    payload["schema_version"] = SNAPSHOT_STATE_SCHEMA_VERSION
    payload["updated_at"] = _utc_now_iso()
    raw = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    if prior_etag is not None:
        return store.put_bytes(
            state_key,
            raw,
            content_type="application/json",
            if_match=prior_etag,
        )
    return store.put_bytes(
        state_key,
        raw,
        content_type="application/json",
        if_none_match=True,
    )


def _stream_to_tempfile(reader: Any, tmp_path: Path) -> tuple[str, str, str, int]:
    """Compute the publication digests from the same bytes that may be uploaded."""
    h_sha = sha256()
    h_b3 = blake3()
    h_md5 = md5()
    total = 0
    with tmp_path.open("wb") as out:
        while chunk := reader.read(_STREAM_CHUNK_BYTES):
            out.write(chunk)
            h_sha.update(chunk)
            h_b3.update(chunk)
            h_md5.update(chunk)
            total += len(chunk)
    return h_sha.hexdigest(), h_b3.hexdigest(), h_md5.hexdigest(), total


def _stream_http_to_tempfile(
    probe: UpstreamProbe, tmp_path: Path, *, user_agent: str, timeout: float
) -> tuple[str, str, str, int]:
    etag = require_strong_etag(probe.etag, probe.url)

    def _make_req() -> urllib.request.Request:
        return urllib.request.Request(
            probe.url,
            method="GET",
            headers={
                "If-Match": etag,
                "User-Agent": user_agent,
                "Accept-Encoding": "identity",
                "Connection": "close",
            },
        )

    with _urlopen_with_retry(_make_req, timeout=timeout, retries=3) as resp:
        response_etag(resp.headers, probe.url, etag)
        if resp.status != 200 or "Content-Range" in resp.headers:
            raise CatalogError("CATALOG-REMOTE-INCOMPLETE", f"Expected a full file for {probe.url}")
        return _stream_to_tempfile(resp, tmp_path)


def _head_if_present(store: Any, key: str) -> Mapping[str, Any] | None:
    try:
        return store.head_object(key)
    except CatalogError as exc:
        if exc.code == "CATALOG-OBJECT-MISSING":
            return None
        raise


def _verify_snapshot(store: Any, key: str, head: Mapping[str, Any], size: int, digest: str) -> str:
    """Verify stored bytes under their own ETag. A multipart ETag is not a checksum."""
    if head.get("size") != size:
        raise CatalogError("CATALOG-REMOTE-INTEGRITY", f"Snapshot size mismatch for {key!r}")
    etag = require_strong_etag(head.get("etag"), key)
    with closing(store.read_object(key, if_match=etag, stream=True)) as body:
        stored = sha256()
        while chunk := body.read(_STREAM_CHUNK_BYTES):
            stored.update(chunk)
    if stored.hexdigest() != digest:
        raise CatalogError("CATALOG-REMOTE-INTEGRITY", f"Snapshot SHA-256 mismatch for {key!r}")
    return etag


def _source_identity(probe: UpstreamProbe) -> dict[str, Any]:
    return {
        "table_name": probe.table_name,
        "upstream_key": probe.upstream_key,
        "upstream_url": probe.url,
        "partition_values": dict(probe.partition_values),
        "etag": probe.etag,
        "size": probe.size,
        "footer_sha256": probe.footer_sha256,
        "rows": probe.rows,
    }


def _entry_checksum(entry: Mapping[str, Any]) -> str:
    # Reject damaged and legacy cache entries, including stale secondary digests.
    fields = {k: v for k, v in entry.items() if k != "verified_entry_sha256"}
    return sha256(json.dumps(fields, sort_keys=True).encode()).hexdigest()


def _store_snapshot(store: Any, key: str, path: Path) -> tuple[str, Mapping[str, Any]]:
    existing = _head_if_present(store, key)
    if existing is not None:
        return "reused", existing

    try:
        # R2 CopyObject needs a provider-specific destination condition. Upload the
        # bytes we hashed, even for same-bucket sources, using a create-only PUT.
        store.put_file(
            key, path, if_none_match=True,
            content_type=PARQUET_CONTENT_TYPE,
            cache_control="public, max-age=31536000, immutable",
        )
    except CatalogError as exc:
        if exc.code != "CATALOG-REMOTE-CONFLICT":
            raise
        # Verify the winner using the same digest check as a successful upload.
        winner = _head_if_present(store, key)
        if winner is None:
            raise
        return "reused", winner
    return "stream-upload", store.head_object(key)


def _sync_one_probe(
    probe: UpstreamProbe,
    *,
    store: Any,
    snapshot_prefix: str,
    prior_entry: Mapping[str, Any] | None,
    same_bucket_copy: bool,
    user_agent: str,
    timeout: float,
) -> SyncedSnapshot:
    etag = require_strong_etag(probe.etag, probe.url)
    if (
        isinstance(prior_entry, Mapping)
        and prior_entry.get("verified_entry_sha256") == _entry_checksum(prior_entry)
        and all(prior_entry.get(k) == v for k, v in _source_identity(probe).items())
        and prior_entry.get("snapshot_key") == snapshot_key_for_probe(
            snapshot_prefix, probe, prior_entry["sha256"]
        )
    ):
        key = prior_entry["snapshot_key"]
        head = _head_if_present(store, key)
        if head is not None:
            snapshot_etag = require_strong_etag(head.get("etag"), key)
            if head.get("size") != probe.size or snapshot_etag != prior_entry.get("snapshot_etag"):
                _verify_snapshot(store, key, head, probe.size, prior_entry["sha256"])
            return SyncedSnapshot(
                probe=probe,
                snapshot_key=key,
                snapshot_etag=snapshot_etag,
                sha256=prior_entry["sha256"],
                blake3=prior_entry["blake3"],
                md5=prior_entry["md5"],
                footer_sha256=probe.footer_sha256,
                rows=probe.rows,
                size=probe.size,
                etag=etag,
                updated_at=prior_entry["updated_at"],
                reused=True,
                copy_mode="reused",
            )

    with tempfile.TemporaryDirectory(prefix="spicy-ddk-sync-") as tmp_dir:
        tmp_path = Path(tmp_dir) / "part.parquet"
        src = _head_if_present(store, probe.upstream_key) if same_bucket_copy else None
        if src is not None:
            require_strong_etag(src.get("etag"), probe.upstream_key, etag)
            with closing(store.read_object(probe.upstream_key, stream=True, if_match=etag)) as body:
                sha_hex, b3_hex, md5_hex, byte_len = _stream_to_tempfile(body, tmp_path)
        else:
            sha_hex, b3_hex, md5_hex, byte_len = _stream_http_to_tempfile(
                probe, tmp_path, user_agent=user_agent, timeout=timeout
            )
        if byte_len != probe.size:
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Downloaded {probe.upstream_key!r} size {byte_len} disagrees with HEAD {probe.size}",
            )
        footer_sha = compute_parquet_footer_sha256(tmp_path, byte_len)
        rows = int(pq.ParquetFile(tmp_path).metadata.num_rows)
        if footer_sha != probe.footer_sha256 or rows != probe.rows:
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Downloaded {probe.upstream_key!r} metadata changed. Reinspect before retrying.",
            )
        dest_key = snapshot_key_for_probe(snapshot_prefix, probe, sha_hex)
        copy_mode, head = _store_snapshot(store, dest_key, tmp_path)
        snapshot_etag = _verify_snapshot(store, dest_key, head, byte_len, sha_hex)
        return SyncedSnapshot(
            probe=probe,
            snapshot_key=dest_key,
            snapshot_etag=snapshot_etag,
            sha256=sha_hex,
            blake3=b3_hex,
            md5=md5_hex,
            footer_sha256=footer_sha,
            rows=rows,
            size=byte_len,
            etag=etag,
            updated_at=probe.last_modified or _utc_now_iso(),
            reused=False,
            copy_mode=copy_mode,
        )


def sync_snapshots(
    probes: Sequence[UpstreamProbe],
    *,
    store: Any,
    state: Mapping[str, Any],
    snapshot_prefix: str,
    same_bucket_copy: bool = False,
    max_workers: int = 8,
    user_agent: str = USER_AGENT,
    timeout: float = 120.0,
) -> tuple[list[SyncedSnapshot], dict[str, Any]]:
    """Sync upstream Parquet objects incrementally by (upstream_key, ETag, size) to R2 keys."""
    if not probes:
        return [], json.loads(json.dumps(dict(state)))

    prior_objects = dict(state.get("objects") or {})
    workers = max(1, min(max_workers, len(probes)))
    results_by_key: dict[str, SyncedSnapshot] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {
            pool.submit(
                _sync_one_probe,
                probe,
                store=store,
                snapshot_prefix=snapshot_prefix,
                prior_entry=prior_objects.get(probe.upstream_key),
                same_bucket_copy=same_bucket_copy,
                user_agent=user_agent,
                timeout=timeout,
            ): probe
            for probe in probes
        }
        for fut in as_completed(futs):
            synced = fut.result()
            results_by_key[synced.probe.upstream_key] = synced

    ordered = [results_by_key[p.upstream_key] for p in probes]
    next_objects = dict(prior_objects)
    for item in ordered:
        entry = {
            **_source_identity(item.probe),
            "sha256": item.sha256,
            "blake3": item.blake3,
            "md5": item.md5,
            "snapshot_key": item.snapshot_key,
            "snapshot_etag": item.snapshot_etag,
            "updated_at": item.updated_at,
        }
        entry["verified_entry_sha256"] = _entry_checksum(entry)
        next_objects[item.probe.upstream_key] = entry

    next_state = {
        "schema_version": SNAPSHOT_STATE_SCHEMA_VERSION,
        "updated_at": _utc_now_iso(),
        "objects": next_objects,
        "releases": list(state.get("releases") or []),
    }
    return ordered, next_state


def record_release_in_state(
    state: Mapping[str, Any],
    *,
    release_id: str,
    snapshot_keys: Sequence[str],
    published_at: str | None = None,
) -> dict[str, Any]:
    """Append or refresh a release entry in `snapshot-state.json`."""
    next_state = {
        "schema_version": SNAPSHOT_STATE_SCHEMA_VERSION,
        "updated_at": _utc_now_iso(),
        "objects": dict(state.get("objects") or {}),
        "releases": [
            dict(entry)
            for entry in (state.get("releases") or ())
            if isinstance(entry, Mapping) and entry.get("release_id") != release_id
        ],
    }
    next_state["releases"].append({
        "release_id": release_id,
        "published_at": published_at or _utc_now_iso(),
        "snapshot_keys": sorted(set(snapshot_keys)),
    })
    return next_state


def _coerce_utc_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    return None


def check_cleanup_versions(store: Any, expected_etags: Mapping[str, str | None]) -> None:
    """Reject a cleanup list if another writer changed the state or pointer while listing."""
    for key, expected in expected_etags.items():
        if not expected or store.head_object(key).get("etag") != expected:
            raise CatalogError("CATALOG-REMOTE-CONFLICT", f"Refusing stale cleanup after {key!r} changed")


def prune_expired_snapshots(
    store: Any,
    *,
    snapshot_prefix: str,
    state: Mapping[str, Any],
    retain_releases: int = 5,
    min_age_hours: float = 24.0,
    extra_protected_keys: Sequence[str] = (),
    expected_etags: Mapping[str, str | None] | None = None,
    dry_run: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Prune unreferenced snapshot objects older than `min_age_hours`, retaining latest `retain_releases`."""
    if retain_releases < 0:
        raise ValueError("retain_releases must be >= 0")
    if min_age_hours < 0:
        raise ValueError("min_age_hours must be >= 0")

    eff_now = now or datetime.now(timezone.utc)
    if eff_now.tzinfo is None:
        eff_now = eff_now.replace(tzinfo=timezone.utc)
    cutoff = eff_now - timedelta(hours=min_age_hours)

    releases = list(state.get("releases") or ())
    retained_entries = releases[-retain_releases:] if retain_releases > 0 else []
    protected_keys: set[str] = set(extra_protected_keys)
    for entry in retained_entries:
        if isinstance(entry, Mapping):
            for key in entry.get("snapshot_keys") or ():
                if isinstance(key, str):
                    protected_keys.add(key.lstrip("/"))

    clean_prefix = f"{snapshot_prefix.strip('/')}/"
    listed = store.list_objects(clean_prefix)

    candidates: list[str] = []
    skipped_recent: list[str] = []
    for obj in listed:
        key = str(obj["key"]).lstrip("/")
        if key in protected_keys:
            continue
        last_mod = _coerce_utc_datetime(obj.get("last_modified"))
        if last_mod is not None and last_mod > cutoff:
            skipped_recent.append(key)
            continue
        candidates.append(key)

    deleted: list[str] = []
    if not dry_run and candidates:
        check_cleanup_versions(store, expected_etags or {})
        deleted = list(store.delete_objects(candidates))

    return {
        "dry_run": dry_run,
        "retain_releases": retain_releases,
        "min_age_hours": min_age_hours,
        "listed_count": len(listed),
        "protected_count": len(protected_keys),
        "skipped_recent_count": len(skipped_recent),
        "candidates": candidates,
        "deleted": deleted,
    }
