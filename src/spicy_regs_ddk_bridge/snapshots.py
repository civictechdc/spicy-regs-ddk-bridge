"""ETag-incremental Parquet snapshot syncing and retention pruning in R2."""

from __future__ import annotations

import json
import tempfile
import urllib.request
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import md5, sha256
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from blake3 import blake3
from ddk.catalog_access import CatalogError
from ddk.catalog_query import compute_parquet_footer_sha256
from ddk.publication import PARQUET_CONTENT_TYPE, _norm_etag

from .upstream import USER_AGENT, UpstreamProbe, _urlopen_with_retry

SNAPSHOT_STATE_SCHEMA_VERSION = "spicy-regs-ddk-snapshot-state-v1"
_STREAM_CHUNK_BYTES = 1 << 20  # 1 MiB streaming buffer


@dataclass(frozen=True)
class SyncedSnapshot:
    """One upstream Parquet table/partition pinned to an immutable content-addressed snapshot key."""

    probe: UpstreamProbe
    snapshot_key: str
    sha256: str
    blake3: str
    md5: str
    footer_sha256: str
    rows: int
    size: int
    etag: str | None
    updated_at: str
    reused: bool
    copy_mode: str  # "reused", "stream-upload", "same-bucket-copy"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _etags_equal(left: str | None, right: str | None) -> bool:
    if not left or not right:
        return False
    norm_l = _norm_etag(left)
    norm_r = _norm_etag(right)
    if norm_l is not None and norm_r is not None:
        return norm_l == norm_r
    return left.strip() == right.strip()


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
        raw = store.get_bytes(state_key)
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
    return doc, head.get("etag")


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


def _compute_file_digests_and_parquet_meta(path: Path) -> tuple[str, str, str, str, int, int]:
    """Compute (sha256, blake3, md5, footer_sha256, rows, size) in O(1) RAM."""
    h_sha = sha256()
    h_b3 = blake3()
    h_md5 = md5()
    total = 0
    with path.open("rb") as fh:
        while chunk := fh.read(_STREAM_CHUNK_BYTES):
            h_sha.update(chunk)
            h_b3.update(chunk)
            h_md5.update(chunk)
            total += len(chunk)
    footer_sha = compute_parquet_footer_sha256(path, total)
    rows = int(pq.ParquetFile(path).metadata.num_rows)
    return h_sha.hexdigest(), h_b3.hexdigest(), h_md5.hexdigest(), footer_sha, rows, total


def _stream_http_to_tempfile(
    url: str,
    tmp_path: Path,
    *,
    user_agent: str = USER_AGENT,
    timeout: float = 120.0,
) -> tuple[str, str, str, int]:
    """Stream HTTP GET to `tmp_path`, computing sha256, blake3, md5, and byte length."""
    h_sha = sha256()
    h_b3 = blake3()
    h_md5 = md5()
    total = 0

    def _make_req() -> urllib.request.Request:
        return urllib.request.Request(
            url,
            method="GET",
            headers={
                "User-Agent": user_agent,
                "Accept-Encoding": "identity",
                "Connection": "close",
            },
        )

    with _urlopen_with_retry(_make_req, timeout=timeout, retries=3) as resp:
        with tmp_path.open("wb") as out:
            while chunk := resp.read(_STREAM_CHUNK_BYTES):
                out.write(chunk)
                h_sha.update(chunk)
                h_b3.update(chunk)
                h_md5.update(chunk)
                total += len(chunk)
    return h_sha.hexdigest(), h_b3.hexdigest(), h_md5.hexdigest(), total


def _stream_store_to_tempfile(store: Any, key: str, tmp_path: Path) -> tuple[str, str, str, int]:
    """Stream an object from `store` to `tmp_path`, computing sha256, blake3, md5, and byte length."""
    h_sha = sha256()
    h_b3 = blake3()
    h_md5 = md5()
    total = 0
    reader = store.read_object(key, stream=True) if hasattr(store, "read_object") else None
    try:
        with tmp_path.open("wb") as out:
            if reader is not None and hasattr(reader, "read"):
                while chunk := reader.read(_STREAM_CHUNK_BYTES):
                    out.write(chunk)
                    h_sha.update(chunk)
                    h_b3.update(chunk)
                    h_md5.update(chunk)
                    total += len(chunk)
            else:
                raw = store.get_bytes(key)
                out.write(raw)
                h_sha.update(raw)
                h_b3.update(raw)
                h_md5.update(raw)
                total = len(raw)
    finally:
        close_fn = getattr(reader, "close", None)
        if callable(close_fn):
            close_fn()
    return h_sha.hexdigest(), h_b3.hexdigest(), h_md5.hexdigest(), total


def _snapshot_object_exists(store: Any, key: str, expected_size: int) -> bool:
    try:
        head = store.head_object(key)
    except CatalogError as exc:
        if exc.code == "CATALOG-OBJECT-MISSING":
            return False
        raise
    return int(head.get("size", -1)) == expected_size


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
    # 1. Fast zero-copy ETag + size hit against snapshot-state.json & verified destination existence
    if (
        isinstance(prior_entry, Mapping)
        and int(prior_entry.get("size", -1)) == probe.size
        and _etags_equal(prior_entry.get("etag"), probe.etag)
        and isinstance(prior_entry.get("snapshot_key"), str)
        and isinstance(prior_entry.get("sha256"), str)
    ):
        snap_key = prior_entry["snapshot_key"]
        if _snapshot_object_exists(store, snap_key, probe.size):
            return SyncedSnapshot(
                probe=probe,
                snapshot_key=snap_key,
                sha256=str(prior_entry["sha256"]),
                blake3=str(prior_entry["blake3"]),
                md5=str(prior_entry["md5"]),
                footer_sha256=str(prior_entry.get("footer_sha256") or probe.footer_sha256),
                rows=int(prior_entry.get("rows", probe.rows)),
                size=probe.size,
                etag=probe.etag,
                updated_at=str(prior_entry.get("updated_at") or probe.last_modified or _utc_now_iso()),
                reused=True,
                copy_mode="reused",
            )

    # 2. Object changed or missing in R2: hash via O(1)-RAM stream and copy or upload once
    with tempfile.TemporaryDirectory(prefix="spicy-ddk-sync-") as tmp_dir:
        tmp_path = Path(tmp_dir) / "part.parquet"
        used_same_bucket = False
        if same_bucket_copy and hasattr(store, "copy_object"):
            try:
                src_head = store.head_object(probe.upstream_key)
                if int(src_head.get("size", -1)) == probe.size and (
                    probe.etag is None or _etags_equal(src_head.get("etag"), probe.etag)
                ):
                    sha_hex, b3_hex, md5_hex, byte_len = _stream_store_to_tempfile(
                        store, probe.upstream_key, tmp_path
                    )
                    used_same_bucket = True
            except CatalogError as exc:
                if exc.code != "CATALOG-OBJECT-MISSING":
                    raise

        if not used_same_bucket:
            sha_hex, b3_hex, md5_hex, byte_len = _stream_http_to_tempfile(
                probe.url, tmp_path, user_agent=user_agent, timeout=timeout
            )

        if byte_len != probe.size:
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Downloaded {probe.upstream_key!r} size {byte_len} disagrees with HEAD {probe.size}",
            )
        footer_sha = compute_parquet_footer_sha256(tmp_path, byte_len)
        if footer_sha != probe.footer_sha256:
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Downloaded {probe.upstream_key!r} footer SHA-256 changed concurrently during sync",
            )
        rows = int(pq.ParquetFile(tmp_path).metadata.num_rows)
        dest_key = snapshot_key_for_probe(snapshot_prefix, probe, sha_hex)

        if _snapshot_object_exists(store, dest_key, byte_len):
            copy_mode = "reused"
        elif used_same_bucket:
            store.copy_object(
                probe.upstream_key,
                dest_key,
                content_type=PARQUET_CONTENT_TYPE,
                cache_control="public, max-age=31536000, immutable",
            )
            copy_mode = "same-bucket-copy"
        else:
            try:
                store.put_file(
                    dest_key,
                    tmp_path,
                    content_type=PARQUET_CONTENT_TYPE,
                    cache_control="public, max-age=31536000, immutable",
                    if_none_match=True,
                )
            except CatalogError as exc:
                if exc.code != "CATALOG-REMOTE-CONFLICT":
                    raise
                if not _snapshot_object_exists(store, dest_key, byte_len):
                    raise
            copy_mode = "stream-upload"

        updated_at = probe.last_modified or _utc_now_iso()
        return SyncedSnapshot(
            probe=probe,
            snapshot_key=dest_key,
            sha256=sha_hex,
            blake3=b3_hex,
            md5=md5_hex,
            footer_sha256=footer_sha,
            rows=rows,
            size=byte_len,
            etag=probe.etag,
            updated_at=updated_at,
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
        next_objects[item.probe.upstream_key] = {
            "table_name": item.probe.table_name,
            "upstream_key": item.probe.upstream_key,
            "upstream_url": item.probe.url,
            "partition_values": dict(item.probe.partition_values),
            "etag": item.etag,
            "size": item.size,
            "sha256": item.sha256,
            "blake3": item.blake3,
            "md5": item.md5,
            "footer_sha256": item.footer_sha256,
            "rows": item.rows,
            "snapshot_key": item.snapshot_key,
            "updated_at": item.updated_at,
        }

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


def prune_expired_snapshots(
    store: Any,
    *,
    snapshot_prefix: str,
    state: Mapping[str, Any],
    retain_releases: int = 5,
    min_age_hours: float = 24.0,
    extra_protected_keys: Sequence[str] = (),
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
