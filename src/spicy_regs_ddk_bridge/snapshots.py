"""ETag-incremental Parquet snapshot syncing and retention pruning in R2."""

from __future__ import annotations

import io
import json
import re
import tempfile
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import md5, sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from blake3 import blake3
from ddk.catalog_access import CatalogError
from ddk.catalog_query import compute_parquet_footer_sha256
from ddk.publication import PARQUET_CONTENT_TYPE, _norm_etag

from .upstream import (
    DEFAULT_MAX_FOOTER_BYTES,
    DEFAULT_TAIL_PRELOAD_BYTES,
    USER_AGENT,
    UpstreamHttpError,
    UpstreamProbe,
    _urlopen_with_retry,
    is_http_403,
)

SNAPSHOT_STATE_SCHEMA_VERSION = "spicy-regs-ddk-snapshot-state-v1"
_STREAM_CHUNK_BYTES = 1 << 20  # 1 MiB streaming buffer
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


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

    try:
        with _urlopen_with_retry(_make_req, timeout=timeout, retries=3) as resp:
            with tmp_path.open("wb") as out:
                while chunk := resp.read(_STREAM_CHUNK_BYTES):
                    out.write(chunk)
                    h_sha.update(chunk)
                    h_b3.update(chunk)
                    h_md5.update(chunk)
                    total += len(chunk)
    except urllib.error.HTTPError as exc:
        raise UpstreamHttpError(
            "CATALOG-REMOTE-IO",
            f"Upstream GET {url} failed with HTTP {exc.code}",
            status_code=exc.code,
            url=url,
        ) from exc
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


class _StoreRangeReader(io.RawIOBase):
    """Bounded seekable Range reader over R2ObjectStore for verifying preserved snapshot footers."""

    def __init__(
        self,
        store: Any,
        key: str,
        *,
        size: int,
        max_bytes_fetched: int = DEFAULT_MAX_FOOTER_BYTES,
        tail_preload_bytes: int = DEFAULT_TAIL_PRELOAD_BYTES,
    ) -> None:
        if not isinstance(size, int) or isinstance(size, bool) or size < 12:
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Snapshot {key!r} has invalid byte size {size!r}",
            )
        self._store = store
        self._key = key
        self.size = size
        self.pos = 0
        self.bytes_fetched = 0
        self._max_bytes_fetched = max_bytes_fetched
        self._spans: list[tuple[int, int, bytes]] = []
        tail_len = min(tail_preload_bytes, size)
        self._fetch(size - tail_len, size - 1)

    def _fetch(self, start: int, end_inclusive: int) -> bytes:
        requested = end_inclusive - start + 1
        if self.bytes_fetched + requested > self._max_bytes_fetched:
            raise CatalogError(
                "CATALOG-REMOTE-BUDGET",
                f"Snapshot footer read exceeded {self._max_bytes_fetched} bytes for {self._key!r}",
            )
        chunk = self._store.get_bytes(self._key, byte_range=(start, end_inclusive))
        if len(chunk) != requested:
            raise CatalogError(
                "CATALOG-READ-INTERRUPTED",
                f"Snapshot Range read for {self._key!r} returned {len(chunk)} bytes, expected {requested}",
            )
        self.bytes_fetched += len(chunk)
        self._spans.append((start, end_inclusive + 1, chunk))
        return chunk

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.pos

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        if whence == io.SEEK_SET:
            target = offset
        elif whence == io.SEEK_CUR:
            target = self.pos + offset
        elif whence == io.SEEK_END:
            target = self.size + offset
        else:
            raise OSError("Unsupported seek whence")
        if target < 0:
            raise OSError("Negative seek position")
        self.pos = min(target, self.size)
        return self.pos

    def read(self, size: int = -1) -> bytes:
        if self.pos >= self.size or size == 0:
            return b""
        if size is None or size < 0:
            size = self.size - self.pos
        end_excl = min(self.size, self.pos + size)
        for sp_start, sp_end, sp_buf in self._spans:
            if sp_start <= self.pos and end_excl <= sp_end:
                out = sp_buf[self.pos - sp_start : end_excl - sp_start]
                self.pos = end_excl
                return out
        out = self._fetch(self.pos, end_excl - 1)
        self.pos = end_excl
        return out

    def readinto(self, b) -> int:
        data = self.read(len(b))
        n = len(data)
        b[:n] = data
        return n


def _validated_prior_entry(prior_entry: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(prior_entry, Mapping):
        return None
    snap_key = prior_entry.get("snapshot_key")
    table_name = prior_entry.get("table_name")
    upstream_url = prior_entry.get("upstream_url")
    sha_hex = prior_entry.get("sha256")
    b3_hex = prior_entry.get("blake3")
    md5_hex = prior_entry.get("md5")
    footer_sha = prior_entry.get("footer_sha256")
    size = prior_entry.get("size")
    rows = prior_entry.get("rows")
    if (
        not isinstance(snap_key, str) or not snap_key.strip()
        or not isinstance(table_name, str) or not table_name.strip()
        or not isinstance(upstream_url, str) or not upstream_url.strip()
        or not isinstance(sha_hex, str) or not _HEX64_RE.fullmatch(sha_hex)
        or not isinstance(b3_hex, str) or not b3_hex.strip()
        or not isinstance(md5_hex, str) or not md5_hex.strip()
        or not isinstance(footer_sha, str) or not _HEX64_RE.fullmatch(footer_sha)
        or not isinstance(size, int) or isinstance(size, bool) or size <= 0
        or not isinstance(rows, int) or isinstance(rows, bool) or rows < 0
    ):
        return None
    raw_pvals = prior_entry.get("partition_values")
    if raw_pvals is None:
        raw_pvals = {}
    elif not isinstance(raw_pvals, Mapping):
        return None
    if not all(isinstance(k, str) and isinstance(v, str) for k, v in raw_pvals.items()):
        return None
    return {
        "snapshot_key": snap_key,
        "table_name": table_name,
        "upstream_url": upstream_url,
        "sha256": sha_hex,
        "blake3": b3_hex,
        "md5": md5_hex,
        "footer_sha256": footer_sha,
        "size": size,
        "rows": rows,
        "etag": prior_entry.get("etag") if isinstance(prior_entry.get("etag"), str) else None,
        "updated_at": (
            prior_entry.get("updated_at") if isinstance(prior_entry.get("updated_at"), str) else None
        ),
        "partition_values": dict(raw_pvals),
    }


def _synced_from_prior(probe: UpstreamProbe, entry: Mapping[str, Any]) -> SyncedSnapshot:
    return SyncedSnapshot(
        probe=probe,
        snapshot_key=str(entry["snapshot_key"]),
        sha256=str(entry["sha256"]),
        blake3=str(entry["blake3"]),
        md5=str(entry["md5"]),
        footer_sha256=str(entry["footer_sha256"]),
        rows=int(entry["rows"]),
        size=int(entry["size"]),
        etag=entry.get("etag"),
        updated_at=str(entry.get("updated_at") or probe.last_modified or _utc_now_iso()),
        reused=True,
        copy_mode="reused",
    )


def restore_prior_snapshot_probe(
    upstream_key: str,
    prior_entry: Mapping[str, Any] | None,
    *,
    store: Any,
    http_status: int,
    error_message: str,
    stage: str,
) -> tuple[UpstreamProbe, dict[str, Any], str] | None:
    """Verify and reconstruct a prior pinned R2 snapshot on upstream HTTP 403 refusal."""
    valid = _validated_prior_entry(prior_entry)
    if valid is None:
        return None
    snap_key = valid["snapshot_key"]
    size = valid["size"]
    try:
        head = store.head_object(snap_key)
    except CatalogError as exc:
        if exc.code == "CATALOG-OBJECT-MISSING":
            return None
        raise
    observed_size = int(head.get("size", -1))
    if observed_size != size:
        raise CatalogError(
            "CATALOG-REMOTE-INTEGRITY",
            f"Preserved snapshot {snap_key!r} size {observed_size} disagrees with state {size} "
            f"during HTTP {http_status} fallback",
        )
    reader = _StoreRangeReader(store, snap_key, size=size)
    try:
        footer_sha = compute_parquet_footer_sha256(reader, size)
    except CatalogError as exc:
        if exc.code == "CATALOG-LOCAL-QUERY":
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Preserved snapshot {snap_key!r} is invalid Parquet during HTTP {http_status} fallback: "
                f"{exc}",
            ) from exc
        raise
    except (pa.ArrowInvalid, OSError) as exc:
        raise CatalogError(
            "CATALOG-REMOTE-INTEGRITY",
            f"Preserved snapshot {snap_key!r} failed Parquet footer read during HTTP {http_status} "
            f"fallback: {exc}",
        ) from exc
    if footer_sha != valid["footer_sha256"]:
        raise CatalogError(
            "CATALOG-REMOTE-INTEGRITY",
            f"Preserved snapshot {snap_key!r} footer SHA-256 mismatch during HTTP {http_status} fallback",
        )
    reader.seek(0)
    try:
        pf = pq.ParquetFile(reader)
        observed_rows = int(pf.metadata.num_rows)
        arrow_schema = pf.schema_arrow
    except CatalogError as exc:
        if exc.code == "CATALOG-LOCAL-QUERY":
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Preserved snapshot {snap_key!r} is invalid Parquet during HTTP {http_status} fallback: "
                f"{exc}",
            ) from exc
        raise
    except (pa.ArrowInvalid, OSError) as exc:
        raise CatalogError(
            "CATALOG-REMOTE-INTEGRITY",
            f"Preserved snapshot {snap_key!r} failed Parquet metadata read during HTTP {http_status} "
            f"fallback: {exc}",
        ) from exc
    if observed_rows != valid["rows"]:
        raise CatalogError(
            "CATALOG-REMOTE-INTEGRITY",
            f"Preserved snapshot {snap_key!r} row count {observed_rows} disagrees with state {valid['rows']}",
        )
    probe = UpstreamProbe(
        table_name=valid["table_name"],
        upstream_key=upstream_key,
        url=valid["upstream_url"],
        size=size,
        etag=valid["etag"],
        last_modified=valid["updated_at"],
        rows=observed_rows,
        footer_sha256=footer_sha,
        arrow_schema=arrow_schema,
        partition_values=valid["partition_values"],
    )
    refusal = {
        "stage": stage,
        "table_name": valid["table_name"],
        "upstream_key": upstream_key,
        "upstream_url": valid["upstream_url"],
        "http_status": http_status,
        "error": error_message,
        "preserved_snapshot_key": snap_key,
        "preserved_sha256": valid["sha256"],
        "preserved_etag": valid["etag"],
        "preserved_size": size,
        "preserved_rows": observed_rows,
    }
    warning = (
        f"Upstream {stage} for {valid['table_name']!r} ({upstream_key}) returned HTTP {http_status}; "
        f"preserved prior verified snapshot {snap_key} "
        f"(sha256={valid['sha256'][:12]}, rows={observed_rows})"
    )
    return probe, refusal, warning


def _sync_one_probe(
    probe: UpstreamProbe,
    *,
    store: Any,
    snapshot_prefix: str,
    prior_entry: Mapping[str, Any] | None,
    same_bucket_copy: bool,
    user_agent: str,
    timeout: float,
    already_preserved: bool = False,
) -> tuple[SyncedSnapshot, dict[str, Any] | None, str | None, bool]:
    if already_preserved:
        valid = _validated_prior_entry(prior_entry)
        if valid is None:
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Preserved snapshot state entry missing for {probe.upstream_key!r}",
            )
        return _synced_from_prior(probe, valid), None, None, True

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
            return (
                SyncedSnapshot(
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
                ),
                None,
                None,
                False,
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
            try:
                sha_hex, b3_hex, md5_hex, byte_len = _stream_http_to_tempfile(
                    probe.url, tmp_path, user_agent=user_agent, timeout=timeout
                )
            except Exception as exc:
                if is_http_403(exc):
                    restored = restore_prior_snapshot_probe(
                        probe.upstream_key,
                        prior_entry,
                        store=store,
                        http_status=403,
                        error_message=str(exc),
                        stage="download",
                    )
                    if restored is not None:
                        restored_probe, refusal, warning = restored
                        valid = _validated_prior_entry(prior_entry)
                        assert valid is not None
                        return _synced_from_prior(restored_probe, valid), refusal, warning, True
                raise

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
        return (
            SyncedSnapshot(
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
            ),
            None,
            None,
            False,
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
    preserved_upstream_keys: set[str] | frozenset[str] = frozenset(),
    refusals: list[dict[str, Any]] | None = None,
    warnings: list[str] | None = None,
) -> tuple[list[SyncedSnapshot], dict[str, Any]]:
    """Sync upstream Parquet objects incrementally by (upstream_key, ETag, size) to R2 keys."""
    if not probes:
        return [], json.loads(json.dumps(dict(state)))

    prior_objects = dict(state.get("objects") or {})
    workers = max(1, min(max_workers, len(probes)))
    results_by_key: dict[str, tuple[SyncedSnapshot, dict[str, Any] | None, str | None, bool]] = {}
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
                already_preserved=probe.upstream_key in preserved_upstream_keys,
            ): probe
            for probe in probes
        }
        for fut in as_completed(futs):
            result = fut.result()
            results_by_key[result[0].probe.upstream_key] = result

    ordered: list[SyncedSnapshot] = []
    next_objects = dict(prior_objects)
    for probe in probes:
        item, refusal, warning, keep_prior = results_by_key[probe.upstream_key]
        ordered.append(item)
        if refusal is not None and refusals is not None:
            refusals.append(refusal)
        if warning is not None and warnings is not None:
            warnings.append(warning)
        if keep_prior and item.probe.upstream_key in prior_objects:
            # Preserve prior state verbatim so refused updates retry on the next run.
            next_objects[item.probe.upstream_key] = dict(prior_objects[item.probe.upstream_key])
            continue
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
