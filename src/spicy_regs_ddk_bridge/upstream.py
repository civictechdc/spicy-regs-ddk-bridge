"""Concurrent upstream HTTP probing, bounded Parquet footer Range reads, and descriptions loading."""

from __future__ import annotations

import http.client
import io
import json
import re
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from ddk.catalog_access import CatalogError
from ddk.catalog_query import compute_parquet_footer_sha256
from ddk.publication import _validate_external_http_url

from .tables import TABLES_BY_NAME, TableSpec

DEFAULT_UPSTREAM_BASE_URL = "https://data.spicy-regs.dev"
DEFAULT_DESCRIPTIONS_URL = (
    "https://raw.githubusercontent.com/civictechdc/spicy-regs/main/data_dictionary/descriptions.yaml"
)
USER_AGENT = "spicy-regs-ddk-bridge/0.1"
DEFAULT_MAX_FOOTER_BYTES = 16 << 20
DEFAULT_MAX_RANGE_REQUESTS = 64
DEFAULT_TAIL_PRELOAD_BYTES = 65536
_RETRYABLE_STATUSES = {429, 500, 502, 503, 504}
_COMMENTS_ETAGS = b"spicy_regs.comments_etags"
_COMMENTS_ROWS = b"spicy_regs.comments_agency_rows"
_DAILY = TABLES_BY_NAME["docket_daily_comment_volume"]


class _NoRedirectHttpHandler(urllib.request.HTTPRedirectHandler):
    """Refuse HTTP redirects during upstream probing and range reads."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise CatalogError(
            "CATALOG-REMOTE-REDIRECT",
            f"HTTP redirects are refused during upstream reads (HTTP {code})",
        )


def _http_opener() -> urllib.request.OpenerDirector:
    return urllib.request.build_opener(_NoRedirectHttpHandler())


def _parse_http_last_modified(raw_value: str | None) -> str | None:
    if not raw_value or not isinstance(raw_value, str):
        return None
    try:
        dt = parsedate_to_datetime(raw_value.strip())
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        from datetime import timezone

        dt = dt.replace(tzinfo=timezone.utc)
    else:
        from datetime import timezone

        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _urlopen_with_retry(
    req_factory,
    *,
    timeout: float = 30.0,
    retries: int = 3,
    retry_delay: float = 0.25,
):
    """Execute a urllib request with bounded retries on transient transport errors."""
    opener = _http_opener()
    last_exc: Exception | None = None
    for attempt in range(max(1, retries)):
        try:
            req = req_factory()
            return opener.open(req, timeout=timeout)
        except CatalogError:
            raise
        except urllib.error.HTTPError as exc:
            if exc.code in (301, 302, 303, 307, 308):
                raise CatalogError(
                    "CATALOG-REMOTE-REDIRECT",
                    f"HTTP redirect refused for {req.full_url}",
                ) from exc
            if exc.code == 412:
                raise CatalogError(
                    "CATALOG-UPSTREAM-MUTATED",
                    f"ETag precondition failed for {req.full_url} (HTTP 412). Reinspect before retrying.",
                ) from exc
            if exc.code == 404:
                raise
            if exc.code in _RETRYABLE_STATUSES and attempt + 1 < retries:
                last_exc = exc
                time.sleep(retry_delay * (attempt + 1))
                continue
            raise
        except (TimeoutError, OSError, urllib.error.URLError, http.client.HTTPException) as exc:
            last_exc = exc
            if attempt + 1 < retries:
                time.sleep(retry_delay * (attempt + 1))
                continue
            raise CatalogError(
                "CATALOG-READ-INTERRUPTED",
                f"Upstream HTTP request failed after {retries} attempt(s): {exc}",
            ) from exc
    raise CatalogError("CATALOG-READ-INTERRUPTED", f"Upstream HTTP request failed: {last_exc}")


def require_strong_etag(value: str | None, source: str, expected: str | None = None) -> str:
    """Treat the quoted tag as opaque, including case and multipart suffixes."""
    if not isinstance(value, str) or not re.fullmatch(r'"[\x21\x23-\x7e\x80-\xff]+"', value):
        raise CatalogError("CATALOG-REMOTE-INTEGRITY", f"Expected one strong ETag for {source}")
    if expected is not None and value != expected:
        raise CatalogError(
            "CATALOG-UPSTREAM-MUTATED",
            f"ETag changed for {source}. Reinspect before retrying.",
        )
    return value


def response_etag(headers: http.client.HTTPMessage, url: str, expected: str | None = None) -> str:
    tags = headers.get_all("ETag") or []
    return require_strong_etag(tags[0].strip(" \t") if len(tags) == 1 else None, url, expected)


def head_object(
    url: str,
    *,
    user_agent: str = USER_AGENT,
    timeout: float = 30.0,
    allow_insecure_http: bool = False,
    retries: int = 3,
) -> dict[str, Any] | None:
    """Issue HTTP HEAD against `url`. Returns None on 404, else metadata dict."""
    clean_url = _validate_external_http_url(url, allow_insecure_http=allow_insecure_http)

    def _make_req() -> urllib.request.Request:
        return urllib.request.Request(
            clean_url,
            method="HEAD",
            headers={
                "User-Agent": user_agent,
                "Accept-Encoding": "identity",
                "Connection": "close",
            },
        )

    try:
        with _urlopen_with_retry(_make_req, timeout=timeout, retries=retries) as resp:
            status = getattr(resp, "status", None) or resp.getcode()
            if status != 200:
                raise CatalogError(
                    "CATALOG-REMOTE-IO",
                    f"Upstream HEAD {clean_url} returned unexpected HTTP {status}",
                )
            cl_values = resp.headers.get_all("Content-Length") or []
            cl_raw = cl_values[0].strip() if len(cl_values) == 1 else ""
            if not cl_raw or not cl_raw.isascii() or not cl_raw.isdigit():
                raise CatalogError(
                    "CATALOG-REMOTE-INTEGRITY",
                    f"Upstream HEAD {clean_url} returned invalid Content-Length: {cl_values!r}",
                )
            return {
                "url": clean_url,
                "status": int(status),
                "size": int(cl_values[0].strip()),
                "etag": response_etag(resp.headers, clean_url),
                "last_modified": _parse_http_last_modified(resp.headers.get("Last-Modified")),
                "content_type": resp.headers.get("Content-Type"),
            }
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise CatalogError(
            "CATALOG-REMOTE-IO",
            f"Upstream HEAD {clean_url} failed with HTTP {exc.code}",
        ) from exc


class HttpRangeParquetReader(io.RawIOBase):
    """Seekable, bounded HTTP Range reader using urllib (honoring proxy/TLS settings) within 16 MiB."""

    def __init__(
        self,
        url: str,
        *,
        expected_byte_size: int | None = None,
        etag: str | None = None,
        last_modified: str | None = None,
        timeout: float = 30.0,
        max_requests: int = DEFAULT_MAX_RANGE_REQUESTS,
        max_bytes_fetched: int = DEFAULT_MAX_FOOTER_BYTES,
        tail_preload_bytes: int = DEFAULT_TAIL_PRELOAD_BYTES,
        allow_insecure_http: bool = False,
        user_agent: str = USER_AGENT,
        retries: int = 3,
    ) -> None:
        self.url = _validate_external_http_url(url, allow_insecure_http=allow_insecure_http)
        self.expected_byte_size = expected_byte_size
        self.etag = etag
        self.last_modified = last_modified
        self.timeout = timeout
        self.max_requests = max_requests
        self.max_bytes_fetched = max_bytes_fetched
        self.tail_preload_bytes = tail_preload_bytes
        self.allow_insecure_http = allow_insecure_http
        self.user_agent = user_agent
        self.retries = retries
        self.pos = 0
        self.size = 0
        self.range_requests = 0
        self.bytes_fetched = 0
        self._spans: list[tuple[int, int, bytes]] = []
        self._initialize_size_and_tail()

    def _fetch_range(self, start: int, end_inclusive: int) -> tuple[bytes, int]:
        if start < 0 or end_inclusive < start:
            raise CatalogError("CATALOG-REMOTE-INCOMPLETE", "Invalid HTTP byte range requested")
        requested_len = end_inclusive - start + 1
        if self.range_requests >= self.max_requests:
            raise CatalogError("CATALOG-REMOTE-BUDGET", "Remote Parquet request budget exceeded")
        if self.bytes_fetched + requested_len > self.max_bytes_fetched:
            raise CatalogError("CATALOG-REMOTE-BUDGET", "Remote Parquet 16 MiB byte budget exceeded")
        self.range_requests += 1

        def _make_req() -> urllib.request.Request:
            return urllib.request.Request(
                self.url,
                method="GET",
                headers={
                    "Range": f"bytes={start}-{end_inclusive}",
                    "If-Match": self.etag,
                    "Accept-Encoding": "identity",
                    "User-Agent": self.user_agent,
                    "Connection": "close",
                },
            )

        try:
            with _urlopen_with_retry(_make_req, timeout=self.timeout, retries=self.retries) as resp:
                status = getattr(resp, "status", None) or resp.getcode()
                response_etag(resp.headers, self.url, self.etag)
                body = resp.read(requested_len + 1)
                cr = resp.headers.get("Content-Range") or ""
                cl = resp.headers.get("Content-Length")
                if self.last_modified is None and resp.headers.get("Last-Modified"):
                    self.last_modified = _parse_http_last_modified(resp.headers.get("Last-Modified"))
        except urllib.error.HTTPError as exc:
            raise CatalogError(
                "CATALOG-REMOTE-INCOMPLETE",
                f"Remote Parquet Range request failed for {self.url} with HTTP {exc.code}",
            ) from exc

        if status == 206:
            if len(body) > requested_len:
                raise CatalogError("CATALOG-REMOTE-INCOMPLETE", "Server returned more bytes than requested")
            m = re.fullmatch(r"bytes\s+(\d+)-(\d+)/(\d+)", cr.strip())
            if not m or int(m.group(1)) != start or int(m.group(2)) != start + len(body) - 1:
                raise CatalogError("CATALOG-REMOTE-INCOMPLETE", f"Invalid Content-Range header: {cr!r}")
            total_size = int(m.group(3))
            if len(body) != requested_len:
                raise CatalogError("CATALOG-READ-INTERRUPTED", "Truncated HTTP Range response")
        elif status == 200 and start == 0 and requested_len == self.size:
            total_size = int(cl) if cl and cl.isdigit() else len(body)
            if len(body) != requested_len:
                raise CatalogError("CATALOG-REMOTE-INCOMPLETE", "Invalid full HTTP Range response length")
        else:
            raise CatalogError(
                "CATALOG-REMOTE-INCOMPLETE",
                f"Unexpected HTTP {status} for Range read on {self.url}",
            )

        self.bytes_fetched += len(body)
        if total_size != self.size:
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Remote Parquet size {total_size} disagrees with expected {self.size}",
            )
        self._spans.append((start, start + len(body), body))
        return body, total_size

    def _initialize_size_and_tail(self) -> None:
        if self.expected_byte_size is not None:
            total = self.expected_byte_size
            self.etag = require_strong_etag(self.etag, self.url)
        else:
            head = head_object(
                self.url,
                user_agent=self.user_agent,
                timeout=self.timeout,
                allow_insecure_http=self.allow_insecure_http,
                retries=self.retries,
            )
            if head is None:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote Parquet object not found: {self.url}")
            total = head["size"]
            self.etag = require_strong_etag(head.get("etag"), self.url, self.etag)
            self.last_modified = head.get("last_modified")
        if not isinstance(total, int) or isinstance(total, bool) or total < 12:
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Remote Parquet object {self.url} has invalid byte size {total!r}",
            )
        self.size = total
        # For a small object, the normal 64 KiB prefetch would include all data pages.
        tail_len = 8 if total <= self.tail_preload_bytes + 4 else self.tail_preload_bytes
        self._fetch_range(total - tail_len, total - 1)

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

    def _read_interval(self, start: int, end_excl: int) -> bytes:
        if start >= end_excl:
            return b""
        for sp_start, sp_end, sp_buf in self._spans:
            if sp_start <= start and end_excl <= sp_end:
                return sp_buf[start - sp_start : end_excl - sp_start]
        fetched, _ = self._fetch_range(start, end_excl - 1)
        return fetched[: end_excl - start]

    def read(self, size: int = -1) -> bytes:
        if self.pos >= self.size or size == 0:
            return b""
        if size is None or size < 0:
            size = self.size - self.pos
        end_excl = min(self.size, self.pos + size)
        out = self._read_interval(self.pos, end_excl)
        self.pos = end_excl
        return out

    def readinto(self, b) -> int:
        data = self.read(len(b))
        n = len(data)
        b[:n] = data
        return n


_HttpRangeParquetReader = HttpRangeParquetReader


@dataclass(frozen=True)
class UpstreamProbe:
    """Observed metadata + Arrow schema for one remote upstream Parquet object."""

    table_name: str
    upstream_key: str
    url: str
    size: int
    etag: str | None
    last_modified: str | None
    rows: int
    footer_sha256: str
    arrow_schema: pa.Schema
    partition_values: dict[str, str]


def _open_parquet(reader: HttpRangeParquetReader) -> tuple[str, pq.ParquetFile]:
    """Read the validated footer once, without fetching data pages for small files."""
    digest = compute_parquet_footer_sha256(reader, reader.size)
    if reader.size > DEFAULT_TAIL_PRELOAD_BYTES + 4:
        return digest, pq.ParquetFile(reader)

    # DDK checked both magic strings and the footer length. Reuse its cached ranges
    # because Arrow's default metadata scan reads up to 64 KiB, even for tiny files.
    reader.seek(-8, io.SEEK_END)
    trailer = reader.read(8)
    footer_size = int.from_bytes(trailer[:4], "little")
    reader.seek(-8 - footer_size, io.SEEK_END)
    metadata = pq.read_metadata(io.BytesIO(b"PAR1" + reader.read(footer_size) + trailer))
    return digest, pq.ParquetFile(reader, metadata=metadata)


def inspect_remote_parquet(
    url: str,
    *,
    table_name: str,
    upstream_key: str,
    partition_values: dict[str, str] | None = None,
    head_meta: dict[str, Any] | None = None,
    allow_insecure_http: bool = False,
    user_agent: str = USER_AGENT,
    timeout: float = 30.0,
) -> UpstreamProbe:
    """Read Parquet footer metadata and Arrow schema via bounded HTTP Range requests."""
    reader = HttpRangeParquetReader(
        url,
        expected_byte_size=head_meta["size"] if head_meta else None,
        etag=head_meta.get("etag") if head_meta else None,
        last_modified=head_meta.get("last_modified") if head_meta else None,
        allow_insecure_http=allow_insecure_http,
        user_agent=user_agent,
        timeout=timeout,
    )
    footer_sha, pf = _open_parquet(reader)
    return UpstreamProbe(
        table_name=table_name,
        upstream_key=upstream_key,
        url=reader.url,
        size=reader.size,
        etag=reader.etag,
        last_modified=reader.last_modified,
        rows=int(pf.metadata.num_rows),
        footer_sha256=footer_sha,
        arrow_schema=pf.schema_arrow,
        partition_values=dict(partition_values or {}),
    )


def _join_url(base_url: str, rel_key: str, *, allow_insecure_http: bool) -> str:
    clean_base = _validate_external_http_url(base_url, allow_insecure_http=allow_insecure_http).rstrip("/")
    return urljoin(clean_base + "/", rel_key.lstrip("/"))


@dataclass(frozen=True)
class _CommentInventory:
    agencies: list[str]
    etags: dict[str, str]
    rows: dict[str, int]

    def check_member(self, key: str, head: dict[str, Any] | None) -> None:
        if head is None:
            raise CatalogError("CATALOG-OBJECT-MISSING", f"Comments index lists a missing file: {key}")
        require_strong_etag(head["etag"], key, self.etags[key])


def _index_map(metadata: dict[bytes, bytes], key: bytes) -> dict[str, Any]:
    def unique_keys(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("duplicate key")
        return result

    try:
        value = json.loads(metadata[key], object_pairs_hook=unique_keys)
        if not isinstance(value, dict) or not value:
            raise ValueError("expected a nonempty object")
        return value
    except (KeyError, ValueError) as exc:
        raise CatalogError(
            "CATALOG-REMOTE-INTEGRITY", f"Missing or invalid comments index metadata {key.decode()}: {exc}"
        ) from exc


def _comment_inventory(pf: pq.ParquetFile, *, selected: set[str]) -> _CommentInventory:
    """Monthly groups omit comments without a usable docket or posting date."""
    metadata = pf.metadata.metadata or {}
    tagged = _COMMENTS_ETAGS in metadata or _COMMENTS_ROWS in metadata
    indexed = set()
    # A daily-only reader needs just the version list in the footer.
    if "comments" in selected or (tagged and "comments_index" in selected):
        if "agency_code" not in pf.schema_arrow.names:
            raise CatalogError("CATALOG-REMOTE-INTEGRITY", "Comments index lacks agency_code")
        for batch in pf.iter_batches(columns=["agency_code"]):
            indexed.update(batch.column("agency_code").unique().to_pylist())
    if not tagged:
        legacy = sorted({str(a).strip() for a in indexed if a is not None and str(a).strip()})
        return _CommentInventory(legacy, {}, {})

    etags = _index_map(metadata, _COMMENTS_ETAGS)
    agencies = set()
    for key, tag in etags.items():
        require_strong_etag(tag, key)
        if key in {"comments.parquet", _DAILY.upstream_key}:
            continue
        match = re.fullmatch(r"comments/agency/agency_code=([A-Za-z0-9._~-]+)/part-0\.parquet", key)
        if not match:
            raise CatalogError("CATALOG-REMOTE-INTEGRITY", f"Unexpected comments index member: {key!r}")
        agencies.add(match[1])
    if "comments.parquet" not in etags or not agencies or not indexed.issubset(agencies):
        raise CatalogError("CATALOG-REMOTE-INTEGRITY", "Incomplete comments index ETag inventory")

    # The first tagged releases listed every file, but had no per-agency totals.
    rows = _index_map(metadata, _COMMENTS_ROWS) if _COMMENTS_ROWS in metadata else {}
    if rows and (rows.keys() != agencies or any(type(n) is not int or n <= 0 for n in rows.values())):
        raise CatalogError("CATALOG-REMOTE-INTEGRITY", "Comments agency row counts disagree with inventory")
    return _CommentInventory(sorted(agencies), etags, rows)


def _read_comments_index(
    base_url: str,
    *,
    selected: set[str],
    head_meta: dict[str, Any] | None = None,
    allow_insecure_http: bool = False,
    user_agent: str = USER_AGENT,
    timeout: float = 30.0,
) -> tuple[_CommentInventory, UpstreamProbe]:
    """Read the inventory and the index probe under the same ETag."""
    idx_key = "comments_index.parquet"
    idx_url = _join_url(base_url, idx_key, allow_insecure_http=allow_insecure_http)
    reader = HttpRangeParquetReader(
        idx_url,
        expected_byte_size=head_meta["size"] if head_meta else None,
        etag=head_meta.get("etag") if head_meta else None,
        last_modified=head_meta.get("last_modified") if head_meta else None,
        allow_insecure_http=allow_insecure_http,
        user_agent=user_agent,
        timeout=timeout,
    )
    footer_sha, pf = _open_parquet(reader)
    inventory = _comment_inventory(pf, selected=selected)
    probe = UpstreamProbe(
        table_name="comments_index",
        upstream_key=idx_key,
        url=reader.url,
        size=reader.size,
        etag=reader.etag,
        last_modified=reader.last_modified,
        rows=int(pf.metadata.num_rows),
        footer_sha256=footer_sha,
        arrow_schema=pf.schema_arrow,
        partition_values={},
    )
    return inventory, probe


def discover_upstream_tables(
    selected_tables: tuple[TableSpec, ...],
    *,
    base_url: str = DEFAULT_UPSTREAM_BASE_URL,
    max_comment_agencies: int | None = None,
    max_workers: int = 8,
    allow_insecure_http: bool = False,
    user_agent: str = USER_AGENT,
    timeout: float = 30.0,
) -> tuple[dict[str, list[UpstreamProbe]], list[str]]:
    """Concurrently probe and inspect selected upstream tables, skipping missing optional tables."""
    if max_comment_agencies is not None and max_comment_agencies < 1:
        raise ValueError("--max-comment-agencies must be >= 1 when specified")

    warnings: list[str] = []
    probes_by_table: dict[str, list[UpstreamProbe]] = {}
    flat_specs = [spec for spec in selected_tables if not spec.is_partitioned]
    comments_spec = next((spec for spec in selected_tables if spec.name == "comments"), None)

    # 1. Concurrent HEAD probes for flat tables
    flat_heads: dict[str, dict[str, Any]] = {}
    if flat_specs:
        workers = max(1, min(max_workers, len(flat_specs)))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {
                pool.submit(
                    head_object,
                    _join_url(base_url, spec.upstream_key, allow_insecure_http=allow_insecure_http),
                    user_agent=user_agent,
                    timeout=timeout,
                    allow_insecure_http=allow_insecure_http,
                ): spec
                for spec in flat_specs
            }
            for fut in as_completed(futs):
                spec = futs[fut]
                meta = fut.result()
                if meta is None:
                    if spec.required:
                        raise CatalogError(
                            "CATALOG-OBJECT-MISSING",
                            f"Required upstream table {spec.name!r} ({spec.upstream_key}) returned 404",
                        )
                    warnings.append(
                        f"Optional upstream table {spec.name!r} ({spec.upstream_key}) returned 404; skipping"
                    )
                else:
                    flat_heads[spec.name] = meta

    # 2. An index can bind the daily file even if the caller only requested daily counts.
    selected = {spec.name for spec in selected_tables}
    idx_probe: UpstreamProbe | None = None
    inventory = _CommentInventory([], {}, {})
    idx_head = flat_heads.get("comments_index")
    if idx_head is None and (comments_spec is not None or _DAILY.name in selected):
        idx_head = head_object(
            _join_url(base_url, "comments_index.parquet", allow_insecure_http=allow_insecure_http),
            user_agent=user_agent,
            timeout=timeout,
            allow_insecure_http=allow_insecure_http,
        )
        if idx_head is None and comments_spec is not None:
            raise CatalogError(
                "CATALOG-OBJECT-MISSING",
                "Required comments_index.parquet returned 404; cannot discover comment partitions",
            )
    if idx_head is not None:
        inventory, idx_probe = _read_comments_index(
            base_url,
            selected=selected,
            head_meta=idx_head,
            allow_insecure_http=allow_insecure_http,
            user_agent=user_agent,
            timeout=timeout,
        )
        if _DAILY.name in selected and _DAILY.upstream_key in inventory.etags:
            inventory.check_member(_DAILY.upstream_key, flat_heads.get(_DAILY.name))

    # 3. Inspect flat table footers concurrently (reusing idx_probe if already read)
    flat_inspect_specs = [
        spec
        for spec in flat_specs
        if spec.name in flat_heads and not (spec.name == "comments_index" and idx_probe is not None)
    ]
    if idx_probe is not None and "comments_index" in selected:
        probes_by_table["comments_index"] = [idx_probe]

    if flat_inspect_specs:
        workers = max(1, min(max_workers, len(flat_inspect_specs)))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {
                pool.submit(
                    inspect_remote_parquet,
                    flat_heads[spec.name]["url"],
                    table_name=spec.name,
                    upstream_key=spec.upstream_key,
                    head_meta=flat_heads[spec.name],
                    allow_insecure_http=allow_insecure_http,
                    user_agent=user_agent,
                    timeout=timeout,
                ): spec
                for spec in flat_inspect_specs
            }
            for fut in as_completed(futs):
                spec = futs[fut]
                probes_by_table[spec.name] = [fut.result()]

    # 4. Concurrent HEAD + footer inspection for comments agency partitions
    if comments_spec is not None:
        agencies = inventory.agencies[:max_comment_agencies]
        if not agencies:
            raise CatalogError(
                "CATALOG-OBJECT-MISSING",
                "comments_index.parquet yielded zero agency_code partitions",
            )
        part_heads: dict[str, tuple[str, dict[str, Any]]] = {}
        workers = max(1, min(max_workers, len(agencies)))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {
                pool.submit(
                    head_object,
                    _join_url(
                        base_url,
                        comments_spec.partition_upstream_key({"agency_code": agency}),
                        allow_insecure_http=allow_insecure_http,
                    ),
                    user_agent=user_agent,
                    timeout=timeout,
                    allow_insecure_http=allow_insecure_http,
                ): agency
                for agency in agencies
            }
            for fut in as_completed(futs):
                agency = futs[fut]
                part_key = comments_spec.partition_upstream_key({"agency_code": agency})
                meta = fut.result()
                if inventory.etags:
                    inventory.check_member(part_key, meta)
                if meta is None:
                    warnings.append(
                        f"Comment partition agency_code={agency!r} ({part_key}) returned 404; skipping"
                    )
                else:
                    part_heads[agency] = (part_key, meta)

        if not part_heads:
            raise CatalogError(
                "CATALOG-OBJECT-MISSING",
                "All probed comments agency partitions returned 404; at least 1 valid partition is required",
            )

        comment_probes: dict[str, UpstreamProbe] = {}
        with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(part_heads)))) as pool:
            futs = {
                pool.submit(
                    inspect_remote_parquet,
                    meta["url"],
                    table_name="comments",
                    upstream_key=part_key,
                    partition_values={"agency_code": agency},
                    head_meta=meta,
                    allow_insecure_http=allow_insecure_http,
                    user_agent=user_agent,
                    timeout=timeout,
                ): agency
                for agency, (part_key, meta) in part_heads.items()
            }
            for fut in as_completed(futs):
                agency = futs[fut]
                probe = fut.result()
                if inventory.rows and probe.rows != inventory.rows[agency]:
                    raise CatalogError(
                        "CATALOG-REMOTE-INTEGRITY",
                        f"{probe.upstream_key} row count is {probe.rows}, expected {inventory.rows[agency]}",
                    )
                comment_probes[agency] = probe

        probes_by_table["comments"] = [comment_probes[a] for a in sorted(comment_probes)]

    # Preserve canonical table ordering from selected_tables
    ordered: dict[str, list[UpstreamProbe]] = {}
    for spec in selected_tables:
        if spec.name in probes_by_table:
            ordered[spec.name] = probes_by_table[spec.name]
    return ordered, warnings


def load_descriptions(
    *,
    descriptions_path: Path | str | None = None,
    descriptions_url: str = DEFAULT_DESCRIPTIONS_URL,
    user_agent: str = USER_AGENT,
    timeout: float = 20.0,
    allow_insecure_http: bool = False,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    """Load table and column descriptions from a local YAML file or raw GitHub YAML URL."""
    if descriptions_path is not None:
        path = Path(descriptions_path)
        raw_text = path.read_text(encoding="utf-8")
        parsed = yaml.safe_load(raw_text) or {}
        tables = parsed.get("tables") if isinstance(parsed, dict) else None
        if not isinstance(tables, dict):
            raise ValueError(f"Descriptions YAML at {path} missing top-level 'tables' mapping")
        return dict(tables)

    clean_url = _validate_external_http_url(descriptions_url, allow_insecure_http=allow_insecure_http)

    def _make_req() -> urllib.request.Request:
        return urllib.request.Request(
            clean_url,
            method="GET",
            headers={"User-Agent": user_agent, "Connection": "close"},
        )

    try:
        with _urlopen_with_retry(_make_req, timeout=timeout, retries=3) as resp:
            raw_text = resp.read().decode("utf-8")
        parsed = yaml.safe_load(raw_text) or {}
        tables = parsed.get("tables") if isinstance(parsed, dict) else None
        if isinstance(tables, dict):
            return dict(tables)
        if warnings is not None:
            warnings.append(
                f"Remote descriptions YAML at {clean_url} lacked 'tables'; continuing without prose"
            )
        return {}
    except Exception as exc:
        if warnings is not None:
            warnings.append(
                f"Could not fetch remote descriptions YAML from {clean_url}: {exc}; "
                "continuing without prose"
            )
        return {}
