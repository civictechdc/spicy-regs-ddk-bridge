"""Concurrent upstream HTTP probing, bounded Parquet footer Range reads, and descriptions loading."""

from __future__ import annotations

import http.client
import io
import re
import time
import urllib.error
import urllib.request
from collections.abc import Callable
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

from .tables import TableSpec

DEFAULT_UPSTREAM_BASE_URL = "https://data.spicy-regs.dev"
DEFAULT_DESCRIPTIONS_URL = (
    "https://raw.githubusercontent.com/civictechdc/spicy-regs/main/data_dictionary/descriptions.yaml"
)
USER_AGENT = "spicy-regs-ddk-bridge/0.1"
DEFAULT_MAX_FOOTER_BYTES = 16 << 20
DEFAULT_MAX_RANGE_REQUESTS = 64
DEFAULT_TAIL_PRELOAD_BYTES = 65536
_RETRYABLE_STATUSES = {429, 500, 502, 503, 504}


class UpstreamHttpError(CatalogError):
    """CatalogError carrying the upstream HTTP status code and URL for refusal handling."""

    def __init__(self, code: str, message: str, *, status_code: int, url: str) -> None:
        super().__init__(code, message)
        self.status_code = status_code
        self.url = url


def is_http_403(exc: BaseException) -> bool:
    """Return True when an exception represents an upstream HTTP 403 refusal."""
    return (isinstance(exc, urllib.error.HTTPError) and exc.code == 403) or (
        isinstance(exc, UpstreamHttpError) and exc.status_code == 403
    )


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
            etag_values = resp.headers.get_all("ETag") or []
            if len(etag_values) > 1:
                raise CatalogError(
                    "CATALOG-REMOTE-INTEGRITY",
                    f"Upstream HEAD {clean_url} returned duplicate ETag headers: {etag_values!r}",
                )
            etag = etag_values[0].strip() if etag_values and etag_values[0].strip() else None
            return {
                "url": clean_url,
                "status": int(status),
                "size": int(cl_values[0].strip()),
                "etag": etag,
                "last_modified": _parse_http_last_modified(resp.headers.get("Last-Modified")),
                "content_type": resp.headers.get("Content-Type"),
            }
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise UpstreamHttpError(
            "CATALOG-REMOTE-IO",
            f"Upstream HEAD {clean_url} failed with HTTP {exc.code}",
            status_code=exc.code,
            url=clean_url,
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
                    "Accept-Encoding": "identity",
                    "User-Agent": self.user_agent,
                    "Connection": "close",
                },
            )

        try:
            with _urlopen_with_retry(_make_req, timeout=self.timeout, retries=self.retries) as resp:
                status = getattr(resp, "status", None) or resp.getcode()
                body = resp.read(self.max_bytes_fetched - self.bytes_fetched + 1)
                cr = resp.headers.get("Content-Range") or ""
                cl = resp.headers.get("Content-Length")
                if self.etag is None and resp.headers.get("ETag"):
                    self.etag = resp.headers.get("ETag").strip()
                if self.last_modified is None and resp.headers.get("Last-Modified"):
                    self.last_modified = _parse_http_last_modified(resp.headers.get("Last-Modified"))
        except urllib.error.HTTPError as exc:
            raise UpstreamHttpError(
                "CATALOG-REMOTE-INCOMPLETE",
                f"Remote Parquet Range request failed for {self.url} with HTTP {exc.code}",
                status_code=exc.code,
                url=self.url,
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
        elif status == 200 and start == 0:
            total_size = int(cl) if cl and cl.isdigit() else len(body)
            if len(body) > self.max_bytes_fetched:
                raise CatalogError("CATALOG-REMOTE-BUDGET", "Remote Parquet response exceeded 16 MiB budget")
            body = body[: min(end_inclusive, len(body) - 1) + 1]
        else:
            raise CatalogError(
                "CATALOG-REMOTE-INCOMPLETE",
                f"Unexpected HTTP {status} for Range read on {self.url}",
            )

        self.bytes_fetched += len(body)
        if self.expected_byte_size is not None and total_size != self.expected_byte_size:
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Remote Parquet size {total_size} disagrees with expected {self.expected_byte_size}",
            )
        self._spans.append((start, start + len(body), body))
        return body, total_size

    def _initialize_size_and_tail(self) -> None:
        if self.expected_byte_size is not None:
            total = self.expected_byte_size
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
            self.etag = head.get("etag")
            self.last_modified = head.get("last_modified")
        if not isinstance(total, int) or isinstance(total, bool) or total < 12:
            raise CatalogError(
                "CATALOG-REMOTE-INTEGRITY",
                f"Remote Parquet object {self.url} has invalid byte size {total!r}",
            )
        self.size = total
        tail_len = min(self.tail_preload_bytes, total)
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
    footer_sha = compute_parquet_footer_sha256(reader, reader.size)
    reader.seek(0)
    pf = pq.ParquetFile(reader)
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


def read_comments_index_agencies(
    base_url: str,
    *,
    head_meta: dict[str, Any] | None = None,
    allow_insecure_http: bool = False,
    user_agent: str = USER_AGENT,
    timeout: float = 30.0,
) -> tuple[list[str], UpstreamProbe]:
    """Read distinct active `agency_code` values from `comments_index.parquet` using column pruning."""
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
    footer_sha = compute_parquet_footer_sha256(reader, reader.size)
    reader.seek(0)
    pf = pq.ParquetFile(reader)
    table = pf.read(columns=["agency_code"])
    agencies = sorted({
        str(val).strip()
        for val in table["agency_code"].to_pylist()
        if val is not None and str(val).strip()
    })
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
    return agencies, probe


RefusalFallback = Callable[
    [str, int, str, str],
    "tuple[UpstreamProbe, dict[str, Any], str] | None",
]


def discover_upstream_tables(
    selected_tables: tuple[TableSpec, ...],
    *,
    base_url: str = DEFAULT_UPSTREAM_BASE_URL,
    max_comment_agencies: int | None = None,
    max_workers: int = 8,
    allow_insecure_http: bool = False,
    user_agent: str = USER_AGENT,
    timeout: float = 30.0,
    refusal_fallback: RefusalFallback | None = None,
    prior_comment_agencies: tuple[str, ...] | list[str] = (),
    refusals: list[dict[str, Any]] | None = None,
) -> tuple[dict[str, list[UpstreamProbe]], list[str]]:
    """Concurrently probe and inspect selected upstream tables, skipping 404s and preserving 403s."""
    if max_comment_agencies is not None and max_comment_agencies < 1:
        raise ValueError("--max-comment-agencies must be >= 1 when specified")

    warnings: list[str] = []
    probes_by_table: dict[str, list[UpstreamProbe]] = {}
    preserved_flat: dict[str, UpstreamProbe] = {}
    flat_refusals: dict[str, tuple[dict[str, Any], str]] = {}
    flat_specs = [spec for spec in selected_tables if not spec.is_partitioned]
    comments_spec = next((spec for spec in selected_tables if spec.name == "comments"), None)

    def _try_fallback(
        upstream_key: str,
        exc: BaseException,
        stage: str,
    ) -> tuple[UpstreamProbe, dict[str, Any], str] | None:
        if refusal_fallback is None or not is_http_403(exc):
            return None
        return refusal_fallback(upstream_key, 403, str(exc), stage)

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
                try:
                    meta = fut.result()
                except Exception as exc:
                    restored = _try_fallback(spec.upstream_key, exc, "head")
                    if restored is None:
                        raise
                    probe, refusal, warning = restored
                    preserved_flat[spec.name] = probe
                    flat_refusals[spec.name] = (refusal, warning)
                    continue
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

    # 2. Read comments_index.parquet once if comments or comments_index is present
    idx_probe: UpstreamProbe | None = preserved_flat.get("comments_index")
    agencies: list[str] = []
    if comments_spec is not None:
        if "comments_index" in preserved_flat:
            if not prior_comment_agencies:
                raise UpstreamHttpError(
                    "CATALOG-REMOTE-IO",
                    "comments_index.parquet returned HTTP 403 and no prior comment agencies exist",
                    status_code=403,
                    url=_join_url(
                        base_url, "comments_index.parquet", allow_insecure_http=allow_insecure_http
                    ),
                )
            agencies = sorted(set(prior_comment_agencies))
        else:
            idx_head = flat_heads.get("comments_index")
            idx_url = _join_url(base_url, "comments_index.parquet", allow_insecure_http=allow_insecure_http)
            try:
                if idx_head is None:
                    idx_head = head_object(
                        idx_url,
                        user_agent=user_agent,
                        timeout=timeout,
                        allow_insecure_http=allow_insecure_http,
                    )
                    if idx_head is None:
                        raise CatalogError(
                            "CATALOG-OBJECT-MISSING",
                            "Required comments_index.parquet returned 404; "
                            "cannot discover comment partitions",
                        )
                agencies, idx_probe = read_comments_index_agencies(
                    base_url,
                    head_meta=idx_head,
                    allow_insecure_http=allow_insecure_http,
                    user_agent=user_agent,
                    timeout=timeout,
                )
            except Exception as exc:
                stage = "head" if idx_head is None else "inspect"
                restored = _try_fallback("comments_index.parquet", exc, stage)
                if restored is None or not prior_comment_agencies:
                    raise
                idx_probe, refusal, warning = restored
                preserved_flat["comments_index"] = idx_probe
                flat_refusals["comments_index"] = (refusal, warning)
                agencies = sorted(set(prior_comment_agencies))
        if not agencies:
            raise CatalogError(
                "CATALOG-OBJECT-MISSING",
                "comments_index.parquet yielded zero agency_code partitions",
            )
        if max_comment_agencies is not None:
            agencies = agencies[:max_comment_agencies]

    # 3. Inspect flat table footers concurrently (reusing idx_probe if already read/preserved)
    flat_inspect_specs = [
        spec
        for spec in flat_specs
        if spec.name in flat_heads
        and spec.name not in preserved_flat
        and not (spec.name == "comments_index" and idx_probe is not None)
    ]
    for name, probe in preserved_flat.items():
        if any(s.name == name for s in flat_specs):
            probes_by_table[name] = [probe]
    if idx_probe is not None and any(s.name == "comments_index" for s in flat_specs):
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
                try:
                    probes_by_table[spec.name] = [fut.result()]
                except Exception as exc:
                    restored = _try_fallback(spec.upstream_key, exc, "inspect")
                    if restored is None:
                        raise
                    probe, refusal, warning = restored
                    probes_by_table[spec.name] = [probe]
                    flat_refusals[spec.name] = (refusal, warning)

    for spec in flat_specs:
        entry = flat_refusals.get(spec.name)
        if entry is not None:
            refusal, warning = entry
            warnings.append(warning)
            if refusals is not None:
                refusals.append(refusal)
    # Record comments_index refusal even if caller selected only comments
    if "comments_index" in flat_refusals and not any(s.name == "comments_index" for s in flat_specs):
        refusal, warning = flat_refusals["comments_index"]
        warnings.append(warning)
        if refusals is not None:
            refusals.append(refusal)

    # 4. Concurrent HEAD + footer inspection for comments agency partitions
    if comments_spec is not None:
        part_heads: dict[str, tuple[str, dict[str, Any]]] = {}
        comment_probes: dict[str, UpstreamProbe] = {}
        comment_refusals: dict[str, tuple[dict[str, Any], str]] = {}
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
                try:
                    meta = fut.result()
                except Exception as exc:
                    restored = _try_fallback(part_key, exc, "head")
                    if restored is None:
                        raise
                    probe, refusal, warning = restored
                    comment_probes[agency] = probe
                    comment_refusals[agency] = (refusal, warning)
                    continue
                if meta is None:
                    warnings.append(
                        f"Comment partition agency_code={agency!r} ({part_key}) returned 404; skipping"
                    )
                else:
                    part_heads[agency] = (part_key, meta)

        if part_heads:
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
                    part_key = part_heads[agency][0]
                    try:
                        comment_probes[agency] = fut.result()
                    except Exception as exc:
                        restored = _try_fallback(part_key, exc, "inspect")
                        if restored is None:
                            raise
                        probe, refusal, warning = restored
                        comment_probes[agency] = probe
                        comment_refusals[agency] = (refusal, warning)

        if not comment_probes:
            raise CatalogError(
                "CATALOG-OBJECT-MISSING",
                "All probed comments agency partitions returned 404; at least 1 valid partition is required",
            )

        for agency in sorted(comment_refusals):
            refusal, warning = comment_refusals[agency]
            warnings.append(warning)
            if refusals is not None:
                refusals.append(refusal)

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
