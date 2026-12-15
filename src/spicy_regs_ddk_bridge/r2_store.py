"""Thread-safe boto3 S3/R2 storage adapter and read-only HTTP upstream storage adapter."""

from __future__ import annotations

import inspect
import os
import threading
from collections.abc import Callable, Mapping, Sequence
from hashlib import sha256
from pathlib import Path
from typing import Any, BinaryIO
from urllib.parse import urljoin

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, ParamValidationError
from ddk.catalog_access import CatalogError
from ddk.publication import _validate_external_http_url

from .upstream import USER_AGENT, HttpRangeParquetReader, require_strong_etag, response_etag
from .upstream import head_object as _http_head_object

_SINGLE_PUT_LIMIT_BYTES = 5 << 30  # 5 GiB single-object PUT cap on S3/R2


def _s3_error_code(exc: ClientError) -> str:
    err = exc.response.get("Error") or {}
    code = str(err.get("Code") or "")
    status = str((exc.response.get("ResponseMetadata") or {}).get("HTTPStatusCode") or "")
    return code or status


def _is_missing_error(exc: ClientError) -> bool:
    code = _s3_error_code(exc)
    status = (exc.response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
    return code in {"404", "NoSuchKey", "NotFound"} or status == 404


def _is_precondition_error(exc: ClientError) -> bool:
    code = _s3_error_code(exc)
    status = (exc.response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
    return code in {"PreconditionFailed", "ConditionalRequestConflict", "412", "409"} or status in {409, 412}


class R2ObjectStore:
    """Thread-safe Cloudflare R2 / S3 object store implementing DDK ObjectStoragePort + snapshot ops."""

    thread_safe = True
    supports_conditional_copy = True

    def __init__(
        self,
        *,
        bucket: str | None = None,
        account_id: str | None = None,
        endpoint_url: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        region_name: str = "auto",
        client_factory: Callable[[], Any] | None = None,
    ) -> None:
        eff_bucket = (bucket or os.environ.get("R2_BUCKET") or "").strip()
        if not eff_bucket or "/" in eff_bucket:
            raise CatalogError(
                "CATALOG-CLOUDFLARE-CONFIG",
                f"Valid R2 bucket name is required, got {eff_bucket!r}",
            )
        self.bucket = eff_bucket
        eff_account = (account_id or os.environ.get("R2_ACCOUNT_ID") or "").strip()
        eff_endpoint = (
            endpoint_url
            or os.environ.get("R2_ENDPOINT_URL")
            or (f"https://{eff_account}.r2.cloudflarestorage.com" if eff_account else "")
        ).strip()
        if client_factory is None and not eff_endpoint:
            raise CatalogError(
                "CATALOG-CLOUDFLARE-CONFIG",
                "R2_ACCOUNT_ID or R2_ENDPOINT_URL is required for R2ObjectStore",
            )
        self.endpoint_url = eff_endpoint
        self.region_name = region_name
        self._access_key_id = (
            access_key_id
            if access_key_id is not None
            else os.environ.get("R2_ACCESS_KEY_ID") or os.environ.get("AWS_ACCESS_KEY_ID")
        )
        self._secret_access_key = (
            secret_access_key
            if secret_access_key is not None
            else os.environ.get("R2_SECRET_ACCESS_KEY") or os.environ.get("AWS_SECRET_ACCESS_KEY")
        )
        if client_factory is None and (not self._access_key_id or not self._secret_access_key):
            raise CatalogError(
                "CATALOG-CLOUDFLARE-CONFIG",
                "R2_ACCESS_KEY_ID and R2_SECRET_ACCESS_KEY are required for authenticated R2 access",
            )
        self._client_factory = client_factory
        self._tls = threading.local()

    def _client(self) -> Any:
        client = getattr(self._tls, "s3", None)
        if client is None:
            if self._client_factory is not None:
                client = self._client_factory()
            else:
                session = boto3.session.Session()
                cfg_kwargs: dict[str, Any] = {
                    "signature_version": "s3v4",
                    "retries": {"max_attempts": 3, "mode": "standard"},
                }
                cfg_params = inspect.signature(Config.__init__).parameters
                if "request_checksum_calculation" in cfg_params:
                    cfg_kwargs["request_checksum_calculation"] = "when_required"
                if "response_checksum_validation" in cfg_params:
                    cfg_kwargs["response_checksum_validation"] = "when_required"
                client = session.client(
                    "s3",
                    endpoint_url=self.endpoint_url,
                    aws_access_key_id=self._access_key_id,
                    aws_secret_access_key=self._secret_access_key,
                    region_name=self.region_name,
                    config=Config(**cfg_kwargs),
                )
            self._tls.s3 = client
        return client

    def head_object(self, key: str) -> dict[str, Any]:
        clean = key.lstrip("/")
        try:
            resp = self._client().head_object(Bucket=self.bucket, Key=clean)
        except ClientError as exc:
            if _is_missing_error(exc):
                raise CatalogError("CATALOG-OBJECT-MISSING", f"R2 object {clean!r} not found") from exc
            raise CatalogError("CATALOG-STORAGE-IO", f"R2 head_object {clean!r} failed: {exc}") from exc
        return {
            "key": clean,
            "etag": resp.get("ETag"),
            "size": int(resp["ContentLength"]),
            "content_type": resp.get("ContentType"),
            "contentType": resp.get("ContentType"),
            "last_modified": resp.get("LastModified"),
        }

    def read_object(
        self,
        key: str,
        *,
        byte_range: tuple[int, int] | None = None,
        if_match: str | None = None,
        stream: bool = False,
    ) -> Any:
        clean = key.lstrip("/")
        kwargs: dict[str, Any] = {"Bucket": self.bucket, "Key": clean}
        if byte_range is not None:
            start, end_inclusive = byte_range
            if start < 0 or end_inclusive < start:
                raise CatalogError("CATALOG-STORAGE-RANGE", f"Invalid byte_range {byte_range!r}")
            kwargs["Range"] = f"bytes={start}-{end_inclusive}"
        if if_match is not None:
            kwargs["IfMatch"] = if_match
        try:
            resp = self._client().get_object(**kwargs)
        except ClientError as exc:
            if _is_missing_error(exc):
                raise CatalogError("CATALOG-OBJECT-MISSING", f"R2 object {clean!r} not found") from exc
            if _is_precondition_error(exc):
                raise CatalogError(
                    "CATALOG-UPSTREAM-MUTATED",
                    f"R2 object {clean!r} ETag precondition failed. Reinspect before retrying.",
                ) from exc
            raise CatalogError("CATALOG-STORAGE-IO", f"R2 get_object {clean!r} failed: {exc}") from exc
        body = resp["Body"]
        try:
            if if_match is not None:
                require_strong_etag(resp.get("ETag"), clean, if_match)
        except CatalogError:
            body.close()
            raise
        if stream:
            return body
        try:
            return body.read()
        finally:
            body.close()

    def get_bytes(
        self,
        key: str,
        *,
        byte_range: tuple[int, int] | None = None,
        if_match: str | None = None,
    ) -> bytes:
        return bytes(self.read_object(key, byte_range=byte_range, if_match=if_match, stream=False))

    def put_object(
        self,
        key: str,
        body: bytes | BinaryIO,
        *,
        content_type: str = "application/octet-stream",
        cache_control: str | None = None,
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> dict[str, Any]:
        clean = key.lstrip("/")
        kwargs: dict[str, Any] = {
            "Bucket": self.bucket,
            "Key": clean,
            "Body": body,
            "ContentType": content_type,
        }
        if cache_control is not None:
            kwargs["CacheControl"] = cache_control
        if if_match is not None:
            kwargs["IfMatch"] = if_match
        if if_none_match:
            kwargs["IfNoneMatch"] = "*"
        try:
            resp = self._client().put_object(**kwargs)
        except ClientError as exc:
            if _is_precondition_error(exc):
                raise CatalogError(
                    "CATALOG-REMOTE-CONFLICT",
                    f"R2 conditional PUT precondition failed for {clean!r}",
                ) from exc
            raise CatalogError("CATALOG-STORAGE-IO", f"R2 put_object {clean!r} failed: {exc}") from exc
        out: dict[str, Any] = {
            "key": clean,
            "etag": resp.get("ETag"),
        }
        if isinstance(body, (bytes, bytearray, memoryview)):
            raw = bytes(body)
            out["sha256"] = sha256(raw).hexdigest()
            out["bytes"] = len(raw)
        return out

    def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> dict[str, Any]:
        return self.put_object(
            key,
            bytes(data),
            content_type=content_type,
            if_match=if_match,
            if_none_match=if_none_match,
        )

    def put_file(
        self,
        key: str,
        file_path: Path | str,
        *,
        content_type: str = "application/octet-stream",
        cache_control: str | None = None,
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> dict[str, Any]:
        """Stream a local file to R2 without loading the full payload into RAM."""
        path = Path(file_path)
        size = path.stat().st_size
        if size <= _SINGLE_PUT_LIMIT_BYTES:
            with path.open("rb") as fh:
                res = self.put_object(
                    key,
                    fh,
                    content_type=content_type,
                    cache_control=cache_control,
                    if_match=if_match,
                    if_none_match=if_none_match,
                )
            res["bytes"] = size
            return res
        clean = key.lstrip("/")
        if if_none_match or if_match is not None:
            # upload_file cannot pass preconditions to CompleteMultipartUpload. A HEAD check
            # followed by an unconditional upload could overwrite another writer's snapshot.
            raise CatalogError(
                "CATALOG-STORAGE-IO", f"Conditional multipart upload is unavailable for {clean!r}"
            )
        extra_args: dict[str, Any] = {"ContentType": content_type}
        if cache_control is not None:
            extra_args["CacheControl"] = cache_control
        self._client().upload_file(str(path), self.bucket, clean, ExtraArgs=extra_args)
        head = self.head_object(clean)
        return {"key": clean, "etag": head.get("etag"), "bytes": size}

    def copy_object(
        self,
        source_key: str,
        dest_key: str,
        *,
        source_bucket: str | None = None,
        source_if_match: str | None = None,
        if_none_match: bool = False,
        content_type: str | None = None,
        cache_control: str | None = None,
    ) -> dict[str, Any]:
        src_bkt = (source_bucket or self.bucket).strip()
        src_clean = source_key.lstrip("/")
        dst_clean = dest_key.lstrip("/")
        kwargs: dict[str, Any] = {
            "Bucket": self.bucket,
            "Key": dst_clean,
            "CopySource": {"Bucket": src_bkt, "Key": src_clean},
        }
        if source_if_match is not None:
            kwargs["CopySourceIfMatch"] = require_strong_etag(source_if_match, src_clean)
        if if_none_match:
            kwargs["IfNoneMatch"] = "*"
        if content_type is not None or cache_control is not None:
            kwargs["MetadataDirective"] = "REPLACE"
            if content_type is not None:
                kwargs["ContentType"] = content_type
            if cache_control is not None:
                kwargs["CacheControl"] = cache_control
        try:
            resp = self._client().copy_object(**kwargs)
        except ParamValidationError as exc:
            # Older botocore models lack destination conditions on CopyObject.
            raise CatalogError("CATALOG-COPY-UNSUPPORTED", str(exc)) from exc
        except ClientError as exc:
            if _s3_error_code(exc) in {"NotImplemented", "UnsupportedHeader", "InvalidRequest"}:
                raise CatalogError("CATALOG-COPY-UNSUPPORTED", str(exc)) from exc
            if _is_precondition_error(exc):
                raise CatalogError(
                    "CATALOG-REMOTE-CONFLICT",
                    f"Copy condition failed for {src_clean!r}. Reinspect before retrying.",
                ) from exc
            if _is_missing_error(exc):
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Copy source {src_clean!r} not found") from exc
            raise CatalogError(
                "CATALOG-STORAGE-IO",
                f"R2 copy_object {src_clean!r} -> {dst_clean!r} failed: {exc}",
            ) from exc
        copy_res = resp.get("CopyObjectResult") or {}
        return {
            "key": dst_clean,
            "etag": copy_res.get("ETag"),
        }

    def list_objects(self, prefix: str = "") -> list[dict[str, Any]]:
        clean_prefix = prefix.lstrip("/")
        client = self._client()
        token: str | None = None
        items: list[dict[str, Any]] = []
        while True:
            kwargs: dict[str, Any] = {"Bucket": self.bucket, "Prefix": clean_prefix}
            if token:
                kwargs["ContinuationToken"] = token
            resp = client.list_objects_v2(**kwargs)
            for obj in resp.get("Contents") or ():
                items.append({
                    "key": obj["Key"],
                    "size": int(obj["Size"]),
                    "etag": obj.get("ETag"),
                    "last_modified": obj.get("LastModified"),
                })
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
            if not token:
                break
        return items

    def delete_objects(self, keys: Sequence[str]) -> list[str]:
        clean_keys = [k.lstrip("/") for k in keys if k and k.lstrip("/")]
        if not clean_keys:
            return []
        client = self._client()
        deleted: list[str] = []
        for idx in range(0, len(clean_keys), 1000):
            batch = clean_keys[idx : idx + 1000]
            resp = client.delete_objects(
                Bucket=self.bucket,
                Delete={"Objects": [{"Key": k} for k in batch], "Quiet": False},
            )
            errors = resp.get("Errors") or []
            if errors:
                raise CatalogError("CATALOG-STORAGE-IO", f"R2 delete_objects failed: {errors!r}")
            for entry in resp.get("Deleted") or ():
                if "Key" in entry:
                    deleted.append(entry["Key"])
        return deleted


class UpstreamHttpStorageAdapter:
    """Read-only HTTP(S) ObjectStoragePort for credential-free dry-run schema parity verification."""

    thread_safe = True

    def __init__(
        self,
        base_url: str,
        *,
        url_by_key: Mapping[str, str] | None = None,
        allow_insecure_http: bool = False,
        user_agent: str = USER_AGENT,
        timeout: float = 30.0,
    ) -> None:
        self.base_url = _validate_external_http_url(
            base_url, allow_insecure_http=allow_insecure_http
        ).rstrip("/")
        self.url_by_key = dict(url_by_key or {})
        self.allow_insecure_http = allow_insecure_http
        self.user_agent = user_agent
        self.timeout = timeout
        self._head_cache: dict[str, dict[str, Any]] = {}
        self._lock = threading.Lock()

    def _url_for(self, key: str) -> str:
        clean = key.lstrip("/")
        if clean in self.url_by_key:
            return self.url_by_key[clean]
        return urljoin(self.base_url + "/", clean)

    def head_object(self, key: str) -> dict[str, Any]:
        clean = key.lstrip("/")
        with self._lock:
            cached = self._head_cache.get(clean)
        if cached is not None:
            return dict(cached)
        meta = _http_head_object(
            self._url_for(clean),
            user_agent=self.user_agent,
            timeout=self.timeout,
            allow_insecure_http=self.allow_insecure_http,
        )
        if meta is None:
            raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object {clean!r} returned 404")
        res = {
            "key": clean,
            "etag": meta.get("etag"),
            "size": meta["size"],
            "content_type": meta.get("content_type"),
            "contentType": meta.get("content_type"),
            "last_modified": meta.get("last_modified"),
        }
        with self._lock:
            self._head_cache[clean] = res
        return dict(res)

    def get_bytes(
        self,
        key: str,
        *,
        byte_range: tuple[int, int] | None = None,
        if_match: str | None = None,
    ) -> bytes:
        clean = key.lstrip("/")
        url = self._url_for(clean)
        if byte_range is not None:
            start, end_inclusive = byte_range
            head = self.head_object(clean)
            require_strong_etag(head.get("etag"), clean, if_match)
            reader = HttpRangeParquetReader(
                url,
                expected_byte_size=head["size"],
                etag=head.get("etag"),
                tail_preload_bytes=min(65536, head["size"]),
                allow_insecure_http=self.allow_insecure_http,
                user_agent=self.user_agent,
                timeout=self.timeout,
            )
            reader.seek(start)
            return reader.read(end_inclusive - start + 1)

        import urllib.error
        import urllib.request

        from .upstream import _urlopen_with_retry

        etag = require_strong_etag(self.head_object(clean).get("etag"), clean, if_match)
        headers = {
            "User-Agent": self.user_agent,
            "Connection": "close",
            "Accept-Encoding": "identity",
            "If-Match": etag,
        }
        try:
            with _urlopen_with_retry(
                lambda: urllib.request.Request(url, method="GET", headers=headers),
                timeout=self.timeout,
            ) as resp:
                response_etag(resp.headers, url, etag)
                return resp.read()
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object {clean!r} not found") from exc
            raise CatalogError("CATALOG-STORAGE-IO", f"GET {url} failed with HTTP {exc.code}") from exc
