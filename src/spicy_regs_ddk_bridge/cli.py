"""CLI and runner for spicy-regs-ddk-bridge (--dry-run, --publish, --verify-live)."""

from __future__ import annotations

import argparse
import inspect
import json
import os
import sys
import urllib.error
from collections.abc import Callable, Iterable, Mapping, Sequence
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import urljoin, urlsplit

from ddk.catalog_access import CatalogError
from ddk.documents import parse_json
from ddk.publication import (
    ExpectedPointer,
    ExternalParquetObjectSpec,
    ExternalTableSpec,
    RemoteDestination,
    _build_anonymous_http_fetcher,
    _no_redirect_http_get,
    build_external_generation_bundle,
    dry_run_remote_publication,
    publish_and_verify_remote_publication,
    verify_http_consumer_readback,
)

from . import publisher_terms
from .contracts import build_odcs_contract, build_spicyregs_relationships
from .r2_store import R2ObjectStore, UpstreamHttpStorageAdapter
from .snapshots import (
    SyncedSnapshot,
    load_snapshot_state,
    prune_expired_snapshots,
    record_release_in_state,
    restore_prior_snapshot_probe,
    save_snapshot_state,
    sync_snapshots,
)
from .tables import DERIVATIONS, READ_PRESETS, SOURCES, TABLES_BY_NAME, resolve_selected_tables
from .upstream import (
    DEFAULT_UPSTREAM_BASE_URL,
    USER_AGENT,
    UpstreamProbe,
    discover_upstream_tables,
    load_descriptions,
)

DEFAULT_DATASET_ID = "civictechdc-spicy-regs"
DEFAULT_POINTER_KEY = "ddk-catalogs/civictechdc-spicy-regs/current.json"
DEFAULT_OWNED_PREFIX = "ddk-catalogs/civictechdc-spicy-regs"


def _filter_supported_kwargs(fn: Callable[..., Any], **kwargs: Any) -> dict[str, Any]:
    params = inspect.signature(fn).parameters
    return {k: v for k, v in kwargs.items() if k in params}


def _resolve_destination_parts(
    *,
    owned_prefix: str,
    pointer_key: str,
    public_base_url: str,
    is_publish: bool,
    bucket_override: str | None = None,
) -> tuple[RemoteDestination, str, str, str]:
    raw_owned = (owned_prefix or DEFAULT_OWNED_PREFIX).strip()
    if raw_owned.startswith("s3://"):
        parsed = urlsplit(raw_owned)
        bucket = parsed.netloc
        prefix_rel = parsed.path.strip("/")
        if not bucket or not prefix_rel:
            raise ValueError(f"--owned-prefix s3:// URI must include bucket and prefix: {raw_owned!r}")
        s3_owned = f"s3://{bucket}/{prefix_rel}"
    else:
        prefix_rel = raw_owned.strip("/")
        if not prefix_rel:
            raise ValueError("--owned-prefix must be non-empty")
        bucket = (bucket_override or os.environ.get("R2_BUCKET") or "dry-run").strip()
        s3_owned = f"s3://{bucket}/{prefix_rel}"

    release_prefix = f"{prefix_rel}/releases"
    snapshot_prefix = f"{prefix_rel}/snapshots"
    snapshot_state_key = f"{prefix_rel}/snapshot-state.json"

    props: dict[str, str] = {"public_base_url": public_base_url.rstrip("/")}
    secret_env: dict[str, str] = {}
    if is_publish:
        acct = (os.environ.get("R2_ACCOUNT_ID") or "").strip()
        endpoint = (os.environ.get("R2_ENDPOINT_URL") or "").strip()
        if endpoint:
            props["endpoint"] = endpoint
        elif acct:
            props["endpoint"] = f"https://{acct}.r2.cloudflarestorage.com"
        props["region"] = "auto"
        props["provider"] = "cloudflare-r2"
        secret_env = {
            "access_key_id": "R2_ACCESS_KEY_ID",
            "secret_access_key": "R2_SECRET_ACCESS_KEY",
        }

    dest = RemoteDestination(
        owned_prefix=s3_owned,
        properties=props,
        secret_env=secret_env,
        release_prefix=release_prefix,
        pointer_key=pointer_key.lstrip("/"),
    )
    return dest, bucket, snapshot_prefix, snapshot_state_key


def _deterministic_observed_at(timestamps: Sequence[str | None]) -> str:
    valid = [t for t in timestamps if isinstance(t, str) and t.strip()]
    return max(valid) if valid else "1970-01-01T00:00:00Z"


def _proxy_blocks_ddk_https_range(urls: Sequence[str]) -> bool:
    has_proxy = bool(os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy"))
    return has_proxy and any(u.startswith("https://") for u in urls)


def _fetch_http_live_pointer(
    public_base_url: str,
    pointer_key: str,
    *,
    allow_insecure_http: bool,
    user_agent: str,
) -> tuple[bytes | None, str | None]:
    url = urljoin(public_base_url.rstrip("/") + "/", pointer_key.lstrip("/"))
    try:
        raw, etag = _no_redirect_http_get(
            url, allow_insecure_http=allow_insecure_http, user_agent=user_agent
        )
        return raw, etag
    except CatalogError as exc:
        if exc.code == "CATALOG-REMOTE-IO" and "HTTP 404" in str(exc):
            return None, None
        raise
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None, None
        raise


def _fetch_store_live_pointer(store: Any, pointer_key: str) -> tuple[bytes | None, str | None]:
    try:
        head = store.head_object(pointer_key)
        raw = store.get_bytes(pointer_key)
        return raw, head.get("etag")
    except CatalogError as exc:
        if exc.code == "CATALOG-OBJECT-MISSING":
            return None, None
        raise


def _resolve_cas_prior(
    expect_prior_arg: str,
    *,
    live_bytes: bytes | None,
    live_etag: str | None,
) -> tuple[Any, ExpectedPointer]:
    raw_arg = (expect_prior_arg or "auto").strip()
    low = raw_arg.lower()
    if low == "none":
        if live_bytes is not None:
            raise CatalogError(
                "CATALOG-PUBLICATION-PRIOR",
                "Expected absent live pointer ('none'), but live pointer already exists",
            )
        return None, ExpectedPointer.absent()
    if low == "auto":
        if live_bytes is None:
            return None, ExpectedPointer.absent()
        live_doc = parse_json(live_bytes)
        live_rel = live_doc.get("release_id") if isinstance(live_doc, Mapping) else None
        if not isinstance(live_rel, str) or not live_rel:
            raise CatalogError("CATALOG-PUBLICATION-PRIOR", "Live pointer JSON missing release_id")
        if not isinstance(live_etag, str) or not live_etag:
            raise CatalogError("CATALOG-PUBLICATION-PRIOR", "Live pointer missing strong ETag")
        return live_rel, ExpectedPointer.present(
            live_etag, sha256(live_bytes).hexdigest(), len(live_bytes)
        )
    # Explicit 64-hex prior release ID
    if live_bytes is None:
        raise CatalogError(
            "CATALOG-PUBLICATION-PRIOR",
            f"Expected live release {raw_arg!r}, but live pointer is absent",
        )
    live_doc = parse_json(live_bytes)
    live_rel = live_doc.get("release_id") if isinstance(live_doc, Mapping) else None
    if not isinstance(live_rel, str) or not live_rel:
        raise CatalogError("CATALOG-PUBLICATION-PRIOR", "Live pointer JSON missing release_id")
    if live_rel != raw_arg:
        raise CatalogError(
            "CATALOG-PUBLICATION-PRIOR",
            f"Expected live release {raw_arg!r}, but live pointer is at {live_rel!r}",
        )
    if not isinstance(live_etag, str) or not live_etag:
        raise CatalogError("CATALOG-PUBLICATION-PRIOR", "Live pointer missing strong ETag")
    return raw_arg, ExpectedPointer.present(live_etag, sha256(live_bytes).hexdigest(), len(live_bytes))


def _build_composite_bundle_fetcher(
    bundle: Any,
    *,
    public_base_url: str,
    allow_insecure_http: bool,
    user_agent: str,
) -> Callable[[str], tuple[bytes, str | None]]:
    """Serve staged catalog/manifest artifacts from memory while hitting live HTTP for Parquet URLs."""
    staged: dict[str, bytes] = {
        bundle.destination.pointer_key: bundle.plan.pointer_bytes,
    }
    for art in bundle.plan.publish_command.get("catalog_artifacts", ()):
        if "bytes_base64" in art:
            import base64

            staged[art["remote_key"]] = base64.b64decode(art["bytes_base64"])
        elif "path" in art:
            staged[art["remote_key"]] = Path(art["path"]).read_bytes()

    http_fetcher = _build_anonymous_http_fetcher(
        public_base_url,
        allow_insecure_http=allow_insecure_http,
        user_agent=user_agent,
    )

    def _fetch(rel_key: str) -> tuple[bytes, str | None]:
        clean = rel_key.lstrip("/")
        if clean in staged:
            raw = staged[clean]
            return raw, f'"{sha256(raw).hexdigest()}"'
        return http_fetcher(clean)

    def _head(rel_key: str) -> dict[str, Any]:
        clean = rel_key.lstrip("/")
        if clean in staged:
            raw = staged[clean]
            return {
                "status": 200,
                "size": len(raw),
                "etag": f'"{sha256(raw).hexdigest()}"',
                "content_type": "application/json",
            }
        return http_fetcher.head_object(clean)

    setattr(_fetch, "fetch_url", http_fetcher.fetch_url)
    setattr(_fetch, "head_object", _head)
    setattr(_fetch, "head_url", http_fetcher.head_url)
    setattr(_fetch, "user_agent", user_agent)
    setattr(_fetch, "thread_safe", True)
    return _fetch


def _active_prior_comment_agencies(
    state: Mapping[str, Any],
    *,
    live_release_id: str | None,
) -> list[str]:
    """Return active comment agencies strictly from the live/latest recorded release when present."""
    prior_objects = dict(state.get("objects") or {})
    agency_by_snap: dict[str, str] = {}
    for entry in prior_objects.values():
        if not isinstance(entry, Mapping) or entry.get("table_name") != "comments":
            continue
        pvals = entry.get("partition_values")
        snap_key = entry.get("snapshot_key")
        if not isinstance(pvals, Mapping) or not isinstance(snap_key, str) or not snap_key.strip():
            continue
        agency = str(pvals.get("agency_code") or "").strip()
        if agency:
            agency_by_snap[snap_key.lstrip("/")] = agency

    releases = [r for r in (state.get("releases") or ()) if isinstance(r, Mapping)]
    if not releases:
        return sorted(set(agency_by_snap.values()))

    chosen: Mapping[str, Any] | None = None
    if isinstance(live_release_id, str) and live_release_id:
        for entry in reversed(releases):
            if entry.get("release_id") == live_release_id:
                chosen = entry
                break
    if chosen is None:
        for entry in reversed(releases):
            snap_keys = {
                k.lstrip("/") for k in (entry.get("snapshot_keys") or ()) if isinstance(k, str)
            }
            if snap_keys & set(agency_by_snap):
                chosen = entry
                break
    if chosen is None:
        return []
    active_keys = {k.lstrip("/") for k in (chosen.get("snapshot_keys") or ()) if isinstance(k, str)}
    return sorted({agency_by_snap[k] for k in active_keys if k in agency_by_snap})


def _summarize_tables(probes_by_table: Mapping[str, list[UpstreamProbe]]) -> dict[str, dict[str, Any]]:
    summary: dict[str, dict[str, Any]] = {}
    for tname, plist in probes_by_table.items():
        summary[tname] = {
            "rows": sum(p.rows for p in plist),
            "byte_size": sum(p.size for p in plist),
            "partitions": len(plist),
            "columns": list(plist[0].arrow_schema.names),
            "sample_footer_sha256": plist[0].footer_sha256,
        }
    return summary


def _build_external_tables(
    selected: Sequence[Any],
    *,
    probes_by_table: Mapping[str, list[UpstreamProbe]],
    descriptions: Mapping[str, Mapping[str, Any]],
    mirror_snapshots: bool,
    synced_by_upstream: Mapping[str, SyncedSnapshot] | None = None,
    public_base_url: str | None = None,
    provisional_dry_run_digests: bool = False,
    allow_insecure_http: bool = False,
) -> tuple[dict[str, dict[str, Any]], list[ExternalTableSpec], list[str], dict[str, str]]:
    """Construct ODCS contracts + ExternalTableSpec objects for live_external or pinned mode."""
    contracts_by_table: dict[str, dict[str, Any]] = {}
    external_tables: list[ExternalTableSpec] = []
    member_urls: list[str] = []
    url_by_key: dict[str, str] = {}
    source_mode = "pinned" if mirror_snapshots else "live_external"

    for spec in selected:
        plist = probes_by_table.get(spec.name)
        if not plist:
            continue
        contract = build_odcs_contract(
            spec,
            plist[0].arrow_schema,
            table_doc=descriptions.get(spec.name),
        )
        contracts_by_table[spec.name] = contract
        members: list[ExternalParquetObjectSpec] = []
        for idx, probe in enumerate(plist):
            out_name = probe.table_name if len(plist) == 1 else f"{probe.table_name}__{idx}"
            if mirror_snapshots and synced_by_upstream is not None:
                synced = synced_by_upstream[probe.upstream_key]
                assert public_base_url is not None
                m_url = urljoin(public_base_url.rstrip("/") + "/", synced.snapshot_key.lstrip("/"))
                remote_key = synced.snapshot_key
                m_sha256: str | None = synced.sha256
                m_blake3: str | None = synced.blake3
                m_md5: str | None = synced.md5
                m_footer: str | None = synced.footer_sha256
                m_etag: str | None = None
                m_size: int | None = synced.size
                m_rows: int | None = synced.rows
            elif mirror_snapshots and provisional_dry_run_digests:
                m_url = probe.url
                remote_key = probe.upstream_key
                m_sha256 = sha256(
                    f"dry-run:{probe.upstream_key}:{probe.etag}:{probe.size}:{probe.footer_sha256}".encode()
                ).hexdigest()
                m_blake3 = None
                m_md5 = None
                m_footer = probe.footer_sha256
                m_etag = probe.etag
                m_size = probe.size
                m_rows = probe.rows
            else:
                m_url = probe.url
                remote_key = probe.upstream_key
                m_sha256 = None
                m_blake3 = None
                m_md5 = None
                m_footer = None
                m_etag = None
                m_size = probe.size
                m_rows = probe.rows

            member_urls.append(m_url)
            url_by_key[remote_key] = m_url
            url_by_key[probe.upstream_key] = probe.url
            members.append(
                ExternalParquetObjectSpec(
                    table_name=spec.name,
                    remote_key=remote_key,
                    url=m_url,
                    sha256=m_sha256,
                    blake3=m_blake3,
                    md5=m_md5,
                    footer_sha256=m_footer,
                    etag=m_etag,
                    size=m_size,
                    rows=m_rows,
                    partition_values=probe.partition_values,
                    output_name=out_name,
                    allow_insecure_http=allow_insecure_http,
                )
            )
        # The newest file's upload time says when the table was published, not when its source last changed.
        published_at = max((probe.last_modified for probe in plist if probe.last_modified), default=None)
        external_tables.append(
            ExternalTableSpec(
                table_name=spec.name,
                contract=contract,
                members=tuple(members),
                partition_keys=spec.partition_keys,
                source_mode=source_mode,
                title=spec.title,
                description=spec.description,
                normalize_arrow_encodings=True,
                check_column_order=True,
                role=spec.role,
                origin=spec.origin,
                layer=spec.layer,
                row_meaning=spec.row_meaning,
                dates={"publishedAt": published_at} if published_at else None,
            )
        )

    return contracts_by_table, external_tables, member_urls, url_by_key


def _catalog_read_options(contracts_by_table: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "derivations": [
            edge for edge in DERIVATIONS
            if edge["upstream"] in contracts_by_table and edge["downstream"] in contracts_by_table
        ],
        "read_presets": [preset for preset in READ_PRESETS if preset["dataset"] in contracts_by_table],
        "extensions": publisher_terms.granted_extensions(
            _publisher_discovery(contracts_by_table), f"urn:ddk:project:{DEFAULT_DATASET_ID}", "1.0.0"
        ),
    }


def _publisher_discovery(table_names: Iterable[str]) -> dict[str, Any]:
    """Name each table's original sources. DDK adds the contract that each record belongs to."""
    return publisher_terms.apply_terms(
        [
            {
                "target": {"kind": "dataset", "dataset": name.replace("_", "-")},
                "publishers": [
                    {"name": SOURCES[key][0], "url": SOURCES[key][1]} for key in TABLES_BY_NAME[name].sources
                ],
            }
            for name in table_names
        ]
    )


def _build_spicyregs_product(
    contracts_by_table: Mapping[str, Mapping[str, Any]],
    *,
    version: str = "1.0.0",
) -> dict[str, Any]:
    """Construct the ODPS v1.1.0 DataProduct descriptor for Civic Tech DC SpicyRegs."""
    output_ports = []
    for table_name, contract in contracts_by_table.items():
        alias = table_name.replace("_", "-")
        output_ports.append({
            "name": alias,
            "version": str(contract.get("version") or version),
            "contractId": str(contract.get("id") or f"urn:ddk:contract:civictechdc-spicy-regs:{table_name}"),
        })
    return {
        "apiVersion": "v1.1.0",
        "kind": "DataProduct",
        "id": "urn:civictechdc:product:spicyregs",
        "name": "SpicyRegs",
        "version": version,
        "status": "active",
        "domain": "rulemaking",
        "description": {
            "purpose": (
                "Zero-copy DDK catalog and Apache Iceberg v2 bridge over public "
                "civictechdc/spicy-regs Parquet tables at https://data.spicy-regs.dev."
            ),
        },
        "outputPorts": output_ports,
    }


def run_dry_run(
    *,
    tables: str = "all",
    max_comment_agencies: int | None = None,
    upstream_base_url: str = DEFAULT_UPSTREAM_BASE_URL,
    public_base_url: str | None = None,
    descriptions_path: Path | str | None = None,
    pointer_key: str = DEFAULT_POINTER_KEY,
    owned_prefix: str = DEFAULT_OWNED_PREFIX,
    expect_prior_release_id: str = "auto",
    mirror_snapshots: bool = False,
    max_workers: int = 8,
    allow_insecure_http: bool = False,
    user_agent: str = USER_AGENT,
) -> dict[str, Any]:
    """Run a credential-free read-only dry-run against upstream Parquet footers and live objects."""
    selected = resolve_selected_tables(tables)
    eff_public_base = (
        public_base_url
        or os.environ.get("R2_PUBLIC_URL")
        or upstream_base_url
    ).rstrip("/")
    dest, _bucket, _snap_prefix, _state_key = _resolve_destination_parts(
        owned_prefix=owned_prefix,
        pointer_key=pointer_key,
        public_base_url=eff_public_base,
        is_publish=False,
    )

    probes_by_table, warnings = discover_upstream_tables(
        selected,
        base_url=upstream_base_url,
        max_comment_agencies=max_comment_agencies,
        max_workers=max_workers,
        allow_insecure_http=allow_insecure_http,
        user_agent=user_agent,
    )
    descriptions = load_descriptions(
        descriptions_path=descriptions_path,
        warnings=warnings,
        allow_insecure_http=allow_insecure_http,
        user_agent=user_agent,
    )

    contracts_by_table, external_tables, all_urls, url_by_key = _build_external_tables(
        selected,
        probes_by_table=probes_by_table,
        descriptions=descriptions,
        mirror_snapshots=mirror_snapshots,
        provisional_dry_run_digests=mirror_snapshots,
        allow_insecure_http=allow_insecure_http,
    )
    all_timestamps = [
        probe.last_modified
        for spec in selected
        for probe in probes_by_table.get(spec.name, ())
    ]

    upstream_storage = UpstreamHttpStorageAdapter(
        upstream_base_url,
        url_by_key=url_by_key,
        allow_insecure_http=allow_insecure_http,
        user_agent=user_agent,
    )
    live_bytes, live_etag = _fetch_http_live_pointer(
        eff_public_base,
        dest.pointer_key,
        allow_insecure_http=allow_insecure_http,
        user_agent=user_agent,
    )
    exp_prior, exp_pointer = _resolve_cas_prior(
        expect_prior_release_id, live_bytes=live_bytes, live_etag=live_etag
    )
    observed_at = _deterministic_observed_at(all_timestamps)
    proxy_blocks = _proxy_blocks_ddk_https_range(all_urls)
    # In cross-origin zero-copy mode, ddk.publication reads external URLs directly via
    # _HttpRangeParquetFile unless storage owns them cleanly via eff_public_base.
    # A mirrored rehearsal downloads nothing, so its file digests are placeholders, and DDK would refuse
    # a file it reads whole. The publish itself checks the real digests and schemas.
    bundle_verify_parity = not mirror_snapshots and (
        not proxy_blocks or eff_public_base == upstream_base_url.rstrip("/")
    )

    with TemporaryDirectory(prefix="spicy-ddk-dryrun-") as tmp_dir:
        tmp_root = Path(tmp_dir)
        product = _build_spicyregs_product(contracts_by_table)
        relationships = build_spicyregs_relationships(contracts_by_table)
        bundle = build_external_generation_bundle(
            tables=external_tables,
            destination=dest,
            output_dir=tmp_root / "catalog",
            bundle_dir=tmp_root / "bundle",
            dataset=DEFAULT_DATASET_ID,
            product=product,
            relationships=relationships,
            **_catalog_read_options(contracts_by_table),
            expected_pointer=exp_pointer,
            expected_prior_release_id=exp_prior,
            observed_at=observed_at,
            audience="public",
            verify_schema_parity=bundle_verify_parity,
            storage=upstream_storage,
            allow_insecure_http=allow_insecure_http,
            user_agent=user_agent,
            **_filter_supported_kwargs(build_external_generation_bundle, max_workers=max_workers),
        )
        publisher_terms.check_disclosure(bundle.catalog_dir)
        dry_receipt = dry_run_remote_publication(
            bundle,
            destination=dest,
            live_pointer_bytes=live_bytes,
            live_pointer_etag=live_etag,
            expected_prior_release_id=exp_prior,
            verify_schema_parity=False,
            verify_member_bytes=False,
            allow_insecure_http=allow_insecure_http,
            **_filter_supported_kwargs(dry_run_remote_publication, max_workers=max_workers),
        )
        composite_fetch = _build_composite_bundle_fetcher(
            bundle,
            public_base_url=eff_public_base,
            allow_insecure_http=allow_insecure_http,
            user_agent=user_agent,
        )
        readback = verify_http_consumer_readback(
            composite_fetch,
            dest,
            staged_pointer_bytes=bundle.plan.pointer_bytes,
            expected_release_id=bundle.release_id,
            expected_lock_sha256=bundle.lock_sha256,
            verify_member_bytes=False,
            verify_member_head=not proxy_blocks,
            allow_insecure_http=allow_insecure_http,
            declared_schemas=None if proxy_blocks or mirror_snapshots else contracts_by_table,
            schema_readback_mode="range",
            user_agent=user_agent,
            **_filter_supported_kwargs(verify_http_consumer_readback, max_workers=max_workers),
        )

    table_summary = _summarize_tables(probes_by_table)
    source_mode = "pinned" if mirror_snapshots else "live_external"
    return {
        "action": "dry-run",
        "status": "ok",
        "dataset": DEFAULT_DATASET_ID,
        "source_mode": source_mode,
        "mirror_snapshots": mirror_snapshots,
        "release_id": bundle.release_id,
        "observed_at": observed_at,
        "digest_mode": "provisional-dry-run" if mirror_snapshots else "live-external-zero-copy",
        "upstream_base_url": upstream_base_url.rstrip("/"),
        "public_base_url": eff_public_base,
        "pointer_key": dest.pointer_key,
        "lock_sha256": bundle.lock_sha256,
        "catalog_sha256": bundle.catalog_sha256,
        "relationship_count": len(relationships),
        "schema_parity_count": len(bundle.schema_parity),
        "verified_members_count": len(readback["verified_members"]),
        "dry_run_objects_written": dry_receipt["objects_written"],
        "readback_bytes": readback["public_bytes_read"],
        "range_schema_verification": (
            "storage-urllib-range (ddk _HttpRangeParquetFile skipped under HTTPS_PROXY)"
            if proxy_blocks
            else "storage-and-http-range"
        ),
        "total_rows": sum(info["rows"] for info in table_summary.values()),
        "total_bytes": sum(info["byte_size"] for info in table_summary.values()),
        "tables": table_summary,
        "warnings": warnings,
    }


def run_publish(
    *,
    tables: str = "all",
    max_comment_agencies: int | None = None,
    upstream_base_url: str = DEFAULT_UPSTREAM_BASE_URL,
    public_base_url: str | None = None,
    descriptions_path: Path | str | None = None,
    pointer_key: str = DEFAULT_POINTER_KEY,
    owned_prefix: str = DEFAULT_OWNED_PREFIX,
    expect_prior_release_id: str = "auto",
    mirror_snapshots: bool = False,
    retain_releases: int = 5,
    min_age_hours: float = 24.0,
    same_bucket_copy: bool = False,
    max_workers: int = 8,
    allow_insecure_http: bool = False,
    user_agent: str = USER_AGENT,
    store: Any | None = None,
) -> dict[str, Any]:
    """Publish DDK catalog via CAS (zero-copy live_external by default, or ETag snapshots if opted in)."""
    eff_public_base = (public_base_url or os.environ.get("R2_PUBLIC_URL") or "").strip().rstrip("/")
    if not eff_public_base:
        raise ValueError("--publish requires --public-base-url or R2_PUBLIC_URL")

    selected = resolve_selected_tables(tables)
    dest, bucket, snapshot_prefix, snapshot_state_key = _resolve_destination_parts(
        owned_prefix=owned_prefix,
        pointer_key=pointer_key,
        public_base_url=eff_public_base,
        is_publish=True,
        bucket_override=getattr(store, "bucket", None),
    )
    eff_store = store if store is not None else R2ObjectStore(bucket=bucket)

    preserved_refusals: list[dict[str, Any]] = []
    if mirror_snapshots:
        state, state_etag = load_snapshot_state(eff_store, snapshot_state_key)
        prior_objects = dict(state.get("objects") or {})
        initial_live_bytes, _initial_live_etag = _fetch_store_live_pointer(eff_store, dest.pointer_key)
        initial_live_rel: str | None = None
        if initial_live_bytes is not None:
            initial_live_doc = parse_json(initial_live_bytes)
            if isinstance(initial_live_doc, Mapping) and isinstance(
                initial_live_doc.get("release_id"), str
            ):
                initial_live_rel = initial_live_doc["release_id"]
        prior_comment_agencies = _active_prior_comment_agencies(
            state, live_release_id=initial_live_rel
        )

        def _refusal_fallback(
            upstream_key: str,
            http_status: int,
            error_message: str,
            stage: str,
        ) -> tuple[UpstreamProbe, dict[str, Any], str] | None:
            return restore_prior_snapshot_probe(
                upstream_key,
                prior_objects.get(upstream_key),
                store=eff_store,
                http_status=http_status,
                error_message=error_message,
                stage=stage,
            )

        probes_by_table, warnings = discover_upstream_tables(
            selected,
            base_url=upstream_base_url,
            max_comment_agencies=max_comment_agencies,
            max_workers=max_workers,
            allow_insecure_http=allow_insecure_http,
            user_agent=user_agent,
            refusal_fallback=_refusal_fallback,
            prior_comment_agencies=prior_comment_agencies,
            refusals=preserved_refusals,
        )
        preserved_upstream_keys = {str(r["upstream_key"]) for r in preserved_refusals}
    else:
        state, state_etag, next_state = {}, None, {}
        preserved_upstream_keys = set()
        probes_by_table, warnings = discover_upstream_tables(
            selected,
            base_url=upstream_base_url,
            max_comment_agencies=max_comment_agencies,
            max_workers=max_workers,
            allow_insecure_http=allow_insecure_http,
            user_agent=user_agent,
        )

    descriptions = load_descriptions(
        descriptions_path=descriptions_path,
        warnings=warnings,
        allow_insecure_http=allow_insecure_http,
        user_agent=user_agent,
    )

    all_probes = [probe for spec in selected for probe in probes_by_table.get(spec.name, ())]
    if mirror_snapshots:
        synced_list, next_state = sync_snapshots(
            all_probes,
            store=eff_store,
            state=state,
            snapshot_prefix=snapshot_prefix,
            same_bucket_copy=same_bucket_copy,
            max_workers=max_workers,
            user_agent=user_agent,
            preserved_upstream_keys=preserved_upstream_keys,
            refusals=preserved_refusals,
            warnings=warnings,
        )
        synced_by_upstream = {s.probe.upstream_key: s for s in synced_list}
        # Ensure contracts, sizes, rows, and schemas reflect preserved prior snapshots after download 403s.
        for spec in selected:
            if spec.name in probes_by_table:
                probes_by_table[spec.name] = [
                    synced_by_upstream[p.upstream_key].probe for p in probes_by_table[spec.name]
                ]
        observed_at = _deterministic_observed_at([s.updated_at for s in synced_list])
    else:
        synced_list = []
        synced_by_upstream = {}
        observed_at = _deterministic_observed_at([p.last_modified for p in all_probes])

    contracts_by_table, external_tables, member_urls, _ = _build_external_tables(
        selected,
        probes_by_table=probes_by_table,
        descriptions=descriptions,
        mirror_snapshots=mirror_snapshots,
        synced_by_upstream=synced_by_upstream if mirror_snapshots else None,
        public_base_url=eff_public_base,
        allow_insecure_http=allow_insecure_http,
    )

    # Re-read live CAS pointer immediately before building/committing release
    live_bytes, live_etag = _fetch_store_live_pointer(eff_store, dest.pointer_key)
    exp_prior, exp_pointer = _resolve_cas_prior(
        expect_prior_release_id, live_bytes=live_bytes, live_etag=live_etag
    )
    proxy_blocks = _proxy_blocks_ddk_https_range(member_urls)
    verify_parity_http = mirror_snapshots or not proxy_blocks

    with TemporaryDirectory(prefix="spicy-ddk-pub-") as tmp_dir:
        tmp_root = Path(tmp_dir)
        product = _build_spicyregs_product(contracts_by_table)
        relationships = build_spicyregs_relationships(contracts_by_table)
        bundle = build_external_generation_bundle(
            tables=external_tables,
            destination=dest,
            output_dir=tmp_root / "catalog",
            bundle_dir=tmp_root / "bundle",
            dataset=DEFAULT_DATASET_ID,
            product=product,
            relationships=relationships,
            **_catalog_read_options(contracts_by_table),
            expected_pointer=exp_pointer,
            expected_prior_release_id=exp_prior,
            observed_at=observed_at,
            audience="public",
            verify_schema_parity=verify_parity_http,
            storage=eff_store,
            allow_insecure_http=allow_insecure_http,
            user_agent=user_agent,
            **_filter_supported_kwargs(build_external_generation_bundle, max_workers=max_workers),
        )

        publisher_terms.check_disclosure(bundle.catalog_dir)
        already_live = False
        if live_bytes is not None:
            try:
                live_doc = parse_json(live_bytes)
            except Exception:
                live_doc = None
            if (
                isinstance(live_doc, Mapping)
                and live_doc.get("release_id") == bundle.release_id
                and sha256(live_bytes).hexdigest() == bundle.plan.pointer_sha256
            ):
                already_live = True

        if already_live:
            fetcher = _build_anonymous_http_fetcher(
                eff_public_base, allow_insecure_http=allow_insecure_http, user_agent=user_agent
            )
            readback = verify_http_consumer_readback(
                fetcher,
                dest,
                expected_etag=live_etag,
                expected_release_id=bundle.release_id,
                expected_lock_sha256=bundle.lock_sha256,
                verify_member_bytes=False,
                verify_member_head=mirror_snapshots or not proxy_blocks,
                allow_insecure_http=allow_insecure_http,
                declared_schemas=None if proxy_blocks else contracts_by_table,
                schema_readback_mode="range",
                user_agent=user_agent,
                **_filter_supported_kwargs(verify_http_consumer_readback, max_workers=max_workers),
            )
            pub_status = "already_published"
            committed_etag = live_etag
            uploaded_catalog_keys: list[str] = []
            reused_catalog_keys: list[str] = []
        else:
            pub_res = publish_and_verify_remote_publication(
                bundle,
                storage=eff_store,
                expected_prior_release_id=exp_prior,
                verify_schema_parity=verify_parity_http,
                verify_member_bytes=False,
                declared_schemas=None if proxy_blocks else contracts_by_table,
                schema_readback_mode="range",
                allow_insecure_http=allow_insecure_http,
                user_agent=user_agent,
                **_filter_supported_kwargs(
                    publish_and_verify_remote_publication, max_workers=max_workers
                ),
            )
            pub_status = str(pub_res["status"])
            committed_etag = pub_res.get("committed_etag")
            readback = pub_res["readback"]
            uploaded_catalog_keys = list(pub_res.get("uploaded_keys") or ())
            reused_catalog_keys = list(pub_res.get("reused_keys") or ())

    if mirror_snapshots:
        active_snap_keys = [s.snapshot_key for s in synced_list]
        if not already_live or state_etag is None:
            next_state = record_release_in_state(
                next_state,
                release_id=bundle.release_id,
                snapshot_keys=active_snap_keys,
            )
            save_snapshot_state(eff_store, snapshot_state_key, next_state, prior_etag=state_etag)
        else:
            next_state = state

        prune_receipt = prune_expired_snapshots(
            eff_store,
            snapshot_prefix=snapshot_prefix,
            state=next_state,
            retain_releases=retain_releases,
            min_age_hours=min_age_hours,
            extra_protected_keys=active_snap_keys,
            dry_run=False,
        )
        reused_count = sum(1 for s in synced_list if s.reused)
        uploaded_count = sum(1 for s in synced_list if s.copy_mode == "stream-upload")
        copied_count = sum(1 for s in synced_list if s.copy_mode == "same-bucket-copy")
        mirrored_bytes = sum(s.size for s in synced_list if not s.reused)
    else:
        prune_receipt = {
            "action": "prune",
            "status": "skipped",
            "reason": "zero-copy live_external stores no Parquet snapshots",
            "deleted_keys": [],
            "deleted_count": 0,
        }
        reused_count = 0
        uploaded_count = 0
        copied_count = 0
        mirrored_bytes = 0

    table_summary = _summarize_tables(probes_by_table)
    source_mode = "pinned" if mirror_snapshots else "live_external"

    return {
        "action": "publish",
        "status": pub_status,
        "dataset": DEFAULT_DATASET_ID,
        "source_mode": source_mode,
        "mirror_snapshots": mirror_snapshots,
        "release_id": bundle.release_id,
        "committed_etag": committed_etag,
        "observed_at": observed_at,
        "public_base_url": eff_public_base,
        "pointer_key": dest.pointer_key,
        "lock_sha256": bundle.lock_sha256,
        "catalog_sha256": bundle.catalog_sha256,
        "relationship_count": len(relationships),
        "uploaded_catalog_keys": uploaded_catalog_keys,
        "reused_catalog_keys": reused_catalog_keys,
        "snapshots_total": len(synced_list),
        "snapshots_reused": reused_count,
        "snapshots_uploaded": uploaded_count,
        "snapshots_copied": copied_count,
        "parquet_bytes_mirrored": mirrored_bytes,
        "prune": prune_receipt,
        "verified_members_count": len(readback["verified_members"]),
        "total_rows": sum(info["rows"] for info in table_summary.values()),
        "total_bytes": sum(info["byte_size"] for info in table_summary.values()),
        "tables": table_summary,
        "warnings": warnings,
        "preserved_refusals": preserved_refusals,
    }


def run_verify_live(
    *,
    public_base_url: str | None = None,
    pointer_key: str = DEFAULT_POINTER_KEY,
    owned_prefix: str = DEFAULT_OWNED_PREFIX,
    max_workers: int = 8,
    allow_insecure_http: bool = False,
    user_agent: str = USER_AGENT,
) -> dict[str, Any]:
    """Read and verify the live remote pointer, frozen catalog, lock, and Parquet members anonymously."""
    eff_public_base = (public_base_url or os.environ.get("R2_PUBLIC_URL") or "").strip().rstrip("/")
    if not eff_public_base:
        raise ValueError("--verify-live requires --public-base-url or R2_PUBLIC_URL")

    dest, _bucket, _snap_prefix, _state_key = _resolve_destination_parts(
        owned_prefix=owned_prefix,
        pointer_key=pointer_key,
        public_base_url=eff_public_base,
        is_publish=False,
    )
    fetcher = _build_anonymous_http_fetcher(
        eff_public_base,
        allow_insecure_http=allow_insecure_http,
        user_agent=user_agent,
    )
    readback = verify_http_consumer_readback(
        fetcher,
        dest,
        verify_member_bytes=False,
        verify_member_head=True,
        allow_insecure_http=allow_insecure_http,
        schema_readback_mode="range",
        user_agent=user_agent,
        **_filter_supported_kwargs(verify_http_consumer_readback, max_workers=max_workers),
    )
    manifest_tables = readback["manifest"].get("logical_tables", ())
    source_modes = sorted({str(t.get("source_mode") or "pinned") for t in manifest_tables})
    return {
        "action": "verify-live",
        "status": "verified",
        "dataset": DEFAULT_DATASET_ID,
        "source_modes": source_modes,
        "release_id": readback["release_id"],
        "etag": readback["etag"],
        "lock_sha256": readback["lock_sha256"],
        "pointer_key": dest.pointer_key,
        "public_base_url": eff_public_base,
        "tables_count": len(manifest_tables),
        "verified_members_count": len(readback["verified_members"]),
        "verified_iceberg_snapshots_count": len(readback["verified_iceberg_snapshots"]),
        "public_bytes_read": readback["public_bytes_read"],
        "catalog_artifacts": sorted(readback["catalog_artifacts"]),
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="spicy-regs-ddk-bridge",
        description="Read-only DDK external-generation sidecar bridge for civictechdc/spicy-regs",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Probe footers and rehearse catalog publication (default)",
    )
    mode.add_argument(
        "--publish",
        action="store_true",
        help="Incrementally sync snapshots and CAS-publish catalog to R2",
    )
    mode.add_argument(
        "--verify-live",
        action="store_true",
        help="Verify live published catalog and members over HTTP",
    )

    parser.add_argument("--tables", default="all", help="Comma-separated table names or 'all' (default: all)")
    parser.add_argument(
        "--max-comment-agencies",
        type=int,
        default=None,
        help="Optional cap on number of comment agency partitions to probe/sync",
    )
    parser.add_argument(
        "--upstream-base-url",
        default=DEFAULT_UPSTREAM_BASE_URL,
        help=f"Upstream spicy-regs HTTP base URL (default: {DEFAULT_UPSTREAM_BASE_URL})",
    )
    parser.add_argument(
        "--public-base-url",
        default=None,
        help=(
            "Public HTTP base URL for DDK catalog & snapshots "
            "(defaults to --upstream-base-url in --dry-run, or R2_PUBLIC_URL)"
        ),
    )
    parser.add_argument("--descriptions-path", default=None, help="Optional local path to descriptions.yaml")
    parser.add_argument(
        "--pointer-key",
        default=DEFAULT_POINTER_KEY,
        help=f"CAS pointer object key (default: {DEFAULT_POINTER_KEY})",
    )
    parser.add_argument(
        "--owned-prefix",
        default=DEFAULT_OWNED_PREFIX,
        help=f"Owned R2 prefix or s3://bucket/prefix (default: {DEFAULT_OWNED_PREFIX})",
    )
    parser.add_argument(
        "--expect-prior-release-id",
        default="auto",
        help="Expected prior release ID: 'auto', 'none', or 64-hex ID (default: auto)",
    )
    parser.add_argument(
        "--mirror-snapshots",
        action="store_true",
        help=(
            "Opt in to ETag-incremental Parquet snapshot mirroring to R2 (sourceMode='pinned'). "
            "Default publishes zero-copy sourceMode='live_external' metadata pointing directly upstream."
        ),
    )
    parser.add_argument(
        "--retain-releases",
        type=int,
        default=5,
        help="Snapshots to retain across releases when --mirror-snapshots is set (default: 5)",
    )
    parser.add_argument(
        "--min-age-hours",
        type=float,
        default=24.0,
        help="Minimum age in hours before unreferenced snapshots are pruned (default: 24)",
    )
    parser.add_argument(
        "--same-bucket-copy",
        action="store_true",
        help="Use server-side copy_object when --mirror-snapshots keys share the destination R2 bucket",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=8,
        help="Concurrent HTTP/R2 worker threads (default: 8)",
    )
    parser.add_argument(
        "--allow-insecure-http",
        action="store_true",
        help="Allow plain http:// URLs (for local loopback integration tests)",
    )
    parser.add_argument("--output", default=None, help="Optional path to write JSON receipt")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.publish:
        receipt = run_publish(
            tables=args.tables,
            max_comment_agencies=args.max_comment_agencies,
            upstream_base_url=args.upstream_base_url,
            public_base_url=args.public_base_url,
            descriptions_path=args.descriptions_path,
            pointer_key=args.pointer_key,
            owned_prefix=args.owned_prefix,
            expect_prior_release_id=args.expect_prior_release_id,
            mirror_snapshots=bool(args.mirror_snapshots),
            retain_releases=args.retain_releases,
            min_age_hours=args.min_age_hours,
            same_bucket_copy=bool(args.same_bucket_copy),
            max_workers=args.max_workers,
            allow_insecure_http=bool(args.allow_insecure_http),
        )
    elif args.verify_live:
        receipt = run_verify_live(
            public_base_url=args.public_base_url,
            pointer_key=args.pointer_key,
            owned_prefix=args.owned_prefix,
            max_workers=args.max_workers,
            allow_insecure_http=bool(args.allow_insecure_http),
        )
    else:
        receipt = run_dry_run(
            tables=args.tables,
            max_comment_agencies=args.max_comment_agencies,
            upstream_base_url=args.upstream_base_url,
            public_base_url=args.public_base_url,
            descriptions_path=args.descriptions_path,
            pointer_key=args.pointer_key,
            owned_prefix=args.owned_prefix,
            expect_prior_release_id=args.expect_prior_release_id,
            mirror_snapshots=bool(args.mirror_snapshots),
            max_workers=args.max_workers,
            allow_insecure_http=bool(args.allow_insecure_http),
        )

    rendered = json.dumps(receipt, indent=2, sort_keys=True) + "\n"
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(rendered, encoding="utf-8")
    sys.stdout.write(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
