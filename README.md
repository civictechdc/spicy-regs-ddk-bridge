# spicy-regs-ddk-bridge

Standalone, zero-impact sidecar repository that bridges public [`civictechdc/spicy-regs`](https://github.com/civictechdc/spicy-regs) Parquet releases at `https://data.spicy-regs.dev` into an immutable [Data Design Kit (`data-design-kit`)](https://github.com/mikewolfd/data-design-kit) catalog, ODCS `v3.2.0` data contracts, Apache Iceberg v2 snapshots, and a CAS-guarded `current.json` pointer in your own Cloudflare R2 bucket.

## Sidecar Architecture & Zero-Impact Guarantee

- **Strictly read-only upstream:** Reads only public `HEAD`, bounded HTTP `Range` (<= 16 MiB footer budget), and `descriptions.yaml` from `civictechdc/spicy-regs`. Never opens PRs, touches upstream buckets, or requires upstream credentials.
- **No `comments.parquet` monolith scan:** Discovers active agencies from `comments_index.parquet` (`agency_code` column only) and probes `comments/agency/agency_code={AGENCY}/part-0.parquet` concurrently with graceful per-agency 404 warnings.
- **Physical Hive schema parity:** `comments` Parquet files physically contain 15 columns (omitting the Hive partition key `agency_code`). ODCS `v3.2.0` contracts mirror the 15 physical Parquet columns so `ddk.publication.verify_parquet_schema_parity` passes while preserving `agency_code` partition metadata (`partition_keys=("agency_code",)`).
- **ETag-incremental snapshots (`--publish`):** Tracks `{upstream_key: {etag, size, sha256, blake3, md5, footer_sha256, rows, snapshot_key, updated_at}}` in `ddk-catalogs/civictechdc-spicy-regs/snapshot-state.json`. Unchanged `(upstream_key, etag, size)` objects reuse existing content-addressed `snapshots/.../<sha256>.parquet` keys with **zero payload download**. Changed objects stream in O(1) RAM (or server-side `copy_object` with `--same-bucket-copy`).
- **Retention pruning:** `prune_expired_snapshots` preserves snapshots referenced by the latest `--retain-releases` (default `5`) releases plus any object newer than `--min-age-hours` (default `24`), then deletes unreferenced older objects under `snapshots/`.

## Local Dry-Run Quickstart (Zero Credentials)

```bash
uv venv
uv pip install -e ".[dev]"

# Rehearse against live https://data.spicy-regs.dev (3 comment agencies for fast smoke test)
spicy-regs-ddk-bridge --dry-run \
  --tables dockets,agency_stats,comments_index,comments \
  --max-comment-agencies 3 \
  --output output/dry-run.json
```

## GitHub Secrets & Variables for `--publish`

Configure these in your repository settings before running `.github/workflows/publish-ddk-bridge.yml` in `publish` mode:

- `R2_ACCOUNT_ID` (Secret): Cloudflare account ID (`https://<R2_ACCOUNT_ID>.r2.cloudflarestorage.com`)
- `R2_BUCKET` (Secret): Destination Cloudflare R2 bucket name
- `R2_ACCESS_KEY_ID` (Secret): R2 S3 API access key ID
- `R2_SECRET_ACCESS_KEY` (Secret): R2 S3 API secret access key
- `R2_PUBLIC_URL` (Variable or Secret): Public HTTPS origin serving your destination R2 bucket (e.g. `https://data.example.org`)

## DDK Viewer `DDK_CATALOG_REGISTRATIONS` Snippet

Add this entry to your `ddk-viewer` Cloudflare Worker `DDK_CATALOG_REGISTRATIONS` JSON array:

```json
[
  {
    "id": "civictechdc-spicy-regs",
    "prefix": "",
    "publicBaseUrl": "https://your-r2-public-url.example.org",
    "pointerKey": "ddk-catalogs/civictechdc-spicy-regs/current.json",
    "navigationLabel": "Civic Tech DC — Spicy Regs"
  }
]
```
