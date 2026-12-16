# spicy-regs-ddk-bridge

Standalone, zero-impact sidecar repository that bridges public [`civictechdc/spicy-regs`](https://github.com/civictechdc/spicy-regs) Parquet releases at `https://data.spicy-regs.dev` into a [Data Design Kit (`data-design-kit`)](https://github.com/mikewolfd/data-design-kit) catalog, ODCS `v3.2.0` data contracts, Apache Iceberg v2 metadata, and a CAS-guarded `current.json` pointer in your own Cloudflare R2 bucket.

## Sidecar Architecture & Zero-Copy Default

- **Live reads.** By default, the catalog uses `live_external` and points to public Parquet URLs. The bridge writes metadata to your bucket. A reader can detect changes during a read, but opening an old catalog later can return new rows if upstream replaced a file. Use `--mirror-snapshots` when you need to reopen the same data.
- **Read-only access.** The bridge reads the public Parquet metadata and data dictionary. It needs no upstream credentials. Mirroring also reads the selected files to retain their contents.
- **Comment downloads.** An agency can have comments without a usable posting date and therefore no monthly count. To include these agencies, the bridge reads the file list in `spicy_regs.comments_etags` from the `comments_index.parquet` footer. It checks monthly agency codes against the list and verifies each selected partition’s version (ETag) and any declared `spicy_regs.comments_agency_rows` count. A missing or mismatched listed partition stops publication. Older indexes without either field rely on monthly counts and can miss agencies. Missing partitions in that mode generate warnings. The bridge never scans `comments.parquet`.
- **Daily charts.** When you select `docket_daily_comment_volume` alone, the bridge checks the index footer without loading monthly rows or agency files. If the index lists the daily file, a missing file or a different ETag stops publication. A standalone daily feed still works when the index is absent or does not list daily counts.
- **Hive-partitioned schema parity:** `comments` Parquet files physically contain 15 columns (omitting the Hive partition key `agency_code`). ODCS `v3.2.0` contracts declare all 16 logical columns (`15` physical columns + Hive partition key `agency_code`) alongside `customProperties` (`hive_partition_keys`), passing `ddk.publication.verify_parquet_schema_parity(..., partition_keys=("agency_code",))` while enabling Iceberg `partition-specs` and DDK Viewer partition pruning (`agency_code=EPA`).
- **Opt-in pinned snapshots (`--mirror-snapshots`)** create immutable copies in your R2 bucket. `--same-bucket-copy` reads a matching source through R2 and uploads the verified bytes with a create-only condition. The bridge verifies the stored SHA-256 and records the source and destination ETags in `snapshot-state.json`. Unchanged reruns skip full source downloads and uploads. Protect snapshot keys from overwrites and use `--retain-releases` to control cleanup.

## Live Public Deployment

- **Zero-copy R2 catalog pointer:** `https://civictechdc-data.spicygov.ai/ddk-catalogs/civictechdc-spicy-regs/current.json` (`0` Parquet bytes mirrored; `sourceMode: "live_external"` pointing directly at `https://data.spicy-regs.dev`)
- **DDK Viewer & MCP endpoint:** `https://ddk.spicygov.ai` (`/api/catalogs`, `/api/read`, `/api/mcp`)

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
- `R2_PUBLIC_URL` (Variable or Secret): Public HTTPS origin serving your destination R2 bucket (e.g. `https://civictechdc-data.spicygov.ai`)

## DDK Viewer `DDK_CATALOG_REGISTRATIONS` Snippet

Add this entry to your `ddk-viewer` Cloudflare Worker `DDK_CATALOG_REGISTRATIONS` JSON array:

```json
[
  {
    "id": "spicyregs",
    "prefix": "",
    "publicBaseUrl": "https://civictechdc-data.spicygov.ai",
    "pointerKey": "ddk-catalogs/civictechdc-spicy-regs/current.json",
    "navigationLabel": "SpicyRegs"
  }
]
```
