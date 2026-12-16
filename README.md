# spicy-regs-ddk-bridge

Standalone, zero-impact sidecar repository that bridges public [`civictechdc/spicy-regs`](https://github.com/civictechdc/spicy-regs) Parquet releases at `https://data.spicy-regs.dev` into a [Data Design Kit (`data-design-kit`)](https://github.com/mikewolfd/data-design-kit) catalog, ODCS `v3.2.0` data contracts, Apache Iceberg v2 metadata, and a CAS-guarded `current.json` pointer in your own Cloudflare R2 bucket.

## Sidecar Architecture & Zero-Copy Default

- **Zero-copy `live_external` by default (`--dry-run`, `--publish`):** Publishes small DDK + Iceberg JSON metadata files (`catalog.ddk.json`, `catalog.lock.json`, `catalog.report.json`, `release.manifest.json`, `current.json`) in your R2 bucket with `sourceMode: "live_external"` pointing directly at `https://data.spicy-regs.dev/...`. Downloads and mirrors **0 Parquet bytes**; upstream nightly updates appear automatically on read without re-copying `4.8 GiB` of Parquet files, while DDK's per-read HTTP `HEAD` + matching `ETag` session pins protect readers from torn reads.
- **Strictly read-only upstream:** Reads only public `HEAD`, bounded HTTP `Range` (<= 16 MiB footer budget), and `descriptions.yaml` from `civictechdc/spicy-regs`. Never opens PRs, touches upstream buckets, or requires upstream credentials.
- **No `comments.parquet` monolith scan:** Discovers active agencies from `comments_index.parquet` (`agency_code` column only) and probes `comments/agency/agency_code={AGENCY}/part-0.parquet` concurrently with graceful per-agency 404 warnings.
- **Hive-partitioned schema parity:** `comments` Parquet files physically contain 15 columns (omitting the Hive partition key `agency_code`). ODCS `v3.2.0` contracts declare all 16 logical columns (`15` physical columns + Hive partition key `agency_code`) alongside `customProperties` (`hive_partition_keys`), passing `ddk.publication.verify_parquet_schema_parity(..., partition_keys=("agency_code",))` while enabling Iceberg `partition-specs` and DDK Viewer partition pruning (`agency_code=EPA`).
- **Opt-in pinned snapshots (`--mirror-snapshots`)** create immutable copies in your R2 bucket. `--same-bucket-copy` reads a matching source through R2 and uploads the verified bytes with a create-only condition. The bridge verifies the stored SHA-256 and records the source and destination ETags in `snapshot-state.json`. Unchanged reruns skip full source downloads and uploads. Protect snapshot keys from overwrites.

### Snapshot retention

Pinned publication previews cleanup and never deletes snapshots. The receipt lists
`prune.candidates` with `prune.dry_run` set to `true`. The preview excludes the
current release, the latest recorded releases (`--retain-releases`, default 5)
and snapshots younger than `--min-age-hours` (default 24).

Storage grows as files change. A lost response to a successful pointer write can
leave a release out of `snapshot-state.json`, and another writer can select a
candidate after the preview. Before deleting any candidate, the bucket owner
must account for retained releases and active readers and prevent concurrent
publishers from selecting it.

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
