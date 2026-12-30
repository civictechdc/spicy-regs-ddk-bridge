"""Workflow defaults, 31-table pinned federation parity, CAS guards, and 403 refusal preservation."""

from __future__ import annotations

import io
import json
import os
import re
import stat
import subprocess
from hashlib import md5, sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from blake3 import blake3
from ddk.catalog_access import CatalogError
from ddk.catalog_query import compute_parquet_footer_sha256
from ddk.documents import validate_document
from test_bridge_e2e import _MockR2AndUpstreamServer, _pq_bytes, _seed_sample_corpus

from spicy_regs_ddk_bridge.cli import (
    DEFAULT_DATASET_ID,
    DEFAULT_POINTER_KEY,
    run_publish,
)
from spicy_regs_ddk_bridge.snapshots import _validated_prior_entry
from spicy_regs_ddk_bridge.tables import ALL_TABLES
from spicy_regs_ddk_bridge.upstream import UpstreamHttpError

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW_PATH = ROOT / ".github" / "workflows" / "publish-ddk-bridge.yml"

_COMMENT_COLS = [
    "comment_id", "docket_id", "first_name", "last_name", "organization",
    "category", "title", "comment", "document_type", "posted_date",
    "modify_date", "receive_date", "attachments_json", "text_content", "text_extraction_status",
]


def _load_workflow() -> tuple[dict[str, Any], dict[str, Any]]:
    doc = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    # PyYAML parses unquoted `on:` as boolean True under YAML 1.1.
    triggers = doc.get("on") if "on" in doc else doc[True]
    return doc, triggers


def _eval_mirror_snapshots_expr(
    expr: str, *, event_name: str, input_val: bool | str | None
) -> str:
    """Evaluate the workflow's MIRROR_SNAPSHOTS GitHub Actions expression strictly for test cases."""
    m = re.fullmatch(r"\$\{\{\s*(.+?)\s*\}\}", expr.strip())
    assert m is not None, f"Expected GitHub Actions expression, got {expr!r}"
    body = m.group(1)

    def _gha_format_0(val: bool | str | None) -> str:
        if val is None:
            return ""
        if isinstance(val, bool):
            return "true" if val else "false"
        return str(val)

    def _gha_eq(left: Any, right: Any) -> bool:
        # Match GitHub Actions loose null/false coercion (`null == false` is True) as negative control!
        if left is right:
            return True
        if (left is None and right is False) or (left is False and right is None):
            return True
        return left == right

    if body == "inputs.mirror_snapshots == true && 'true' || 'false'":
        return "true" if _gha_eq(input_val, True) else "false"
    if body == (
        "(github.event_name == 'schedule' || format('{0}', inputs.mirror_snapshots) != 'false') "
        "&& 'true' || 'false'"
    ):
        cond = (event_name == "schedule") or (_gha_format_0(input_val) != "false")
        return "true" if cond else "false"
    raise AssertionError(f"Unrecognized MIRROR_SNAPSHOTS expression: {body!r}")


def _comment_parquet(prefix: str, count: int) -> bytes:
    return _pq_bytes(
        pa.table({
            col: pa.array([f"{prefix}{i}-{col}" for i in range(1, count + 1)], type=pa.string())
            for col in _COMMENT_COLS
        })
    )


def _schema_for_all_31_tables(spec_name: str) -> bytes:
    if spec_name == "comments":
        return _comment_parquet("a", 1)
    if spec_name == "comments_index":
        return _pq_bytes(pa.table({
            "agency_code": ["EPA"],
            "docket_id": ["EPA-1"],
            "year": [2026],
            "month": [12],
            "row_count": [1],
        }))
    if spec_name == "agency_stats":
        return _pq_bytes(pa.table({
            "agency_code": ["EPA"],
            "docket_count": [1],
            "comment_count": [1],
        }))
    if spec_name == "dockets":
        return _pq_bytes(pa.table({"docket_id": ["EPA-1"], "agency_code": ["EPA"], "rin": ["2060-AA00"]}))
    if spec_name == "documents":
        return _pq_bytes(pa.table({
            "document_id": ["DOC-1"],
            "docket_id": ["EPA-1"],
            "agency_code": ["EPA"],
            "fr_doc_num": ["2026-00001"],
        }))
    if spec_name == "federal_register":
        return _pq_bytes(pa.table({
            "document_number": ["2026-00001"],
            "publication_date": ["2026-12-01"],
            "title": ["Sample rule"],
        }))
    if spec_name == "fr_docket_links":
        return _pq_bytes(pa.table({"docket_id": ["EPA-1"], "document_number": ["2026-00001"]}))
    if spec_name == "state_program_approvals":
        return _pq_bytes(pa.table({
            "document_number": ["2026-00001"],
            "jurisdiction": ["VA"],
            "cfr_title": [40],
            "cfr_part": [52],
        }))
    if spec_name == "cfr_sections":
        return _pq_bytes(pa.table({"granule_id": ["G-1"], "title": ["40"], "part": ["52"]}))
    if spec_name == "congress_bills":
        return _pq_bytes(pa.table({
            "bill_id": ["hr1-119"],
            "title": ["Sample bill"],
            "latest_action_date": ["2026-12-01"],
            "latest_action_text": ["Introduced"],
        }))
    if spec_name == "unified_agenda":
        return _pq_bytes(pa.table({"rin": ["2060-AA00"], "agency_code": ["EPA"]}))
    if spec_name == "oira_reviews":
        return _pq_bytes(pa.table({"rin": ["2060-AA00"], "agency_code": ["EPA"]}))
    if spec_name == "oira_meetings":
        return _pq_bytes(pa.table({
            "rin": ["2060-AA00"],
            "agency_code": ["EPA"],
            "meeting_date": ["2026-01-01"],
            "requestor_organization": ["Org"],
            "requestor_name": ["Name"],
        }))
    if spec_name == "state_actions":
        return _pq_bytes(pa.table({"jurisdiction": ["VA"], "action_id": [1]}))
    if spec_name == "state_stages":
        return _pq_bytes(pa.table({"jurisdiction": ["VA"], "stage_id": [1], "action_id": [1]}))
    if spec_name == "state_comments":
        return _pq_bytes(pa.table({"jurisdiction": ["VA"], "stage_id": [1], "comment_id": [1]}))
    if spec_name == "sam_entities":
        return _pq_bytes(pa.table({"uei": ["UEI123456789"], "legal_business_name": ["Acme Corp"]}))
    if spec_name == "lobbying_filings":
        return _pq_bytes(pa.table({"filing_uuid": ["F-1"], "client_name": ["Acme Corp"]}))
    if spec_name == "fec_committees":
        return _pq_bytes(pa.table({"committee_id": ["C00000001"]}))
    if spec_name == "org_committee_links":
        return _pq_bytes(pa.table({"organization": ["Acme Corp"], "committee_id": ["C00000001"]}))
    if spec_name == "gao_reports":
        return _pq_bytes(pa.table({"report_id": ["GAO-26-1"]}))
    if spec_name == "crs_reports":
        return _pq_bytes(pa.table({"report_id": ["R12345"]}))
    if spec_name == "court_dockets":
        return _pq_bytes(pa.table({"cl_docket_id": ["CL-1"], "parties_json": ['["Acme Corp"]']}))
    if spec_name == "usaspending_recipients":
        return _pq_bytes(pa.table({"recipient_id": ["R-1"], "uei": ["UEI123456789"]}))
    if spec_name == "fcc_proceedings":
        return _pq_bytes(pa.table({"name": ["24-1"]}))
    if spec_name == "fcc_filings":
        return _pq_bytes(pa.table({"id_submission": ["S-1"], "proceeding_names_json": ['["24-1"]']}))
    if spec_name in {"feed_summary", "docket_daily_comment_volume", "rulemaking_lifecycles"}:
        return _pq_bytes(pa.table({"docket_id": ["EPA-1"], "agency_code": ["EPA"]}))
    return _pq_bytes(pa.table({"agency_code": ["EPA"]}))


def test_publish_workflow_defaults_and_shell_dispatch(tmp_path: Path) -> None:
    doc, triggers = _load_workflow()
    assert triggers["schedule"] == [{"cron": "0 10 * * *"}]
    inputs = triggers["workflow_dispatch"]["inputs"]
    assert inputs["retain_releases"]["default"] == "5"
    assert inputs["mirror_snapshots"]["type"] == "boolean"
    assert inputs["mirror_snapshots"]["required"] is False
    assert inputs["mirror_snapshots"]["default"] is True
    assert {"dry-run", "publish", "verify-live"} == set(inputs["mode"]["options"])

    assert doc["jobs"]["bridge"]["timeout-minutes"] == 90
    bridge_step = next(s for s in doc["jobs"]["bridge"]["steps"] if s.get("id") == "bridge")
    expr = bridge_step["env"]["MIRROR_SNAPSHOTS"]
    assert _eval_mirror_snapshots_expr(expr, event_name="schedule", input_val=None) == "true"
    assert _eval_mirror_snapshots_expr(expr, event_name="workflow_dispatch", input_val=True) == "true"
    assert _eval_mirror_snapshots_expr(expr, event_name="workflow_dispatch", input_val=None) == "true"
    assert _eval_mirror_snapshots_expr(expr, event_name="workflow_dispatch", input_val=False) == "false"

    # Planted negative control: the old expression silently disabled mirroring on schedule runs.
    old_expr = "${{ inputs.mirror_snapshots == true && 'true' || 'false' }}"
    assert _eval_mirror_snapshots_expr(old_expr, event_name="schedule", input_val=None) == "false"

    # Execute the actual workflow shell snippet against a stub `uv` binary for all modes.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    capture_file = tmp_path / "captured_args.json"
    uv_stub = bin_dir / "uv"
    uv_stub.write_text(
        f"""#!/usr/bin/env python3
import json, pathlib, sys
pathlib.Path({str(capture_file)!r}).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
""",
        encoding="utf-8",
    )
    uv_stub.chmod(uv_stub.stat().st_mode | stat.S_IEXEC)

    run_script = bridge_step["run"]
    for mode, mirror, expect_flag in [
        ("publish", "true", True),
        ("publish", "false", False),
        ("dry-run", "true", True),
        ("verify-live", "true", False),
    ]:
        env = {
            **os.environ,
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "MODE": mode,
            "TABLES": "all",
            "RETAIN_RELEASES": "5",
            "MIRROR_SNAPSHOTS": mirror,
        }
        proc = subprocess.run(
            ["bash", "-euo", "pipefail", "-c", run_script],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        argv = json.loads(capture_file.read_text(encoding="utf-8"))
        assert argv[:3] == ["run", "--no-sync", "spicy-regs-ddk-bridge"]
        assert f"--{mode}" in argv
        assert ("--mirror-snapshots" in argv) is expect_flag
        if mode != "verify-live":
            assert "--expect-prior-release-id" in argv
            assert argv[argv.index("--expect-prior-release-id") + 1] == "auto"
            assert argv[argv.index("--retain-releases") + 1] == "5"


def test_mirror_snapshots_all_31_tables_pinned_and_aliases_preserved(tmp_path: Path) -> None:
    desc_tables: dict[str, Any] = {}
    with _MockR2AndUpstreamServer() as srv:
        for spec in ALL_TABLES:
            raw = _schema_for_all_31_tables(spec.name)
            key = (
                spec.partition_upstream_key({"agency_code": "EPA"})
                if spec.is_partitioned
                else spec.upstream_key
            )
            srv.upstream_files[key] = (raw, f'"{spec.name}-etag-1"')
            desc_tables[spec.name] = {"summary": f"Summary for {spec.name}."}
        desc_path = tmp_path / "descriptions.yaml"
        desc_path.write_text(yaml.safe_dump({"tables": desc_tables}), encoding="utf-8")

        store = srv.make_store()
        pub = run_publish(
            tables="all",
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub["status"] == "committed"
        assert pub["dataset"] == DEFAULT_DATASET_ID == "civictechdc-spicy-regs"
        assert pub["pointer_key"] == DEFAULT_POINTER_KEY
        assert pub["source_mode"] == "pinned"
        assert pub["mirror_snapshots"] is True
        assert pub["snapshots_total"] == 31
        assert pub["snapshots_uploaded"] == 31
        assert pub["preserved_refusals"] == []

        ptr = json.loads(srv.r2_objects[(srv.bucket, DEFAULT_POINTER_KEY)]["data"])
        manifest = json.loads(
            srv.r2_objects[(srv.bucket, ptr["release_manifest"]["remote_key"])]["data"]
        )
        cat_art = next(a for a in manifest["catalog_artifacts"] if a["name"] == "catalog.ddk.json")
        catalog = json.loads(srv.r2_objects[(srv.bucket, cat_art["remote_key"])]["data"])
        assert validate_document(catalog, "catalog") == []

        expected_aliases = {spec.name.replace("_", "-") for spec in ALL_TABLES}
        actual_aliases = {ds["alias"] for ds in catalog["datasets"]}
        assert actual_aliases == expected_aliases
        assert len(actual_aliases) == 31

        # Zero live_external / external-parquet-live / live: true references anywhere in catalog or manifest.
        serialized_cat = json.dumps(catalog)
        serialized_man = json.dumps(manifest)
        assert "live_external" not in serialized_cat
        assert "external-parquet-live" not in serialized_cat
        assert "live_external" not in serialized_man
        for rep in catalog["representations"]:
            assert rep.get("sourceMode", "pinned") == "pinned"
            assert (rep.get("sourceMode") == "live_external") is False
        for tbl in manifest["logical_tables"]:
            assert tbl.get("source_mode", "pinned") == "pinned"
        # Every member URL points at our own R2 snapshots prefix, never upstream.
        for rep in catalog["representations"]:
            loc = str(rep.get("location") or "")
            if loc:
                assert loc.startswith(f"{srv.r2_public_url}/ddk-catalogs/civictechdc-spicy-regs/snapshots/")

        # Planted negative control: stale explicit prior release ID fails closed on CAS.
        with pytest.raises(CatalogError) as cas_exc:
            run_publish(
                tables="all",
                upstream_base_url=srv.upstream_base_url,
                public_base_url=srv.r2_public_url,
                descriptions_path=desc_path,
                mirror_snapshots=True,
                expect_prior_release_id="0" * 64,
                allow_insecure_http=True,
                store=store,
            )
        assert cas_exc.value.code == "CATALOG-PUBLICATION-PRIOR"

        # Planted negative control: 'none' fails closed when live pointer already exists (even unchanged).
        with pytest.raises(CatalogError) as none_exc:
            run_publish(
                tables="all",
                upstream_base_url=srv.upstream_base_url,
                public_base_url=srv.r2_public_url,
                descriptions_path=desc_path,
                mirror_snapshots=True,
                expect_prior_release_id="none",
                allow_insecure_http=True,
                store=store,
            )
        assert none_exc.value.code == "CATALOG-PUBLICATION-PRIOR"

        # Matching explicit 64-hex prior release ID advances cleanly on update.
        srv.upstream_files["dockets.parquet"] = (
            _pq_bytes(pa.table({
                "docket_id": ["EPA-1", "EPA-2"],
                "agency_code": ["EPA", "EPA"],
                "rin": ["2060-AA00", "2060-AA01"],
            })),
            '"dockets-etag-2"',
        )
        pub_adv = run_publish(
            tables="all",
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            expect_prior_release_id=pub["release_id"],
            allow_insecure_http=True,
            store=store,
        )
        assert pub_adv["status"] == "committed"
        assert pub_adv["release_id"] != pub["release_id"]
        assert pub_adv["tables"]["dockets"]["rows"] == 2

        # Planted negative control: explicit 64-hex fails closed when live pointer is absent.
        with _MockR2AndUpstreamServer(bucket="absent-cas") as empty_srv:
            for spec in ALL_TABLES:
                raw = _schema_for_all_31_tables(spec.name)
                key = (
                    spec.partition_upstream_key({"agency_code": "EPA"})
                    if spec.is_partitioned
                    else spec.upstream_key
                )
                empty_srv.upstream_files[key] = (raw, f'"{spec.name}-etag-1"')
            with pytest.raises(CatalogError) as abs_exc:
                run_publish(
                    tables="all",
                    upstream_base_url=empty_srv.upstream_base_url,
                    public_base_url=empty_srv.r2_public_url,
                    descriptions_path=desc_path,
                    mirror_snapshots=True,
                    expect_prior_release_id="1" * 64,
                    allow_insecure_http=True,
                    store=empty_srv.make_store(),
                )
            assert abs_exc.value.code == "CATALOG-PUBLICATION-PRIOR"


def test_partial_upstream_403_preserves_prior_verified_snapshots_across_stages(
    tmp_path: Path,
) -> None:
    tables_arg = "dockets,documents,agency_stats,comments_index,comments"
    with _MockR2AndUpstreamServer() as srv:
        desc_path = _seed_sample_corpus(srv, tmp_path)
        store = srv.make_store()

        # Baseline pinned publish (v1)
        pub1 = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub1["status"] == "committed"
        state_key = "ddk-catalogs/civictechdc-spicy-regs/snapshot-state.json"
        state_v1 = json.loads(srv.r2_objects[(srv.bucket, state_key)]["data"])
        epa_key = "comments/agency/agency_code=EPA/part-0.parquet"
        epa_snap_v1 = state_v1["objects"][epa_key]["snapshot_key"]
        epa_etag_v1 = state_v1["objects"][epa_key]["etag"]
        epa_sha_v1 = state_v1["objects"][epa_key]["sha256"]
        dockets_snap_v1 = state_v1["objects"]["dockets.parquet"]["snapshot_key"]
        dockets_etag_v1 = state_v1["objects"]["dockets.parquet"]["etag"]
        idx_snap_v1 = state_v1["objects"]["comments_index.parquet"]["snapshot_key"]

        # Inject per-stage HTTP 403 behavior into the loopback upstream handler.
        forced_403: dict[str, set[str]] = {}  # key -> {"HEAD", "RANGE", "GET"}
        orig_head = srv._srv.RequestHandlerClass.do_HEAD
        orig_get = srv._srv.RequestHandlerClass.do_GET

        def _patched_head(handler: Any) -> None:
            clean = handler.path.lstrip("/")
            if clean.startswith("upstream/"):
                up_key = clean.removeprefix("upstream/")
                if "HEAD" in forced_403.get(up_key, set()):
                    handler.send_response(403)
                    handler.send_header("Content-Length", "0")
                    handler.end_headers()
                    return
            orig_head(handler)

        def _patched_get(handler: Any) -> None:
            clean = handler.path.lstrip("/")
            if clean.startswith("upstream/"):
                up_key = clean.removeprefix("upstream/")
                modes = forced_403.get(up_key, set())
                is_range = handler.headers.get("Range") is not None
                if (is_range and "RANGE" in modes) or (not is_range and "GET" in modes):
                    handler.send_response(403)
                    handler.send_header("Content-Length", "0")
                    handler.end_headers()
                    return
            orig_get(handler)

        srv._srv.RequestHandlerClass.do_HEAD = _patched_head
        srv._srv.RequestHandlerClass.do_GET = _patched_get

        # Stage A: EPA HEAD returns 403 while FDA and dockets update normally.
        forced_403[epa_key] = {"HEAD"}
        srv.upstream_files[
            "comments/agency/agency_code=FDA/part-0.parquet"
        ] = (_comment_parquet("f2-", 2), '"fda-etag-2"')
        srv.upstream_files["dockets.parquet"] = (
            _pq_bytes(pa.table({
                "docket_id": ["EPA-1", "FDA-1", "DOE-1"],
                "agency_code": ["EPA", "FDA", "DOE"],
            })),
            '"dockets-etag-2"',
        )
        pub_head = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub_head["status"] == "committed"
        assert pub_head["tables"]["dockets"]["rows"] == 3
        assert pub_head["tables"]["comments"]["rows"] == 4  # 2 preserved EPA + 2 updated FDA
        assert len(pub_head["preserved_refusals"]) == 1
        r_head = pub_head["preserved_refusals"][0]
        assert (r_head["stage"], r_head["http_status"]) == ("head", 403)
        assert r_head["preserved_snapshot_key"] == epa_snap_v1
        assert r_head["preserved_sha256"] == epa_sha_v1
        assert any("HTTP 403" in w and epa_snap_v1 in w for w in pub_head["warnings"])
        state_after_head = json.loads(srv.r2_objects[(srv.bucket, state_key)]["data"])
        assert state_after_head["objects"][epa_key]["etag"] == epa_etag_v1
        assert state_after_head["objects"][epa_key]["snapshot_key"] == epa_snap_v1
        assert state_after_head["objects"]["dockets.parquet"]["etag"] == '"dockets-etag-2"'

        # Stage B: EPA Range/inspect returns 403 (HEAD=200) while FDA updates again.
        forced_403[epa_key] = {"RANGE"}
        srv.upstream_files[
            "comments/agency/agency_code=FDA/part-0.parquet"
        ] = (_comment_parquet("f3-", 3), '"fda-etag-3"')
        pub_range = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub_range["status"] == "committed"
        assert pub_range["tables"]["comments"]["rows"] == 5  # 2 preserved EPA + 3 updated FDA
        assert pub_range["preserved_refusals"][0]["stage"] == "inspect"
        assert pub_range["preserved_refusals"][0]["preserved_snapshot_key"] == epa_snap_v1

        # Stage C: dockets full GET returns 403 AFTER HEAD+Range saw a new column/row!
        forced_403.clear()
        forced_403["dockets.parquet"] = {"GET"}
        srv.upstream_files["dockets.parquet"] = (
            _pq_bytes(pa.table({
                "docket_id": ["EPA-1", "FDA-1", "DOE-1", "DOT-1"],
                "agency_code": ["EPA", "FDA", "DOE", "DOT"],
                "extra_col": ["x", "y", "z", "w"],
            })),
            '"dockets-etag-3-refused"',
        )
        # Keep EPA unchanged at v1 bytes so its schema stays consistent, and update FDA to v4.
        srv.upstream_files[
            "comments/agency/agency_code=FDA/part-0.parquet"
        ] = (_comment_parquet("f4-", 4), '"fda-etag-4"')
        pub_get = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub_get["status"] == "committed"
        assert pub_get["tables"]["comments"]["rows"] == 6  # 2 EPA + 4 FDA
        # dockets MUST revert to its verified v2 snapshot (no extra_col, 3 rows, old ETag kept!).
        assert pub_get["tables"]["dockets"]["rows"] == 3
        assert "extra_col" not in pub_get["tables"]["dockets"]["columns"]
        assert pub_get["preserved_refusals"][0]["stage"] == "download"
        state_after_get = json.loads(srv.r2_objects[(srv.bucket, state_key)]["data"])
        assert state_after_get["objects"]["dockets.parquet"]["etag"] == '"dockets-etag-2"'
        assert state_after_get["objects"]["dockets.parquet"]["snapshot_key"] != dockets_snap_v1
        assert state_after_get["objects"]["dockets.parquet"]["etag"] != '"dockets-etag-3-refused"'

        # Stage D: comments_index HEAD returns 403 while comments still discover prior agencies.
        forced_403.clear()
        forced_403["comments_index.parquet"] = {"HEAD"}
        srv.upstream_files["agency_stats.parquet"] = (
            _pq_bytes(pa.table({
                "agency_code": ["EPA", "FDA", "DOE"],
                "docket_count": [1, 1, 1],
                "comment_count": [2, 4, 0],
            })),
            '"stats-etag-2"',
        )
        # Keep dockets at v2 to isolate comments_index fallback.
        srv.upstream_files["dockets.parquet"] = (
            _pq_bytes(pa.table({
                "docket_id": ["EPA-1", "FDA-1", "DOE-1"],
                "agency_code": ["EPA", "FDA", "DOE"],
            })),
            '"dockets-etag-2"',
        )
        pub_idx = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub_idx["status"] == "committed"
        assert pub_idx["tables"]["agency_stats"]["rows"] == 3
        assert pub_idx["preserved_refusals"][0]["table_name"] == "comments_index"
        assert pub_idx["preserved_refusals"][0]["preserved_snapshot_key"] == idx_snap_v1
        assert dockets_etag_v1 != '"dockets-etag-2"'

        # Planted negative control 1: live_external mode still fails closed on 403.
        forced_403.clear()
        forced_403[epa_key] = {"HEAD"}
        with pytest.raises(UpstreamHttpError) as live_exc:
            run_publish(
                tables=tables_arg,
                upstream_base_url=srv.upstream_base_url,
                public_base_url=srv.r2_public_url,
                descriptions_path=desc_path,
                mirror_snapshots=False,
                allow_insecure_http=True,
                store=store,
            )
        assert live_exc.value.status_code == 403

        # Planted negative control 2: corrupted preserved R2 snapshot fails closed on 403 fallback.
        corrupt_obj = srv.r2_objects[(srv.bucket, epa_snap_v1)]
        tampered = bytearray(corrupt_obj["data"])
        tampered[-10] ^= 0xFF
        corrupt_obj["data"] = bytes(tampered)
        with pytest.raises(CatalogError) as corrupt_exc:
            run_publish(
                tables=tables_arg,
                upstream_base_url=srv.upstream_base_url,
                public_base_url=srv.r2_public_url,
                descriptions_path=desc_path,
                mirror_snapshots=True,
                allow_insecure_http=True,
                store=store,
            )
        assert corrupt_exc.value.code == "CATALOG-REMOTE-INTEGRITY"

        # Planted negative control 3: cold 403 with NO prior verified snapshot fails closed.
        cold_dir = tmp_path / "cold"
        cold_dir.mkdir()
        with _MockR2AndUpstreamServer(bucket="cold-bkt") as cold_srv:
            cold_desc = _seed_sample_corpus(cold_srv, cold_dir)
            cold_orig_head = cold_srv._srv.RequestHandlerClass.do_HEAD

            def _cold_patched_head(handler: Any) -> None:
                clean = handler.path.lstrip("/")
                if clean.startswith("upstream/") and clean.removeprefix("upstream/") == epa_key:
                    handler.send_response(403)
                    handler.send_header("Content-Length", "0")
                    handler.end_headers()
                    return
                cold_orig_head(handler)

            cold_srv._srv.RequestHandlerClass.do_HEAD = _cold_patched_head
            with pytest.raises(UpstreamHttpError) as cold_exc:
                run_publish(
                    tables=tables_arg,
                    upstream_base_url=cold_srv.upstream_base_url,
                    public_base_url=cold_srv.r2_public_url,
                    descriptions_path=cold_desc,
                    mirror_snapshots=True,
                    allow_insecure_http=True,
                    store=cold_srv.make_store(),
                )
            assert cold_exc.value.status_code == 403


def test_r1_review_regressions_and_negative_controls(tmp_path: Path) -> None:
    """Cover P1/P2 R1 review fixes: zombie agency pruning, R2 corruption, non-403s, recovery."""
    # P2-2d: _validated_prior_entry rejects non-mapping falsy partition_values.
    base_entry: dict[str, Any] = {
        "snapshot_key": "ddk/snapshots/dockets/a.parquet",
        "table_name": "dockets",
        "upstream_url": "https://data.spicy-regs.dev/dockets.parquet",
        "sha256": "a" * 64,
        "blake3": "b" * 64,
        "md5": "c" * 32,
        "footer_sha256": "d" * 64,
        "size": 128,
        "rows": 1,
    }
    assert _validated_prior_entry({**base_entry, "partition_values": None}) is not None
    assert _validated_prior_entry({**base_entry, "partition_values": {}}) is not None
    assert _validated_prior_entry({**base_entry, "partition_values": {"agency_code": "EPA"}}) is not None
    for bad_pvals in ([], "", 0, False, {"agency_code": 1}):
        assert _validated_prior_entry({**base_entry, "partition_values": bad_pvals}) is None

    tables_arg = "dockets,documents,agency_stats,comments_index,comments"
    with _MockR2AndUpstreamServer(bucket="r1-bkt") as srv:
        desc_path = _seed_sample_corpus(srv, tmp_path)
        store = srv.make_store()
        state_key = "ddk-catalogs/civictechdc-spicy-regs/snapshot-state.json"
        epa_key = "comments/agency/agency_code=EPA/part-0.parquet"
        fda_key = "comments/agency/agency_code=FDA/part-0.parquet"
        zombie_key = "comments/agency/agency_code=ZOMBIE/part-0.parquet"

        # Seed v1 with EPA, FDA, and ZOMBIE comment agencies.
        srv.upstream_files["comments_index.parquet"] = (
            _pq_bytes(pa.table({
                "agency_code": ["EPA", "FDA", "ZOMBIE"],
                "docket_id": ["EPA-1", "FDA-1", "Z-1"],
                "year": [2026, 2026, 2026],
                "month": [12, 12, 12],
                "row_count": [2, 1, 1],
            })),
            '"idx-etag-v1"',
        )
        srv.upstream_files[zombie_key] = (_comment_parquet("z", 1), '"zombie-etag-1"')
        pub1 = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub1["tables"]["comments"]["partitions"] == 3
        state_v1 = json.loads(srv.r2_objects[(srv.bucket, state_key)]["data"])
        zombie_snap = state_v1["objects"][zombie_key]["snapshot_key"]
        epa_snap = state_v1["objects"][epa_key]["snapshot_key"]
        idx_snap_v1 = state_v1["objects"]["comments_index.parquet"]["snapshot_key"]

        # Remove ZOMBIE from upstream and publish v2 (active live release has only EPA, FDA).
        del srv.upstream_files[zombie_key]
        srv.upstream_files["comments_index.parquet"] = (
            _pq_bytes(pa.table({
                "agency_code": ["EPA", "FDA"],
                "docket_id": ["EPA-1", "FDA-1"],
                "year": [2026, 2026],
                "month": [12, 12],
                "row_count": [2, 1],
            })),
            '"idx-etag-v2"',
        )
        pub2 = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub2["tables"]["comments"]["partitions"] == 2
        state_v2 = json.loads(srv.r2_objects[(srv.bucket, state_key)]["data"])
        idx_snap_v2 = state_v2["objects"]["comments_index.parquet"]["snapshot_key"]
        assert idx_snap_v2 != idx_snap_v1
        # Simulate ZOMBIE snapshot being pruned from R2 while still remaining in historical state["objects"].
        srv.r2_objects.pop((srv.bucket, zombie_snap), None)
        assert zombie_key in state_v2["objects"]

        forced_status: dict[str, dict[str, int]] = {}
        seen_head_keys: list[str] = []
        orig_head = srv._srv.RequestHandlerClass.do_HEAD
        orig_get = srv._srv.RequestHandlerClass.do_GET

        def _status_head(handler: Any) -> None:
            clean = handler.path.lstrip("/")
            if clean.startswith("upstream/"):
                up_key = clean.removeprefix("upstream/")
                seen_head_keys.append(up_key)
                code = forced_status.get(up_key, {}).get("HEAD")
                if code is not None:
                    handler.send_response(code)
                    handler.send_header("Content-Length", "0")
                    handler.end_headers()
                    return
            orig_head(handler)

        def _status_get(handler: Any) -> None:
            clean = handler.path.lstrip("/")
            if clean.startswith("upstream/"):
                up_key = clean.removeprefix("upstream/")
                kind = "RANGE" if handler.headers.get("Range") is not None else "GET"
                code = forced_status.get(up_key, {}).get(kind)
                if code is not None:
                    handler.send_response(code)
                    handler.send_header("Content-Length", "0")
                    handler.end_headers()
                    return
            orig_get(handler)

        srv._srv.RequestHandlerClass.do_HEAD = _status_head
        srv._srv.RequestHandlerClass.do_GET = _status_get

        # P1-1a: comments_index + EPA + FDA + ZOMBIE all 403 -> active agencies only, zero zombie crash!
        forced_status["comments_index.parquet"] = {"HEAD": 403}
        forced_status[epa_key] = {"HEAD": 403}
        forced_status[fda_key] = {"HEAD": 403}
        forced_status[zombie_key] = {"HEAD": 403}
        seen_head_keys.clear()
        pub_no_zombie = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub_no_zombie["status"] == "already_published"
        assert pub_no_zombie["tables"]["comments"]["partitions"] == 2
        assert zombie_key not in seen_head_keys

        # P2-2c: comments_index Range/inspect 403 preserves comments_index v2 with stage == 'inspect'.
        forced_status.clear()
        forced_status["comments_index.parquet"] = {"RANGE": 403}
        pub_idx_inspect = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub_idx_inspect["preserved_refusals"][0]["table_name"] == "comments_index"
        assert pub_idx_inspect["preserved_refusals"][0]["stage"] == "inspect"
        assert pub_idx_inspect["preserved_refusals"][0]["preserved_snapshot_key"] == idx_snap_v2

        # P2-2b: dockets GET 403 holds prior snapshot; clearing 403 on next run recovers new ETag+schema.
        forced_status.clear()
        forced_status["dockets.parquet"] = {"GET": 403}
        srv.upstream_files["dockets.parquet"] = (
            _pq_bytes(pa.table({
                "docket_id": ["EPA-1", "FDA-1", "DOE-1"],
                "agency_code": ["EPA", "FDA", "DOE"],
                "extra_col": ["x", "y", "z"],
            })),
            '"dockets-etag-recover"',
        )
        pub_held = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub_held["tables"]["dockets"]["rows"] == 2
        assert "extra_col" not in pub_held["tables"]["dockets"]["columns"]
        assert pub_held["preserved_refusals"][0]["stage"] == "download"
        forced_status.clear()
        pub_recovered = run_publish(
            tables=tables_arg,
            upstream_base_url=srv.upstream_base_url,
            public_base_url=srv.r2_public_url,
            descriptions_path=desc_path,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=store,
        )
        assert pub_recovered["status"] == "committed"
        assert pub_recovered["tables"]["dockets"]["rows"] == 3
        assert "extra_col" in pub_recovered["tables"]["dockets"]["columns"]
        assert pub_recovered["preserved_refusals"] == []

        # P2-2a: non-403 upstream HTTP errors (500 on HEAD, 401 on GET) fail closed even with prior snapshot.
        forced_status.clear()
        forced_status["dockets.parquet"] = {"HEAD": 500}
        with pytest.raises(UpstreamHttpError) as err500:
            run_publish(
                tables=tables_arg,
                upstream_base_url=srv.upstream_base_url,
                public_base_url=srv.r2_public_url,
                descriptions_path=desc_path,
                mirror_snapshots=True,
                allow_insecure_http=True,
                store=store,
            )
        assert err500.value.status_code == 500

        forced_status["dockets.parquet"] = {"GET": 401}
        srv.upstream_files["dockets.parquet"] = (
            _pq_bytes(pa.table({
                "docket_id": ["EPA-1", "FDA-1", "DOE-1", "DOT-1"],
                "agency_code": ["EPA", "FDA", "DOE", "DOT"],
                "extra_col": ["x", "y", "z", "w"],
            })),
            '"dockets-etag-401"',
        )
        with pytest.raises(UpstreamHttpError) as err401:
            run_publish(
                tables=tables_arg,
                upstream_base_url=srv.upstream_base_url,
                public_base_url=srv.r2_public_url,
                descriptions_path=desc_path,
                mirror_snapshots=True,
                allow_insecure_http=True,
                store=store,
            )
        assert err401.value.status_code == 401

        # P1-2a: truncated-size R2 snapshot fails closed with CATALOG-REMOTE-INTEGRITY.
        forced_status.clear()
        forced_status[epa_key] = {"HEAD": 403}
        orig_epa_bytes = srv.r2_objects[(srv.bucket, epa_snap)]["data"]
        srv.r2_objects[(srv.bucket, epa_snap)]["data"] = orig_epa_bytes[:-5]
        with pytest.raises(CatalogError) as trunc_exc:
            run_publish(
                tables=tables_arg,
                upstream_base_url=srv.upstream_base_url,
                public_base_url=srv.r2_public_url,
                descriptions_path=desc_path,
                mirror_snapshots=True,
                allow_insecure_http=True,
                store=store,
            )
        assert trunc_exc.value.code == "CATALOG-REMOTE-INTEGRITY"

        # P1-2b: same-size corrupted PAR1 trailer magic fails closed with CATALOG-REMOTE-INTEGRITY.
        srv.r2_objects[(srv.bucket, epa_snap)]["data"] = orig_epa_bytes[:-4] + b"XXXX"
        with pytest.raises(CatalogError) as magic_exc:
            run_publish(
                tables=tables_arg,
                upstream_base_url=srv.upstream_base_url,
                public_base_url=srv.r2_public_url,
                descriptions_path=desc_path,
                mirror_snapshots=True,
                allow_insecure_http=True,
                store=store,
            )
        assert magic_exc.value.code == "CATALOG-REMOTE-INTEGRITY"
        srv.r2_objects[(srv.bucket, epa_snap)]["data"] = orig_epa_bytes

    # P1-1b: comments_index 403 when live release contains zero comments snapshot keys fails closed.
    no_comments_dir = tmp_path / "no_comments"
    no_comments_dir.mkdir()
    with _MockR2AndUpstreamServer(bucket="no-comments-bkt") as nc_srv:
        nc_desc = _seed_sample_corpus(nc_srv, no_comments_dir)
        nc_store = nc_srv.make_store()
        # Publish dockets-only so live release has zero comments keys in state["releases"].
        run_publish(
            tables="dockets",
            upstream_base_url=nc_srv.upstream_base_url,
            public_base_url=nc_srv.r2_public_url,
            descriptions_path=nc_desc,
            mirror_snapshots=True,
            allow_insecure_http=True,
            store=nc_store,
        )
        # Seed a verified comments_index snapshot object + stray historical comments object.
        nc_state_key = "ddk-catalogs/civictechdc-spicy-regs/snapshot-state.json"
        nc_state = json.loads(nc_srv.r2_objects[(nc_srv.bucket, nc_state_key)]["data"])
        nc_idx_raw = nc_srv.upstream_files["comments_index.parquet"][0]
        nc_idx_sha = sha256(nc_idx_raw).hexdigest()
        nc_idx_snap = f"ddk-catalogs/civictechdc-spicy-regs/snapshots/comments_index/{nc_idx_sha}.parquet"
        nc_store.put_bytes(nc_idx_snap, nc_idx_raw, content_type="application/vnd.apache.parquet")
        nc_state["objects"]["comments_index.parquet"] = {
            "table_name": "comments_index",
            "upstream_key": "comments_index.parquet",
            "upstream_url": f"{nc_srv.upstream_base_url}/comments_index.parquet",
            "partition_values": {},
            "etag": '"idx-etag-1"',
            "size": len(nc_idx_raw),
            "sha256": nc_idx_sha,
            "blake3": blake3(nc_idx_raw).hexdigest(),
            "md5": md5(nc_idx_raw).hexdigest(),
            "footer_sha256": compute_parquet_footer_sha256(io.BytesIO(nc_idx_raw), len(nc_idx_raw)),
            "rows": int(pq.ParquetFile(io.BytesIO(nc_idx_raw)).metadata.num_rows),
            "snapshot_key": nc_idx_snap,
            "updated_at": "2026-12-02T12:00:00Z",
        }
        nc_state["objects"]["comments/agency/agency_code=GHOST/part-0.parquet"] = {
            "table_name": "comments",
            "upstream_key": "comments/agency/agency_code=GHOST/part-0.parquet",
            "upstream_url": f"{nc_srv.upstream_base_url}/comments/agency/agency_code=GHOST/part-0.parquet",
            "partition_values": {"agency_code": "GHOST"},
            "etag": '"ghost-etag"',
            "size": 100,
            "sha256": "e" * 64,
            "blake3": "f" * 64,
            "md5": "0" * 32,
            "footer_sha256": "1" * 64,
            "rows": 1,
            "snapshot_key": (
                "ddk-catalogs/civictechdc-spicy-regs/snapshots/comments/agency_code=GHOST/x.parquet"
            ),
            "updated_at": "2026-12-01T12:00:00Z",
        }
        nc_srv.r2_objects[(nc_srv.bucket, nc_state_key)]["data"] = json.dumps(nc_state).encode("utf-8")
        nc_orig_head = nc_srv._srv.RequestHandlerClass.do_HEAD

        def _nc_head(handler: Any) -> None:
            if handler.path.lstrip("/") == "upstream/comments_index.parquet":
                handler.send_response(403)
                handler.send_header("Content-Length", "0")
                handler.end_headers()
                return
            nc_orig_head(handler)

        nc_srv._srv.RequestHandlerClass.do_HEAD = _nc_head
        with pytest.raises(UpstreamHttpError) as nc_exc:
            run_publish(
                tables=tables_arg,
                upstream_base_url=nc_srv.upstream_base_url,
                public_base_url=nc_srv.r2_public_url,
                descriptions_path=nc_desc,
                mirror_snapshots=True,
                allow_insecure_http=True,
                store=nc_store,
            )
        assert nc_exc.value.status_code == 403
