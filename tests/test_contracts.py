"""Tests for ODCS v3.2.0 contract generation across Arrow types and Hive-partitioned comments."""

from __future__ import annotations

import io
from collections import Counter
from datetime import date, datetime, time, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ddk.catalog_access import match_relationship_rows, row_identity_names
from ddk.documents import validate_document
from ddk.publication import verify_parquet_schema_parity

from spicy_regs_ddk_bridge.contracts import (
    SPICYREGS_RELATIONSHIP_SPECS,
    build_odcs_contract,
    build_spicyregs_relationships,
)
from spicy_regs_ddk_bridge.tables import TABLES_BY_NAME, TableSpec, resolve_selected_tables


def test_table_registry_covers_all_31_tables() -> None:
    all_specs = resolve_selected_tables("all")
    assert len(all_specs) == 31
    required = {s.name for s in all_specs if s.required}
    assert required == {"dockets", "documents", "comments", "comments_index", "agency_stats"}
    assert TABLES_BY_NAME["comments"].is_partitioned is True
    assert TABLES_BY_NAME["comments"].partition_keys == ("agency_code",)

    layer_counts = Counter(s.layer for s in all_specs)
    assert dict(layer_counts) == {"source": 21, "extracted": 1, "linked": 3, "answers": 6}
    for s in all_specs:
        assert s.role in {"original", "source_record", "derived", "application", "evidence"}
        assert s.origin in {"publisher", "third_party", "rule", "human", "model"}
    assert TABLES_BY_NAME["court_dockets"].origin == "third_party"
    spa = TABLES_BY_NAME["state_program_approvals"]
    assert (spa.layer, spa.role) == ("extracted", "derived")
    assert (TABLES_BY_NAME["fr_docket_links"].layer, TABLES_BY_NAME["fr_docket_links"].role) == (
        "linked",
        "derived",
    )
    assert (TABLES_BY_NAME["agency_stats"].layer, TABLES_BY_NAME["agency_stats"].role) == (
        "answers",
        "application",
    )

    subset = resolve_selected_tables("dockets, agency_stats, comments")
    assert [s.name for s in subset] == ["dockets", "agency_stats", "comments"]

    with pytest.raises(ValueError, match="Unknown spicy-regs table"):
        resolve_selected_tables("dockets,nonexistent_table")


def test_odcs_contract_scalar_and_nested_parity_v2(tmp_path: Path) -> None:
    """Common Arrow types without decimal/naive-ts pass both single-table and batch Parquet parity."""
    tbl = pa.table({
        "id": pa.array(["a", "b"], type=pa.string()),
        "big_text": pa.array(["long1", "long2"], type=pa.large_string()),
        "i32": pa.array([1, 2], type=pa.int32()),
        "i64": pa.array([10, 20], type=pa.int64()),
        "u64": pa.array([100, 200], type=pa.uint64()),
        "f32": pa.array([1.25, 2.5], type=pa.float32()),
        "f64": pa.array([3.5, 4.5], type=pa.float64()),
        "flag": pa.array([True, False], type=pa.bool_()),
        "dt": pa.array([date(2026, 1, 1), date(2026, 1, 2)], type=pa.date32()),
        "ts": pa.array(
            [
                datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc),
                datetime(2026, 1, 2, 12, 0, tzinfo=timezone.utc),
            ],
            type=pa.timestamp("us", tz="UTC"),
        ),
        "tags": pa.array([["x"], ["y", "z"]], type=pa.list_(pa.string())),
        "meta": pa.array([{"k": "a", "n": 1}, {"k": "b", "n": 2}], type=pa.struct([
            pa.field("k", pa.string()),
            pa.field("n", pa.int64()),
        ])),
    })
    pq_path = tmp_path / "rich_v2.parquet"
    pq.write_table(tbl, pq_path)

    spec = TableSpec(name="rich_v2", upstream_key="rich_v2.parquet")
    contract = build_odcs_contract(
        spec,
        pq.read_schema(pq_path),
        table_doc={"summary": "Test rich table", "columns": {"id": "Primary ID"}},
    )
    assert contract["apiVersion"] == "v3.2.0"
    assert contract["kind"] == "DataContract"
    assert validate_document(contract, "dataset") == []

    parity = verify_parquet_schema_parity(pq_path, contract, table_name="rich_v2")
    assert parity["status"] == "passed"
    props_by_name = {p["name"]: p for p in contract["schema"][0]["properties"]}
    assert props_by_name["id"]["description"] == "Primary ID"
    assert props_by_name["big_text"]["physicalType"] == "large_string"
    assert props_by_name["u64"]["physicalType"] == "uint64"


def test_odcs_contract_v3_types_decimal_binary_naive_timestamp_and_map(tmp_path: Path) -> None:
    """Decimal, binary, and timezone-naive timestamps trigger consistent V3 ODCS contracts and pass parity."""
    tbl = pa.table({
        "id": pa.array(["x", "y"], type=pa.string()),
        "i32": pa.array([1, 2], type=pa.int32()),
        "i64": pa.array([10, 20], type=pa.int64()),
        "u64": pa.array([100, 200], type=pa.uint64()),
        "f32": pa.array([0.5, 1.5], type=pa.float32()),
        "f64": pa.array([1.25, 2.25], type=pa.float64()),
        "flag": pa.array([True, False], type=pa.bool_()),
        "raw": pa.array([b"abc", b"def"], type=pa.binary()),
        "dt": pa.array([date(2026, 2, 1), date(2026, 2, 2)], type=pa.date32()),
        "ts_naive": pa.array(
            [datetime(2026, 2, 1, 8, 30), datetime(2026, 2, 2, 9, 45)],
            type=pa.timestamp("us"),
        ),
        "ts_utc": pa.array(
            [
                datetime(2026, 2, 1, 8, 30, tzinfo=timezone.utc),
                datetime(2026, 2, 2, 9, 45, tzinfo=timezone.utc),
            ],
            type=pa.timestamp("us", tz="UTC"),
        ),
        "amt": pa.array([Decimal("12.34"), Decimal("56.78")], type=pa.decimal128(10, 2)),
        "tags": pa.array([["a"], ["b"]], type=pa.list_(pa.string())),
        "nested": pa.array([{"sub": 1}, {"sub": 2}], type=pa.struct([pa.field("sub", pa.int64())])),
    })
    pq_path = tmp_path / "rich_v3.parquet"
    pq.write_table(tbl, pq_path)

    spec = TableSpec(name="rich_v3", upstream_key="rich_v3.parquet")
    contract = build_odcs_contract(spec, pq.read_schema(pq_path))
    assert validate_document(contract, "dataset") == []

    parity = verify_parquet_schema_parity(pq_path, contract, table_name="rich_v3")
    assert parity["status"] == "passed"
    assert parity["profile"] == "urn:ddk:metadata:arrow-odcs:3"

    # Also verify time and map types generate valid ODCS v3.2.0 contracts without crashing
    extra_schema = pa.schema([
        pa.field("tm", pa.time64("us")),
        pa.field("attrs", pa.map_(pa.string(), pa.int64())),
        pa.field("fixed_bin", pa.binary(16)),
        pa.field("big_dec", pa.decimal256(40, 4)),
    ])
    extra_contract = build_odcs_contract(
        TableSpec(name="extra_types", upstream_key="extra_types.parquet"),
        extra_schema,
    )
    assert validate_document(extra_contract, "dataset") == []
    extra_props = {p["name"]: p for p in extra_contract["schema"][0]["properties"]}
    assert extra_props["attrs"]["logicalType"] == "map"
    assert extra_props["fixed_bin"]["physicalType"] == "fixed[16]"
    assert extra_props["big_dec"]["physicalType"] == "decimal256(40,4)"
    assert time(12, 0).isoformat()


def test_comments_hive_15_physical_columns_and_agency_code_metadata(tmp_path: Path) -> None:
    """comments ODCS schema declares 15 physical cols + Hive partition key `agency_code` with parity."""
    physical_cols = [
        "comment_id",
        "docket_id",
        "first_name",
        "last_name",
        "organization",
        "category",
        "title",
        "comment",
        "document_type",
        "posted_date",
        "modify_date",
        "receive_date",
        "attachments_json",
        "text_content",
        "text_extraction_status",
    ]
    tbl = pa.table({col: pa.array(["v1"], type=pa.string()) for col in physical_cols})
    pq_path = tmp_path / "comments_part.parquet"
    pq.write_table(tbl, pq_path)
    raw = pq_path.read_bytes()

    table_doc = {
        "summary": "Public comments partitioned by agency_code.",
        "columns": {
            "comment_id": "Unique comment ID.",
            "agency_code": "Receiving agency's short code (Hive partition column).",
        },
    }
    contract = build_odcs_contract(
        TABLES_BY_NAME["comments"],
        pq.read_schema(io.BytesIO(raw)),
        table_doc=table_doc,
    )
    assert validate_document(contract, "dataset") == []

    schema_obj = contract["schema"][0]
    prop_names = [p["name"] for p in schema_obj["properties"]]
    assert len(prop_names) == 16
    assert prop_names == [*physical_cols, "agency_code"]
    props_by_name = {p["name"]: p for p in schema_obj["properties"]}
    assert props_by_name["agency_code"] == {
        "name": "agency_code",
        "logicalType": "string",
        "physicalType": "string",
        "required": True,
        "description": "Receiving agency's short code (Hive partition column).",
        "customProperties": [
            {"vendor": "ddk", "property": "concept", "value": "urn:ddk:regulatory:concept:agency-code"},
            {"vendor": "ddk", "property": "conceptKind", "value": "identifier"},
            {
                "vendor": "ddk",
                "property": "conceptDescription",
                "value": (
                    "Federal agency short acronym used across Regulations.gov, OIRA, "
                    "and Unified Agenda tables."
                ),
            },
        ],
    }
    assert any(
        cp.get("vendor") == "ddk"
        and cp.get("property") == "concept"
        and cp.get("value") == "urn:ddk:regulatory:concept:docket-id"
        for cp in props_by_name["docket_id"].get("customProperties", ())
    )
    assert "agency_code" in schema_obj["description"]
    assert schema_obj["customProperties"] == [
        {
            "property": "hive_partition_keys",
            "value": [
                {
                    "name": "agency_code",
                    "description": "Receiving agency's short code (Hive partition column).",
                }
            ],
        }
    ]

    # Must pass both single-table and batch parity checks when Hive partition_keys are declared.
    assert (
        verify_parquet_schema_parity(
            pq_path,
            contract,
            table_name="comments",
            partition_keys=("agency_code",),
        )["status"]
        == "passed"
    )
    batch_res = verify_parquet_schema_parity(
        {"comments": contract},
        {"comments": raw},
        partition_keys_by_table={"comments": ("agency_code",)},
    )
    assert batch_res["comments"]["columns"] == [*physical_cols, "agency_code"]


@pytest.mark.parametrize(("name", "key"), [
    ("federal_register", ("document_number", "publication_date")),
    ("state_program_approvals", ("document_number", "publication_date", "jurisdiction")),
])
def test_register_keys_require_every_component(name: str, key: tuple[str, ...]) -> None:
    schema = pa.schema([(col, pa.string()) for col in reversed(key)])
    contract = build_odcs_contract(TABLES_BY_NAME[name], schema)
    assert validate_document(contract, "dataset") == []
    assert row_identity_names(contract["schema"][0]) == list(key)
    for i in range(len(schema)):
        partial = build_odcs_contract(TABLES_BY_NAME[name], schema.remove(i))
        assert row_identity_names(partial["schema"][0]) is None


def test_repeated_docket_labels_match_without_a_unique_link_key() -> None:
    link = {"document_number": "00-111", "publication_date": "2000-01-14", "docket_id": "A"}
    links = [link, link, {**link, "docket_id": "B"}]
    dockets = [{"docket_id": "A"}, {"docket_id": "B"}]
    contracts = {
        name: build_odcs_contract(TABLES_BY_NAME[name], pa.Table.from_pylist(rows).schema)
        for name, rows in (("fr_docket_links", links), ("dockets", dockets))
    }
    assert validate_document(contracts["fr_docket_links"], "dataset") == []
    assert row_identity_names(contracts["fr_docket_links"]["schema"][0]) is None
    relationship, = build_spicyregs_relationships(contracts)
    assert relationship["cardinality"] == "many_to_one"
    matches = match_relationship_rows(relationship, links, dockets)
    assert [(m["sourceIndex"], m["targetIndex"]) for m in matches] == [(0, 0), (1, 0), (2, 1)]


def test_register_relationships_distinguish_dates_and_keep_every_reference() -> None:
    # SpicyGov holds both January publications. The references below are synthetic.
    register = [
        {"document_number": "00-111", "publication_date": "2000-01-14", "document_type": "Rule"},
        {"document_number": "00-111", "publication_date": "2000-01-18", "document_type": "Notice"},
        {"document_number": "2026-23235", "publication_date": "2026-11-16", "document_type": "Proposed Rule"},
        {"document_number": "2026-15984", "publication_date": "2026-08-06", "document_type": "Rule"},
    ]
    documents = [
        {"document_id": "1", "fr_doc_num": "00-111", "posted_date": "2000-01-14"},
        {"document_id": "2", "fr_doc_num": "00-111", "posted_date": "2000-01-18"},
    ]
    links = [
        {"docket_id": "A", "document_number": "00-111", "publication_date": "2000-01-14"},
        {"docket_id": "A", "document_number": "00-111", "publication_date": "2000-01-18"},
        {"docket_id": "B", "document_number": "00-111", "publication_date": "2000-01-14"},
        {"docket_id": "C", "document_number": "00-111", "publication_date": None},
    ]
    actions = [
        {"jurisdiction": "AK", "document_number": "2026-23235", "publication_date": "2026-11-16"},
        {"jurisdiction": "AK", "document_number": "2026-15984", "publication_date": "2026-08-06"},
        # Mismatched number and date must not resolve to either Alaska action.
        {"jurisdiction": "AK", "document_number": "2026-15984", "publication_date": "2026-11-16"},
    ]
    rows = {
        "federal_register": register, "documents": documents,
        "fr_docket_links": links, "state_program_approvals": actions,
    }
    contracts = {
        name: build_odcs_contract(TABLES_BY_NAME[name], pa.Table.from_pylist(records).schema)
        for name, records in rows.items()
    }
    rels = {r["source"]["dataset"]: r for r in build_spicyregs_relationships(contracts)}
    candidates = rels["documents"]
    assert candidates["cardinality"] == "many_to_many"
    assert "ambiguous" in candidates["meaning"]
    matches = match_relationship_rows(candidates, documents, register)
    assert [(m["sourceIndex"], m["targetIndex"]) for m in matches] == [(0, 0), (0, 1), (1, 0), (1, 1)]

    docket = rels["fr-docket-links"]
    assert docket["cardinality"] == "many_to_one"
    matches = match_relationship_rows(docket, [*links, links[0]], register)
    assert [(m["sourceIndex"], m["targetIndex"]) for m in matches] == [(0, 0), (1, 1), (2, 0), (4, 0)]
    state = rels["state-program-approvals"]
    assert state["cardinality"] == "many_to_one"
    matches = match_relationship_rows(state, actions, register)
    assert [(m["sourceIndex"], m["targetRow"]["document_type"]) for m in matches] == [
        (0, "Proposed Rule"), (1, "Rule"),
    ]

    for name in ("fr_docket_links", "state_program_approvals"):
        schema = pa.Table.from_pylist(rows[name]).drop(["publication_date"]).schema
        partial = build_odcs_contract(TABLES_BY_NAME[name], schema)
        subset = {name: partial, "federal_register": contracts["federal_register"]}
        assert not build_spicyregs_relationships(subset)
    contracts["federal_register"] = build_odcs_contract(
        TABLES_BY_NAME["federal_register"], pa.schema([("document_number", pa.string())])
    )
    assert not build_spicyregs_relationships(contracts)


def test_spicyregs_relationships_all_31_tables_and_subset_filtering() -> None:
    """All verified relationships build for the full corpus and filter cleanly for subsets."""
    schemas_by_table: dict[str, pa.Schema] = {
        "dockets": pa.schema([
            ("docket_id", pa.string()), ("agency_code", pa.string()), ("rin", pa.string()),
        ]),
        "documents": pa.schema([
            ("document_id", pa.string()), ("docket_id", pa.string()),
            ("agency_code", pa.string()), ("fr_doc_num", pa.string()),
        ]),
        "comments": pa.schema([
            ("comment_id", pa.string()), ("docket_id", pa.string()),
            ("organization", pa.string()), ("agency_code", pa.string()),
        ]),
        "comments_index": pa.schema([("agency_code", pa.string()), ("docket_id", pa.string())]),
        "agency_stats": pa.schema([("agency_code", pa.string())]),
        "feed_summary": pa.schema([("docket_id", pa.string()), ("agency_code", pa.string())]),
        "agency_monthly_volume": pa.schema([("agency_code", pa.string())]),
        "docket_daily_comment_volume": pa.schema([("docket_id", pa.string()), ("agency_code", pa.string())]),
        "rulemaking_lifecycles": pa.schema([("docket_id", pa.string()), ("agency_code", pa.string())]),
        "fr_docket_links": pa.schema([("docket_id", pa.string()), ("document_number", pa.string())]),
        "discovery_signals": pa.schema([("agency_code", pa.string())]),
        "cfr_sections": pa.schema(
            [("granule_id", pa.string()), ("part", pa.string()), ("title", pa.string())]
        ),
        "congress_bills": pa.schema([("bill_id", pa.string())]),
        "unified_agenda": pa.schema([("rin", pa.string()), ("agency_code", pa.string())]),
        "oira_reviews": pa.schema([("rin", pa.string()), ("agency_code", pa.string())]),
        "oira_meetings": pa.schema([
            ("rin", pa.string()), ("agency_code", pa.string()), ("meeting_date", pa.string()),
            ("requestor_organization", pa.string()), ("requestor_name", pa.string()),
        ]),
        "federal_register": pa.schema([("document_number", pa.string())]),
        "state_program_approvals": pa.schema([
            ("document_number", pa.string()), ("jurisdiction", pa.string()),
            ("cfr_title", pa.int64()), ("cfr_part", pa.int64()),
        ]),
        "state_actions": pa.schema([("jurisdiction", pa.string()), ("action_id", pa.int64())]),
        "state_stages": pa.schema([
            ("jurisdiction", pa.string()), ("stage_id", pa.int64()), ("action_id", pa.int64()),
        ]),
        "state_comments": pa.schema([
            ("jurisdiction", pa.string()), ("stage_id", pa.int64()), ("comment_id", pa.int64()),
        ]),
        "sam_entities": pa.schema([("uei", pa.string()), ("legal_business_name", pa.string())]),
        "lobbying_filings": pa.schema([("filing_uuid", pa.string()), ("client_name", pa.string())]),
        "fec_committees": pa.schema([("committee_id", pa.string())]),
        "org_committee_links": pa.schema([("organization", pa.string()), ("committee_id", pa.string())]),
        "gao_reports": pa.schema([("report_id", pa.string())]),
        "crs_reports": pa.schema([("report_id", pa.string())]),
        "court_dockets": pa.schema([("cl_docket_id", pa.string()), ("parties_json", pa.string())]),
        "usaspending_recipients": pa.schema([("recipient_id", pa.string()), ("uei", pa.string())]),
        "fcc_proceedings": pa.schema([("name", pa.string())]),
        "fcc_filings": pa.schema([
            ("id_submission", pa.string()), ("proceeding_names_json", pa.string()),
        ]),
    }
    for table in ("federal_register", "fr_docket_links", "state_program_approvals"):
        schemas_by_table[table] = schemas_by_table[table].append(pa.field("publication_date", pa.string()))
    contracts = {
        spec.name: build_odcs_contract(spec, schemas_by_table[spec.name])
        for spec in resolve_selected_tables("all")
    }
    rels = build_spicyregs_relationships(contracts)
    assert len(rels) == len(SPICYREGS_RELATIONSHIP_SPECS) == 35
    assert len({r["id"] for r in rels}) == 35
    fcc_rel = next(r for r in rels if r["source"]["dataset"] == "fcc-filings")
    assert fcc_rel["match"] == "project_rule"
    assert fcc_rel["rule"]["id"] == "urn:civictechdc:spicy-regs:rule:json-array-contains"

    # Subset builds only relationships whose both endpoints & columns exist
    subset_contracts = {k: contracts[k] for k in ("dockets", "documents", "agency_stats")}
    subset_rels = build_spicyregs_relationships(subset_contracts)
    assert [r["id"].rsplit(":", 1)[-1] for r in subset_rels] == [
        "documents-docket",
        "dockets-agency",
        "documents-agency",
    ]

