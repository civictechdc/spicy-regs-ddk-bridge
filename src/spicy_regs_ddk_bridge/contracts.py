"""Convert observed PyArrow schemas and spicy-regs descriptions into ODCS v3.2.0 contracts."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import pyarrow as pa

from .tables import TableSpec

SPICYREGS_CONCEPTS: dict[str, dict[str, str]] = {
    "urn:ddk:regulatory:concept:docket-id": {
        "conceptKind": "identifier",
        "description": (
            "Regulations.gov rulemaking or non-rulemaking docket identifier (e.g. EPA-HQ-OAR-2023-0072)."
        ),
    },
    "urn:ddk:regulatory:concept:agency-code": {
        "conceptKind": "identifier",
        "description": (
            "Federal agency short acronym used across Regulations.gov, OIRA, and Unified Agenda tables."
        ),
    },
    "urn:ddk:regulatory:concept:federal-register-document-number": {
        "conceptKind": "identifier",
        "description": (
            "Federal Register document number assigned to published agency rules "
            "and notices."
        ),
    },
    "urn:ddk:regulatory:concept:rin": {
        "conceptKind": "identifier",
        "description": (
            "Regulation Identifier Number assigned by the Regulatory Information Service Center."
        ),
    },
    "urn:ddk:regulatory:concept:jurisdiction": {
        "conceptKind": "identifier",
        "description": (
            "State or federal jurisdiction code linking state rulemaking and delegated program approvals."
        ),
    },
    "urn:ddk:fec:concept:committee-id": {
        "conceptKind": "identifier",
        "description": "Federal Election Commission committee identifier (e.g. C00000935).",
    },
    "urn:ddk:fec:concept:candidate-id": {
        "conceptKind": "identifier",
        "description": "Federal Election Commission candidate identifier (e.g. P80001571).",
    },
    "urn:ddk:entity:concept:uei": {
        "conceptKind": "identifier",
        "description": (
            "Unique Entity Identifier (SAM.gov / USAspending) for registered federal awardees."
        ),
    },
    "urn:ddk:entity:concept:ein": {
        "conceptKind": "identifier",
        "description": "IRS Employer Identification Number (multiple-multiplicity attribute, never a sole merge key).",
    },
    "urn:ddk:corporate:concept:sec-cik": {
        "conceptKind": "identifier",
        "description": "SEC EDGAR 10-digit Central Index Key identifying a reporting issuer or owner.",
    },
    "urn:ddk:lobbying:concept:lda-registrant-id": {
        "conceptKind": "identifier",
        "description": "Senate Lobbying Disclosure Act registrant firm or organization identifier.",
    },
    "urn:ddk:lobbying:concept:lda-client-id": {
        "conceptKind": "identifier",
        "description": "Senate Lobbying Disclosure Act client organization identifier.",
    },
    "urn:ddk:lobbying:concept:lda-lobbyist-id": {
        "conceptKind": "identifier",
        "description": "Senate Lobbying Disclosure Act registered individual lobbyist identifier.",
    },
    "urn:ddk:gpo:concept:package-id": {
        "conceptKind": "identifier",
        "description": "GovInfo package identifier (e.g. CFR-2024-title40-vol1).",
    },
    "urn:ddk:legislative:concept:bill-id": {
        "conceptKind": "identifier",
        "description": "Congressional bill or resolution identifier.",
    },
    "urn:ddk:regulatory:concept:organization-name": {
        "conceptKind": "attribute",
        "description": (
            "Subscribing or commenting organization name across public comment and FEC link tables."
        ),
    },
}

TABLE_COLUMN_CONCEPTS: dict[tuple[str, str], str] = {
    # docket_id
    ("dockets", "docket_id"): "urn:ddk:regulatory:concept:docket-id",
    ("documents", "docket_id"): "urn:ddk:regulatory:concept:docket-id",
    ("comments", "docket_id"): "urn:ddk:regulatory:concept:docket-id",
    ("comments_index", "docket_id"): "urn:ddk:regulatory:concept:docket-id",
    ("docket_daily_comment_volume", "docket_id"): "urn:ddk:regulatory:concept:docket-id",
    ("feed_summary", "docket_id"): "urn:ddk:regulatory:concept:docket-id",
    ("rulemaking_lifecycles", "docket_id"): "urn:ddk:regulatory:concept:docket-id",
    ("fr_docket_links", "docket_id"): "urn:ddk:regulatory:concept:docket-id",
    # agency_code
    ("agency_stats", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("dockets", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("documents", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("comments", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("comments_index", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("agency_monthly_volume", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("discovery_signals", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("docket_daily_comment_volume", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("feed_summary", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("rulemaking_lifecycles", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("unified_agenda", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("oira_reviews", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    ("oira_meetings", "agency_code"): "urn:ddk:regulatory:concept:agency-code",
    # Federal Register document_number
    ("federal_register", "document_number"): "urn:ddk:regulatory:concept:federal-register-document-number",
    ("documents", "fr_doc_num"): "urn:ddk:regulatory:concept:federal-register-document-number",
    ("fr_docket_links", "document_number"): "urn:ddk:regulatory:concept:federal-register-document-number",
    ("state_program_approvals", "document_number"): "urn:ddk:regulatory:concept:federal-register-document-number",
    # RIN
    ("dockets", "rin"): "urn:ddk:regulatory:concept:rin",
    ("unified_agenda", "rin"): "urn:ddk:regulatory:concept:rin",
    ("oira_reviews", "rin"): "urn:ddk:regulatory:concept:rin",
    ("oira_meetings", "rin"): "urn:ddk:regulatory:concept:rin",
    # State jurisdiction
    ("state_actions", "jurisdiction"): "urn:ddk:regulatory:concept:jurisdiction",
    ("state_stages", "jurisdiction"): "urn:ddk:regulatory:concept:jurisdiction",
    ("state_comments", "jurisdiction"): "urn:ddk:regulatory:concept:jurisdiction",
    ("state_program_approvals", "jurisdiction"): "urn:ddk:regulatory:concept:jurisdiction",
    # FEC committee_id
    ("fec_committees", "committee_id"): "urn:ddk:fec:concept:committee-id",
    ("org_committee_links", "committee_id"): "urn:ddk:fec:concept:committee-id",
    # SAM / USAspending UEI & entity identifiers
    ("sam_entities", "uei"): "urn:ddk:entity:concept:uei",
    ("usaspending_recipients", "uei"): "urn:ddk:entity:concept:uei",
    ("lobbying_filings", "registrant_id"): "urn:ddk:lobbying:concept:lda-registrant-id",
    ("lobbying_filings", "client_id"): "urn:ddk:lobbying:concept:lda-client-id",
    ("lobbying_filings", "lobbyist_id"): "urn:ddk:lobbying:concept:lda-lobbyist-id",
    ("fec_committees", "candidate_id"): "urn:ddk:fec:concept:candidate-id",
    # Standalone cross-stack identifiers
    ("cfr_sections", "package_id"): "urn:ddk:gpo:concept:package-id",
    ("congress_bills", "bill_id"): "urn:ddk:legislative:concept:bill-id",
    # Commenter organization name
    ("comments", "organization"): "urn:ddk:regulatory:concept:organization-name",
    ("org_committee_links", "organization"): "urn:ddk:regulatory:concept:organization-name",
    ("state_comments", "organization"): "urn:ddk:regulatory:concept:organization-name",
}


@dataclass(frozen=True)
class _RelSpec:
    slug: str
    source_table: str
    source_cols: tuple[str, ...]
    target_table: str
    target_cols: tuple[str, ...]
    cardinality: str
    meaning: str
    match: str = "equal"
    rule_id: str | None = None


SPICYREGS_RELATIONSHIP_SPECS: tuple[_RelSpec, ...] = (
    # Regulations.gov core docket joins (7)
    _RelSpec(
        "documents-docket", "documents", ("docket_id",), "dockets", ("docket_id",),
        "many_to_one", "Each regulatory document belongs to a docket.",
    ),
    _RelSpec(
        "comments-docket", "comments", ("docket_id",), "dockets", ("docket_id",),
        "many_to_one", "Each public comment is filed under a docket.",
    ),
    _RelSpec(
        "comments-index-docket", "comments_index", ("docket_id",), "dockets", ("docket_id",),
        "many_to_one", "Comment index rollups reference dockets.",
    ),
    _RelSpec(
        "docket-daily-volume-docket",
        "docket_daily_comment_volume",
        ("docket_id",),
        "dockets",
        ("docket_id",),
        "many_to_one",
        "Daily comment counts roll up per docket.",
    ),
    _RelSpec(
        "feed-summary-docket", "feed_summary", ("docket_id",), "dockets", ("docket_id",),
        "many_to_one", "Feed summary rows point to source dockets.",
    ),
    _RelSpec(
        "rulemaking-lifecycles-docket", "rulemaking_lifecycles", ("docket_id",), "dockets", ("docket_id",),
        "many_to_one", "Rulemaking lifecycle events link to dockets.",
    ),
    _RelSpec(
        "fr-docket-links-docket", "fr_docket_links", ("docket_id",), "dockets", ("docket_id",),
        "many_to_one", "Matched Federal Register-to-docket links reference dockets.",
    ),
    # Federal Register document_number joins (3)
    _RelSpec(
        "documents-federal-register", "documents", ("fr_doc_num",), "federal_register", ("document_number",),
        "many_to_one", "Regulations.gov documents cite Federal Register document numbers.",
    ),
    _RelSpec(
        "fr-docket-links-federal-register",
        "fr_docket_links", ("document_number",), "federal_register", ("document_number",),
        "many_to_one", "FR-docket links reference Federal Register entries.",
    ),
    _RelSpec(
        "state-program-approvals-federal-register",
        "state_program_approvals", ("document_number",), "federal_register", ("document_number",),
        "many_to_one", "Extracted state program approvals originate from Federal Register notices.",
    ),
    # Agency rollups (12)
    *(
        _RelSpec(
            f"{tname.replace('_', '-')}-agency",
            tname,
            ("agency_code",),
            "agency_stats",
            ("agency_code",),
            "many_to_one",
            f"{tname} records aggregate under agency_stats by agency_code.",
        )
        for tname in (
            "dockets",
            "documents",
            "comments",
            "comments_index",
            "agency_monthly_volume",
            "discovery_signals",
            "docket_daily_comment_volume",
            "feed_summary",
            "rulemaking_lifecycles",
            "unified_agenda",
            "oira_reviews",
            "oira_meetings",
        )
    ),
    # Unified Agenda / OIRA RIN joins (4)
    _RelSpec(
        "dockets-unified-agenda", "dockets", ("rin",), "unified_agenda", ("rin",),
        "many_to_many", "Dockets link to Unified Agenda regulatory entries via RIN.",
    ),
    _RelSpec(
        "oira-reviews-unified-agenda", "oira_reviews", ("rin",), "unified_agenda", ("rin",),
        "many_to_many", "OIRA reviews link to Unified Agenda entries via RIN.",
    ),
    _RelSpec(
        "oira-meetings-unified-agenda", "oira_meetings", ("rin",), "unified_agenda", ("rin",),
        "many_to_many", "OIRA meetings link to Unified Agenda entries via RIN.",
    ),
    _RelSpec(
        "oira-meetings-oira-reviews", "oira_meetings", ("rin",), "oira_reviews", ("rin",),
        "many_to_many", "OIRA stakeholder meetings correlate with OIRA review records via RIN.",
    ),
    # State rulemaking hierarchy (2)
    _RelSpec(
        "state-stages-action",
        "state_stages", ("jurisdiction", "action_id"), "state_actions", ("jurisdiction", "action_id"),
        "many_to_one", "State rulemaking stages belong to a state regulatory action.",
    ),
    _RelSpec(
        "state-comments-stage",
        "state_comments", ("jurisdiction", "stage_id"), "state_stages", ("jurisdiction", "stage_id"),
        "many_to_one", "State public comments belong to a state rulemaking stage.",
    ),
    # FEC & Commenter organizations (2)
    _RelSpec(
        "org-committee-links-fec",
        "org_committee_links", ("committee_id",), "fec_committees", ("committee_id",),
        "many_to_one", "Organization-to-FEC committee links resolve committee records.",
    ),
    _RelSpec(
        "org-committee-links-comments-org",
        "org_committee_links", ("organization",), "comments", ("organization",),
        "many_to_many", "Matched commenter organization names join back to public comments.",
    ),
    # SAM / USAspending recipients (1)
    _RelSpec(
        "usaspending-recipients-sam",
        "usaspending_recipients", ("uei",), "sam_entities", ("uei",),
        "many_to_one", "USAspending recipients join SAM.gov entity registrations on UEI.",
    ),
    _RelSpec(
        "state-program-approvals-cfr-part",
        "state_program_approvals", ("cfr_title", "cfr_part"), "cfr_sections", ("title", "part"),
        "many_to_many", "Sections across all CFR editions in the title and part cited by the state program action.",
        match="project_rule", rule_id="urn:civictechdc:spicy-regs:rule:decimal-title-part-match",
    ),
    _RelSpec(
        "lobbying-client-commenter", "lobbying_filings", ("client_name",),
        "org_committee_links", ("organization",), "many_to_many",
        "The lobbying client and commenting organization filed under the same name. "
        "Exact name match only; not a verified identity link.",
    ),
    _RelSpec(
        "court-party-sam-name", "court_dockets", ("parties_json",),
        "sam_entities", ("legal_business_name",), "many_to_many",
        "A named court party matches the registered legal name of a federal entity. "
        "Exact name match only; not a verified identity link.",
        match="project_rule", rule_id="urn:civictechdc:spicy-regs:rule:json-array-contains",
    ),
    # FCC filings JSON proceeding names -> proceedings (1)
    _RelSpec(
        "fcc-filings-proceedings",
        "fcc_filings",
        ("proceeding_names_json",),
        "fcc_proceedings",
        ("name",),
        "many_to_many",
        "FCC ECFS filings list proceeding docket names in JSON matching FCC proceeding records.",
        match="project_rule",
        rule_id="urn:civictechdc:spicy-regs:rule:json-array-contains",
    ),
)


def _concept_custom_properties(table_name: str, col_name: str) -> list[dict[str, Any]]:
    concept_urn = TABLE_COLUMN_CONCEPTS.get((table_name, col_name))
    if concept_urn is None:
        return []
    meta = SPICYREGS_CONCEPTS[concept_urn]
    props: list[dict[str, Any]] = [
        {"vendor": "ddk", "property": "concept", "value": concept_urn},
        {"vendor": "ddk", "property": "conceptKind", "value": meta["conceptKind"]},
    ]
    if meta.get("description"):
        props.append({
            "vendor": "ddk",
            "property": "conceptDescription",
            "value": meta["description"],
        })
    return props


def build_spicyregs_relationships(
    contracts_by_table: Mapping[str, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Build verified DDK catalog relationships filtered dynamically to present tables and columns."""
    prop_types_by_table: dict[str, dict[str, str | None]] = {}
    for table_name, contract in contracts_by_table.items():
        schemas = contract.get("schema")
        if not isinstance(schemas, Sequence) or not schemas:
            continue
        props = schemas[0].get("properties") if isinstance(schemas[0], Mapping) else ()
        prop_types_by_table[table_name] = {
            p["name"]: p.get("logicalType")
            for p in (props or ())
            if isinstance(p, Mapping) and isinstance(p.get("name"), str)
        }

    relationships: list[dict[str, Any]] = []
    for spec in SPICYREGS_RELATIONSHIP_SPECS:
        src_cols = prop_types_by_table.get(spec.source_table)
        tgt_cols = prop_types_by_table.get(spec.target_table)
        if src_cols is None or tgt_cols is None:
            continue
        if any(col not in src_cols for col in spec.source_cols):
            continue
        if any(col not in tgt_cols for col in spec.target_cols):
            continue
        if spec.match == "equal" and any(
            src_cols[sc] is not None and tgt_cols[tc] is not None and src_cols[sc] != tgt_cols[tc]
            for sc, tc in zip(spec.source_cols, spec.target_cols)
        ):
            continue
        entry: dict[str, Any] = {
            "id": f"urn:civictechdc:spicy-regs:relationship:{spec.slug}",
            "source": {
                "dataset": spec.source_table.replace("_", "-"),
                "paths": [[{"field": col}] for col in spec.source_cols],
            },
            "target": {
                "dataset": spec.target_table.replace("_", "-"),
                "paths": [[{"field": col}] for col in spec.target_cols],
            },
            "match": spec.match,
            **({"rule": {"id": spec.rule_id, "version": "1.0.0"}} if spec.rule_id else {}),
            "cardinality": spec.cardinality,
            "scope": "same_release",
            "resolution": "unresolved_allowed",
            "meaning": spec.meaning,
            "nulls": "skip",
        }
        relationships.append(entry)
    return relationships

_UNIT_NAMES = {
    "s": "second",
    "ms": "millisecond",
    "us": "microsecond",
    "ns": "nanosecond",
}

_INT_FORMATS: list[tuple[Any, str, str, str]] = [
    (pa.types.is_int8, "int8", "Int8", "i8"),
    (pa.types.is_int16, "int16", "Int16", "i16"),
    (pa.types.is_int32, "int32", "Int32", "i32"),
    (pa.types.is_int64, "int64", "Int64", "i64"),
    (pa.types.is_uint8, "uint8", "UInt8", "u8"),
    (pa.types.is_uint16, "uint16", "UInt16", "u16"),
    (pa.types.is_uint32, "uint32", "UInt32", "u32"),
    (pa.types.is_uint64, "uint64", "UInt64", "u64"),
]

_V3_UTC_ZONES = {"UTC", "Etc/UTC", "+00:00"}


def _unwrap_dictionary(dtype: pa.DataType) -> pa.DataType:
    while pa.types.is_dictionary(dtype):
        dtype = dtype.value_type
    return dtype


def _schema_requires_v3_profile(schema: pa.Schema) -> bool:
    """Return True when exact Arrow types (decimal, tz-naive timestamp, time) need MANAGED_SCHEMA_V3."""

    def _walk_type(dtype: pa.DataType) -> bool:
        dt = _unwrap_dictionary(dtype)
        if pa.types.is_decimal(dt) or pa.types.is_time(dt):
            return True
        if pa.types.is_timestamp(dt) and dt.tz is None:
            return True
        if pa.types.is_list(dt) or pa.types.is_large_list(dt) or pa.types.is_fixed_size_list(dt):
            return _walk_type(dt.value_type)
        if pa.types.is_struct(dt):
            return any(_walk_type(dt.field(i).type) for i in range(dt.num_fields))
        if pa.types.is_map(dt):
            return _walk_type(dt.key_type) or _walk_type(dt.item_type)
        return False

    return any(_walk_type(field.type) for field in schema)


def _arrow_type_to_odcs_props(dtype: pa.DataType, *, use_v3: bool) -> dict[str, Any]:
    """Map one PyArrow DataType to ODCS v3.2.0 property type fields."""
    dt = _unwrap_dictionary(dtype)

    if pa.types.is_boolean(dt):
        return {
            "logicalType": "boolean",
            "physicalType": "Boolean" if use_v3 else "bool",
        }

    for pred, v2_phys, v3_phys, v3_fmt in _INT_FORMATS:
        if pred(dt):
            if use_v3:
                return {
                    "logicalType": "integer",
                    "physicalType": v3_phys,
                    "logicalTypeOptions": {"format": v3_fmt},
                }
            return {
                "logicalType": "integer",
                "physicalType": v2_phys,
            }

    if pa.types.is_float16(dt) or pa.types.is_float32(dt):
        if use_v3:
            return {
                "logicalType": "number",
                "physicalType": "Float32",
                "logicalTypeOptions": {"format": "f32"},
            }
        return {"logicalType": "number", "physicalType": "float32"}

    if pa.types.is_float64(dt):
        if use_v3:
            return {
                "logicalType": "number",
                "physicalType": "Float64",
                "logicalTypeOptions": {"format": "f64"},
            }
        return {"logicalType": "number", "physicalType": "float64"}

    if pa.types.is_decimal128(dt):
        return {
            "logicalType": "number",
            "physicalType": f"decimal128({dt.precision},{dt.scale})",
        }

    if pa.types.is_decimal256(dt):
        return {
            "logicalType": "number",
            "physicalType": f"decimal256({dt.precision},{dt.scale})",
        }

    if pa.types.is_string(dt) or (hasattr(pa.types, "is_string_view") and pa.types.is_string_view(dt)):
        return {
            "logicalType": "string",
            "physicalType": "Utf8" if use_v3 else "string",
        }

    if pa.types.is_large_string(dt):
        return {
            "logicalType": "string",
            "physicalType": "Utf8" if use_v3 else "large_string",
        }

    if pa.types.is_binary(dt) or (hasattr(pa.types, "is_binary_view") and pa.types.is_binary_view(dt)):
        if use_v3:
            return {
                "logicalType": "string",
                "physicalType": "binary",
                "logicalTypeOptions": {"format": "binary"},
            }
        return {"logicalType": "string", "physicalType": "binary"}

    if pa.types.is_large_binary(dt):
        if use_v3:
            return {
                "logicalType": "string",
                "physicalType": "large_binary",
                "logicalTypeOptions": {"format": "binary"},
            }
        return {"logicalType": "string", "physicalType": "large_binary"}

    if pa.types.is_fixed_size_binary(dt):
        phys = f"fixed[{dt.byte_width}]"
        if use_v3:
            return {
                "logicalType": "string",
                "physicalType": phys,
                "logicalTypeOptions": {"format": "binary"},
            }
        return {"logicalType": "string", "physicalType": phys}

    if pa.types.is_date(dt):
        if use_v3:
            return {
                "logicalType": "date",
                "physicalType": "Date32",
                "logicalTypeOptions": {"format": "yyyy-MM-dd"},
            }
        return {
            "logicalType": "date",
            "physicalType": "date64" if pa.types.is_date64(dt) else "date32",
        }

    if pa.types.is_time(dt):
        is_ns = getattr(dt, "unit", "us") == "ns"
        return {
            "logicalType": "time",
            "logicalTypeOptions": {
                "format": "HH:mm:ss.SSSSSSSSS" if is_ns else "HH:mm:ss.SSSSSS",
                "timezone": False,
            },
        }

    if pa.types.is_timestamp(dt):
        unit = getattr(dt, "unit", "us")
        tz = getattr(dt, "tz", None)
        if use_v3:
            frac = "SSSSSSSSS" if unit == "ns" else "SSSSSS"
            if tz is None:
                return {
                    "logicalType": "timestamp",
                    "logicalTypeOptions": {
                        "format": f"yyyy-MM-dd'T'HH:mm:ss.{frac}",
                        "timezone": False,
                    },
                }
            norm_tz = "UTC" if tz in _V3_UTC_ZONES else str(tz)
            return {
                "logicalType": "timestamp",
                "logicalTypeOptions": {
                    "format": f"yyyy-MM-dd'T'HH:mm:ss.{frac}XXX",
                    "timezone": True,
                    "defaultTimezone": norm_tz,
                },
            }
        unit_name = _UNIT_NAMES.get(unit, "microsecond")
        eff_tz = str(tz) if tz else "UTC"
        return {
            "logicalType": "timestamp",
            "physicalType": f"timestamp<{unit_name},{eff_tz}>",
        }

    if pa.types.is_list(dt) or pa.types.is_large_list(dt) or pa.types.is_fixed_size_list(dt):
        vf = dt.value_field
        item_spec = _arrow_type_to_odcs_props(vf.type, use_v3=use_v3)
        item_spec["required"] = not bool(vf.nullable)
        return {
            "logicalType": "array",
            "items": item_spec,
        }

    if pa.types.is_struct(dt):
        children = []
        for idx in range(dt.num_fields):
            child = dt.field(idx)
            child_spec = _arrow_type_to_odcs_props(child.type, use_v3=use_v3)
            children.append({
                "name": child.name,
                **child_spec,
                "required": not bool(child.nullable),
            })
        return {
            "logicalType": "object",
            "properties": children,
        }

    if pa.types.is_map(dt):
        key_spec = _arrow_type_to_odcs_props(dt.key_type, use_v3=use_v3)
        key_spec["required"] = True
        val_spec = _arrow_type_to_odcs_props(dt.item_type, use_v3=use_v3)
        val_spec["required"] = not bool(dt.item_field.nullable)
        return {
            "logicalType": "map",
            "map": {
                "key": key_spec,
                "value": val_spec,
            },
        }

    raise TypeError(f"Unsupported PyArrow data type for ODCS contract: {dtype!r}")


def build_odcs_contract(
    table_spec: TableSpec,
    arrow_schema: pa.Schema,
    *,
    table_doc: Mapping[str, Any] | None = None,
    version: str = "1.0.0",
    contract_id: str | None = None,
) -> dict[str, Any]:
    """Build an ODCS v3.2.0 DataContract matching the physical Parquet Arrow schema and curated docs."""
    doc = dict(table_doc or {})
    summary = str(doc.get("summary") or "").strip()
    col_docs = doc.get("columns") if isinstance(doc.get("columns"), Mapping) else {}
    use_v3 = _schema_requires_v3_profile(arrow_schema)

    properties: list[dict[str, Any]] = []
    for field in arrow_schema:
        prop: dict[str, Any] = {
            "name": field.name,
            **_arrow_type_to_odcs_props(field.type, use_v3=use_v3),
            "required": not bool(field.nullable),
        }
        col_desc = col_docs.get(field.name)
        if isinstance(col_desc, str) and col_desc.strip():
            prop["description"] = col_desc.strip()
        concept_props = _concept_custom_properties(table_spec.name, field.name)
        if concept_props:
            prop["customProperties"] = concept_props
        properties.append(prop)

    declared_names = {prop["name"] for prop in properties}
    if table_spec.is_partitioned and table_spec.partition_keys:
        for pk in table_spec.partition_keys:
            if pk in declared_names:
                continue
            pk_prop: dict[str, Any] = {
                "name": pk,
                "logicalType": "string",
                "physicalType": "Utf8" if use_v3 else "string",
                "required": True,
            }
            pk_desc = col_docs.get(pk)
            if isinstance(pk_desc, str) and pk_desc.strip():
                pk_prop["description"] = pk_desc.strip()
            pk_concept_props = _concept_custom_properties(table_spec.name, pk)
            if pk_concept_props:
                pk_prop["customProperties"] = pk_concept_props
            properties.append(pk_prop)
            declared_names.add(pk)

    # A partial upstream schema cannot support a partial composite key.
    if set(table_spec.primary_key) <= declared_names:
        by_name = {prop["name"]: prop for prop in properties}
        for position, name in enumerate(table_spec.primary_key, start=1):
            by_name[name].update(primaryKey=True, primaryKeyPosition=position)

    schema_obj: dict[str, Any] = {
        "name": table_spec.name,
        "physicalType": "table",
        "logicalType": "object",
        "properties": properties,
    }

    schema_desc_parts: list[str] = []
    if summary:
        schema_desc_parts.append(summary)
    if table_spec.is_partitioned and table_spec.partition_keys:
        part_notes: list[str] = []
        for pk in table_spec.partition_keys:
            pk_desc = col_docs.get(pk)
            if isinstance(pk_desc, str) and pk_desc.strip():
                part_notes.append(f"`{pk}`: {pk_desc.strip()}")
            else:
                part_notes.append(f"`{pk}`")
        schema_desc_parts.append(
            "Hive-partitioned external layout (partition key(s) omitted from physical Parquet files): "
            + "; ".join(part_notes)
        )
        schema_obj["customProperties"] = [
            {
                "property": "hive_partition_keys",
                "value": [
                    {
                        "name": pk,
                        **(
                            {"description": col_docs[pk].strip()}
                            if isinstance(col_docs.get(pk), str) and col_docs[pk].strip()
                            else {}
                        ),
                    }
                    for pk in table_spec.partition_keys
                ],
            }
        ]

    if schema_desc_parts:
        schema_obj["description"] = "\n\n".join(schema_desc_parts)

    eff_id = contract_id or f"urn:ddk:contract:civictechdc-spicy-regs:{table_spec.name}"
    contract: dict[str, Any] = {
        "apiVersion": "v3.2.0",
        "kind": "DataContract",
        "id": eff_id,
        "version": version,
        "status": "active",
        "name": table_spec.name,
        "schema": [schema_obj],
    }
    if summary:
        contract["description"] = {"purpose": summary}
    return contract
