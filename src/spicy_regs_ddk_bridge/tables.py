"""Canonical registry of all 31 civictechdc/spicy-regs tables."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class TableSpec:
    """Metadata describing one logical spicy-regs table and its upstream R2 layout."""

    name: str
    upstream_key: str
    required: bool = False
    is_partitioned: bool = False
    partition_keys: tuple[str, ...] = ()
    layer: str = "source"
    role: str = "source_record"
    origin: str = "publisher"

    def partition_upstream_key(self, partition_values: dict[str, str] | None = None) -> str:
        """Render the upstream object key for either a flat table or a Hive partition."""
        if not self.is_partitioned:
            return self.upstream_key
        if not partition_values:
            raise ValueError(f"Partitioned table {self.name!r} requires partition_values")
        try:
            return self.upstream_key.format(**partition_values)
        except KeyError as exc:
            raise ValueError(
                f"Missing partition key {exc} for partitioned table {self.name!r}"
            ) from exc


ALL_TABLES: tuple[TableSpec, ...] = (
    # Required core tables
    TableSpec(
        name="dockets",
        upstream_key="dockets.parquet",
        required=True,
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="documents",
        upstream_key="documents.parquet",
        required=True,
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="comments",
        upstream_key="comments/agency/agency_code={agency_code}/part-0.parquet",
        required=True,
        is_partitioned=True,
        partition_keys=("agency_code",),
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="comments_index",
        upstream_key="comments_index.parquet",
        required=True,
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="agency_stats",
        upstream_key="agency_stats.parquet",
        required=True,
        layer="answers",
        role="application",
        origin="rule",
    ),
    # Rollup and derived tables (non-required if not yet published upstream)
    TableSpec(
        name="feed_summary",
        upstream_key="feed_summary.parquet",
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="agency_monthly_volume",
        upstream_key="agency_monthly_volume.parquet",
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="docket_daily_comment_volume",
        upstream_key="docket_daily_comment_volume.parquet",
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="rulemaking_lifecycles",
        upstream_key="rulemaking_lifecycles.parquet",
        layer="linked",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="fr_docket_links",
        upstream_key="fr_docket_links.parquet",
        layer="linked",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="discovery_signals",
        upstream_key="discovery_signals.parquet",
        layer="answers",
        role="application",
        origin="rule",
    ),
    # Regulatory / legislative / state / entity / oversight tables
    TableSpec(
        name="cfr_sections",
        upstream_key="cfr_sections.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="congress_bills",
        upstream_key="congress_bills.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="unified_agenda",
        upstream_key="unified_agenda.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="oira_reviews",
        upstream_key="oira_reviews.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="oira_meetings",
        upstream_key="oira_meetings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="federal_register",
        upstream_key="federal_register.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="state_program_approvals",
        upstream_key="state_program_approvals.parquet",
        layer="extracted",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="state_actions",
        upstream_key="state_actions.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="state_stages",
        upstream_key="state_stages.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="state_comments",
        upstream_key="state_comments.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="sam_entities",
        upstream_key="sam_entities.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="lobbying_filings",
        upstream_key="lobbying_filings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="fec_committees",
        upstream_key="fec_committees.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="org_committee_links",
        upstream_key="org_committee_links.parquet",
        layer="linked",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="gao_reports",
        upstream_key="gao_reports.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="crs_reports",
        upstream_key="crs_reports.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="court_dockets",
        upstream_key="court_dockets.parquet",
        layer="source",
        role="source_record",
        origin="third_party",
    ),
    TableSpec(
        name="usaspending_recipients",
        upstream_key="usaspending_recipients.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="fcc_proceedings",
        upstream_key="fcc_proceedings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="fcc_filings",
        upstream_key="fcc_filings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
)

TABLES_BY_NAME: dict[str, TableSpec] = {spec.name: spec for spec in ALL_TABLES}


def resolve_selected_tables(tables_arg: str) -> tuple[TableSpec, ...]:
    """Parse `--tables` ('all' or comma-separated names) into canonical `TableSpec` entries."""
    raw = (tables_arg or "all").strip()
    if not raw or raw.lower() == "all":
        return ALL_TABLES
    selected: list[TableSpec] = []
    seen: set[str] = set()
    for part in raw.split(","):
        name = part.strip()
        if not name:
            continue
        if name not in TABLES_BY_NAME:
            known = ", ".join(TABLES_BY_NAME)
            raise ValueError(f"Unknown spicy-regs table {name!r}; expected one of: {known}")
        if name not in seen:
            seen.add(name)
            selected.append(TABLES_BY_NAME[name])
    if not selected:
        raise ValueError("No tables selected")
    return tuple(selected)
