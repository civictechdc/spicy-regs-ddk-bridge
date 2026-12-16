"""Canonical registry of all 31 civictechdc/spicy-regs tables."""

from __future__ import annotations

from dataclasses import dataclass

FEDERAL_REGISTER_KEY = ("document_number", "publication_date")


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
    primary_key: tuple[str, ...] = ()
    row_meaning: str | None = None

    def partition_upstream_key(self, partition_values: dict[str, str] | None = None) -> str:
        """Render the upstream object key for either a flat table or a Hive partition."""
        if not self.is_partitioned:
            return self.upstream_key
        if not partition_values:
            raise ValueError(f"Partitioned table {self.name!r} requires partition_values")
        try:
            return self.upstream_key.format(**partition_values)
        except KeyError as exc:
            raise ValueError(f"Missing partition key {exc} for partitioned table {self.name!r}") from exc


ALL_TABLES: tuple[TableSpec, ...] = (
    # Required core tables
    TableSpec(
        name="dockets",
        primary_key=("docket_id",),
        row_meaning="One Regulations.gov docket opened by a federal agency.",
        upstream_key="dockets.parquet",
        required=True,
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="documents",
        primary_key=("document_id",),
        row_meaning="One document posted to Regulations.gov.",
        upstream_key="documents.parquet",
        required=True,
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="comments",
        primary_key=("comment_id",),
        row_meaning="One public comment submitted to Regulations.gov.",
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
        primary_key=("agency_code", "docket_id", "year", "month"),
        row_meaning="The number of comments posted for one agency and docket in one month.",
        upstream_key="comments_index.parquet",
        required=True,
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="agency_stats",
        primary_key=("agency_code",),
        row_meaning="Docket, document, and comment totals for one agency.",
        upstream_key="agency_stats.parquet",
        required=True,
        layer="answers",
        role="application",
        origin="rule",
    ),
    # Rollup and derived tables (non-required if not yet published upstream)
    TableSpec(
        name="feed_summary",
        primary_key=("docket_id",),
        row_meaning="One docket with its comment count and comment-period dates.",
        upstream_key="feed_summary.parquet",
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="agency_monthly_volume",
        primary_key=("agency_code", "year", "month", "document_type"),
        row_meaning="The number of documents of one type posted by one agency in one month.",
        upstream_key="agency_monthly_volume.parquet",
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="docket_daily_comment_volume",
        primary_key=("docket_id", "day"),
        row_meaning="The number of comments posted to one docket on one day.",
        upstream_key="docket_daily_comment_volume.parquet",
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="rulemaking_lifecycles",
        row_meaning="The first proposal for a docket and agency, with the final rule if available.",
        upstream_key="rulemaking_lifecycles.parquet",
        layer="linked",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="fr_docket_links",
        # A document can repeat a docket ID. The export omits each occurrence's list position.
        row_meaning="One occurrence of a docket identifier on a dated Federal Register document.",
        upstream_key="fr_docket_links.parquet",
        layer="linked",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="discovery_signals",
        primary_key=("agency_code",),
        row_meaning="One agency whose recent document volume exceeds its historical baseline.",
        upstream_key="discovery_signals.parquet",
        layer="answers",
        role="application",
        origin="rule",
    ),
    # Regulatory / legislative / state / entity / oversight tables
    TableSpec(
        name="cfr_sections",
        primary_key=("granule_id",),
        row_meaning="One GovInfo section record from an annual edition of the Code of Federal Regulations.",
        upstream_key="cfr_sections.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="congress_bills",
        primary_key=("bill_id",),
        row_meaning="One bill or resolution introduced in Congress.",
        upstream_key="congress_bills.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="unified_agenda",
        primary_key=("rin", "agenda_edition"),
        row_meaning="One regulatory action in one edition of the Unified Agenda.",
        upstream_key="unified_agenda.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="oira_reviews",
        row_meaning="One rule review by the Office of Information and Regulatory Affairs.",
        upstream_key="oira_reviews.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="oira_meetings",
        primary_key=("rin", "meeting_date", "requestor_organization", "requestor_name"),
        row_meaning=(
            "One requesting organization/contact at an Office of Information and Regulatory Affairs "
            "meeting under Executive Order 12866."
        ),
        upstream_key="oira_meetings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="federal_register",
        primary_key=FEDERAL_REGISTER_KEY,
        row_meaning="One Federal Register document identified by its number and publication date.",
        upstream_key="federal_register.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="state_program_approvals",
        primary_key=(*FEDERAL_REGISTER_KEY, "jurisdiction"),
        row_meaning="One state named in a Federal Register rule or proposal affecting a state program.",
        upstream_key="state_program_approvals.parquet",
        layer="extracted",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="state_actions",
        primary_key=("jurisdiction", "action_id"),
        row_meaning="One regulatory action recorded by a state.",
        upstream_key="state_actions.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="state_stages",
        primary_key=("jurisdiction", "stage_id"),
        row_meaning="One stage of a state regulatory action.",
        upstream_key="state_stages.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="state_comments",
        primary_key=("jurisdiction", "comment_id"),
        row_meaning="One public comment submitted to a state regulatory forum.",
        upstream_key="state_comments.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="sam_entities",
        primary_key=("uei",),
        row_meaning="One entity registered in the federal System for Award Management.",
        upstream_key="sam_entities.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="lobbying_filings",
        primary_key=("filing_uuid",),
        row_meaning="One federal lobbying disclosure filing.",
        upstream_key="lobbying_filings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="fec_committees",
        primary_key=("committee_id",),
        row_meaning="One political committee registered with the Federal Election Commission.",
        upstream_key="fec_committees.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="org_committee_links",
        primary_key=("organization", "committee_id"),
        row_meaning="One name match between a commenting organization and a political committee.",
        upstream_key="org_committee_links.parquet",
        layer="linked",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="gao_reports",
        primary_key=("report_id",),
        row_meaning="One product listed by the Government Accountability Office.",
        upstream_key="gao_reports.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="crs_reports",
        primary_key=("report_id",),
        row_meaning="One report listed by the Congressional Research Service.",
        upstream_key="crs_reports.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="court_dockets",
        primary_key=("cl_docket_id",),
        row_meaning="One federal court docket identified by CourtListener in its agency-action case search.",
        upstream_key="court_dockets.parquet",
        layer="source",
        role="source_record",
        origin="third_party",
    ),
    TableSpec(
        name="usaspending_recipients",
        primary_key=("recipient_id",),
        row_meaning="One federal award recipient listed by USAspending.",
        upstream_key="usaspending_recipients.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="fcc_proceedings",
        primary_key=("name",),
        row_meaning="One Federal Communications Commission proceeding.",
        upstream_key="fcc_proceedings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="fcc_filings",
        primary_key=("id_submission",),
        row_meaning="One submission to the Federal Communications Commission's electronic filing system.",
        upstream_key="fcc_filings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
)

DERIVATIONS = [
    {
        "upstream": "comments",
        "downstream": "comments_index",
        "label": "monthly_comment_counts",
        "meaning": "Counts comments by agency, docket, and posted month.",
    },
    {
        "upstream": "comments",
        "downstream": "docket_daily_comment_volume",
        "label": "daily_comment_counts",
        "meaning": "Counts comments by docket and posted day.",
    },
    {
        "upstream": "documents",
        "downstream": "agency_monthly_volume",
        "label": "monthly_document_counts",
        "meaning": "Counts documents by agency, posted month, and document type.",
    },
    {
        "upstream": "federal_register",
        "downstream": "fr_docket_links",
        "label": "docket_references",
        "meaning": "Expands each document's list of docket identifiers into individual links.",
    },
]

READ_PRESETS = [
    {
        "id": "most-commented-agencies",
        "dataset": "agency_stats",
        "title": "Agencies with the most comments",
        "columns": ["agency_code", "comment_count"],
        "sort": [{"column": "comment_count", "direction": "desc"}],
        "limit": 20,
    },
    {
        "id": "latest-register-documents",
        "dataset": "federal_register",
        "title": "Recent Federal Register documents",
        "columns": ["publication_date", "document_number", "title"],
        "sort": [{"column": "publication_date", "direction": "desc"}],
        "limit": 25,
    },
    {
        "id": "latest-bill-actions",
        "dataset": "congress_bills",
        "title": "Recent congressional bill actions",
        "columns": ["bill_id", "title", "latest_action_date", "latest_action_text"],
        "sort": [{"column": "latest_action_date", "direction": "desc"}],
        "limit": 25,
    },
]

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
