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
    primary_key: tuple[str, ...] = ()
    row_meaning: str | None = None
    title: str | None = None
    description: str | None = None
    #: How to read the table without miscounting, and what it leaves out.
    usage: str | None = None
    limitations: str | None = None
    #: Keys into ``SOURCES``: where the data first came from, also for tables worked out from others.
    sources: tuple[str, ...] = ()
    #: Column notes that replace the ones in ``descriptions.yaml``, as (column, note).
    column_notes: tuple[tuple[str, str], ...] = ()
    #: Each row only says that one thing goes with another, so the viewer shows the table inside the
    #: connections of the tables it joins, not in the list of datasets.
    linking: bool = False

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


#: The original publishers, as (name, link). Names match the ones SpicyGov uses for the same sources.
SOURCES: dict[str, tuple[str, str]] = {
    "regulations": ("Regulations.gov", "https://www.regulations.gov/"),
    "mirrulations": ("Mirrulations", "https://mirrulations.org/"),
    "register": ("FederalRegister.gov", "https://www.federalregister.gov/"),
    "cfr": ("GovInfo Code of Federal Regulations", "https://www.govinfo.gov/app/collection/CFR"),
    "congress": ("Congress.gov", "https://www.congress.gov/"),
    "agenda": ("RegInfo.gov Unified Agenda", "https://www.reginfo.gov/public/do/eAgendaMain"),
    "oira": (
        "RegInfo.gov Executive Order 12866 review and meeting reports",
        "https://www.reginfo.gov/public/do/XMLReportList",
    ),
    "virginia": ("Virginia Regulatory Town Hall", "https://townhall.virginia.gov/"),
    "sam": ("SAM.gov Entity API", "https://open.gsa.gov/api/entity-api/"),
    "lobbying": ("Senate Lobbying Disclosure Act filings", "https://lda.gov/"),
    "fec": ("Federal Election Commission", "https://www.fec.gov/data/"),
    "gao": ("Government Accountability Office", "https://www.gao.gov/"),
    "courts": ("CourtListener / Free Law Project", "https://www.courtlistener.com/"),
    "spending": ("USAspending.gov", "https://www.usaspending.gov/"),
    "fcc": ("Federal Communications Commission ECFS", "https://www.fcc.gov/ecfs/"),
}

#: Plainer names for columns whose stored name doesn't say what they hold, in every table that has them.
COLUMN_LABELS: dict[str, str] = {
    "baseline": "Usual documents a month",
    "cage_code": "CAGE code",
    "cl_docket_id": "CourtListener docket ID",
    "dba_name": "Doing business as",
    "dt_posted": "Posted",
    "duns": "DUNS number",
    "entity_structure_desc": "Entity structure",
    "entity_type_desc": "Entity type",
    "exparte_or_late_filed": "Ex parte or late filed",
    "fr_doc_num": "Federal Register document number",
    "id_proceeding": "Proceeding ID",
    "id_submission": "Submission ID",
    "profit_structure_desc": "Profit structure",
    "purpose_of_registration_desc": "Purpose of registration",
    "ratio": "Times the usual",
    "recent_30d": "Documents in the last 30 days",
    "rin": "Regulation Identifier Number",
    "uei": "Unique Entity ID",
}

#: EPA says it posts one copy of a mass mailing with a count: https://www.epa.gov/node/73375.
_POSTED = (
    "Agencies differ in how they post mass mailings, and one record can stand for many "
    "submissions, so an agency's own total can be much higher."
)

ALL_TABLES: tuple[TableSpec, ...] = (
    # Required core tables
    TableSpec(
        name="dockets",
        sources=("regulations", "mirrulations"),
        title="Rulemaking dockets",
        description=(
            "The folders federal agencies open on Regulations.gov for a new rule or other action."
            " Each one groups the agency's documents and the public comments on them."
        ),
        primary_key=("docket_id",),
        row_meaning="One docket on Regulations.gov.",
        upstream_key="dockets.parquet",
        required=True,
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="documents",
        sources=("regulations", "mirrulations"),
        title="Documents in rulemaking dockets",
        description=(
            "Proposed rules, final rules, notices and supporting papers that agencies posted to "
            "Regulations.gov."
        ),
        primary_key=("document_id",),
        row_meaning="One document posted to a docket.",
        upstream_key="documents.parquet",
        required=True,
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="comments",
        sources=("regulations", "mirrulations"),
        title="Public comments on federal rules",
        description=(
            "What people and organizations told federal agencies through Regulations.gov. Covers "
            "tens of millions of comments, sorted by agency."
        ),
        usage=(
            "Count rows as comments posted, not comments received. One posted comment can stand for "
            "thousands of copies of the same letter. No column here gives that number. The comments "
            "dataset in the SpicyGov catalog has it in duplicate_comments, where the agency states it."
        ),
        limitations=(
            "Covers only comments posted on Regulations.gov. Comments that an agency received another way "
            "and didn't post there are missing, so an agency's own total can be much higher."
        ),
        primary_key=("comment_id",),
        row_meaning="One comment posted on Regulations.gov. One posting can stand for many submissions.",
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
        sources=("regulations", "mirrulations"),
        title="Monthly comment counts by docket",
        description=(
            "How many public comments were posted to each docket each month. Agencies often post "
            "in batches, so a jump shows when comments were posted, not when people sent them."
        ),
        primary_key=("agency_code", "docket_id", "year", "month"),
        row_meaning="One agency, docket and month.",
        upstream_key="comments_index.parquet",
        column_notes=(
            (
                "row_count",
                "Comment records posted on Regulations.gov for that agency, docket and month, not comments "
                "received. "
                + _POSTED,
            ),
        ),
        required=True,
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="agency_stats",
        sources=("regulations", "mirrulations"),
        title="Agency totals for dockets, documents and comments",
        description=(
            "How many dockets, documents and public comments each agency has in this catalog. "
            "Totals cover only what the catalog holds."
        ),
        usage=(
            "Read comment_count as comments posted, not comments received. One posted comment can stand "
            "for thousands of copies of the same letter."
        ),
        limitations=(
            "Covers only what is posted on Regulations.gov. A zero doesn't mean an agency got no "
            "comments. The FCC, SEC and FERC, for example, show zero here and take comments on their own "
            "websites."
        ),
        primary_key=("agency_code",),
        row_meaning="One federal agency.",
        upstream_key="agency_stats.parquet",
        column_notes=(
            (
                "comment_count",
                "Comment records posted on Regulations.gov for the agency, not comments received. "
                + _POSTED,
            ),
        ),
        required=True,
        layer="answers",
        role="application",
        origin="rule",
    ),
    # Rollup and derived tables (non-required if not yet published upstream)
    TableSpec(
        name="feed_summary",
        sources=("regulations", "mirrulations"),
        title="Docket summaries with comment totals",
        description=(
            "Each rulemaking docket with its number of posted comments and the dates its comment "
            "period opened and closed. Counted from the dockets, documents and comments in this catalog."
        ),
        primary_key=("docket_id",),
        row_meaning="One docket.",
        upstream_key="feed_summary.parquet",
        column_notes=(
            (
                "comment_count",
                "Comment records posted to the docket on Regulations.gov, not comments received. "
                + _POSTED,
            ),
        ),
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="agency_monthly_volume",
        sources=("regulations", "mirrulations"),
        title="Monthly document counts by agency",
        description=(
            "How many documents of each type each agency posted to Regulations.gov each month. "
            "Documents with no usable date, or later removed by Regulations.gov, aren't counted. "
            "A few dates before 1990 or in the future come from the source."
        ),
        primary_key=("agency_code", "year", "month", "document_type"),
        row_meaning="One agency, month and document type.",
        upstream_key="agency_monthly_volume.parquet",
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="docket_daily_comment_volume",
        sources=("regulations", "mirrulations"),
        title="Daily comment counts by docket",
        description=(
            "How many public comments Regulations.gov posted to each docket each day. Agencies "
            "often post in batches, and one posting can stand for many submissions. Don't read a "
            "jump as the number of people who wrote that day."
        ),
        primary_key=("docket_id", "day"),
        row_meaning="One docket on one day when at least one comment was posted.",
        upstream_key="docket_daily_comment_volume.parquet",
        column_notes=(
            (
                "comment_count",
                "Comment records posted to the docket on that day, not comments received. "
                + _POSTED,
            ),
        ),
        layer="answers",
        role="application",
        origin="rule",
    ),
    TableSpec(
        name="rulemaking_lifecycles",
        sources=("regulations", "mirrulations"),
        title="How long rules took from proposal to final",
        description=(
            "The first proposal in each docket since January 1, 2010, matched to the first final "
            "rule that followed. Proposals with no final rule are marked. A docket with several "
            "rulemakings shows only one."
        ),
        row_meaning="One docket with a proposed rule.",
        upstream_key="rulemaking_lifecycles.parquet",
        layer="linked",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="fr_docket_links",
        sources=("register",),
        title="Federal Register documents matched to dockets",
        description=(
            "Which dockets each Federal Register document names. Use it to go from a docket to "
            "the rules and notices published for it."
        ),
        primary_key=("docket_id", "document_number"),
        row_meaning="One docket named on one Federal Register document.",
        upstream_key="fr_docket_links.parquet",
        linking=True,
        layer="linked",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="discovery_signals",
        sources=("regulations", "mirrulations"),
        title="Agencies posting far more than usual",
        description=(
            "Agencies that posted at least twice their usual number of documents in the last 30 "
            "days, compared with their monthly average over the year before. Only agencies with "
            "24 or more documents that year can appear. The list is replaced each time it is "
            "worked out, so it isn't a history."
        ),
        primary_key=("agency_code",),
        row_meaning="One agency with an unusual jump.",
        upstream_key="discovery_signals.parquet",
        layer="answers",
        role="application",
        origin="rule",
    ),
    # Regulatory / legislative / state / entity / oversight tables
    TableSpec(
        name="cfr_sections",
        sources=("cfr",),
        title="Sections of the Code of Federal Regulations",
        description=(
            "Citations and headings for the sections of current federal regulations, from the "
            "yearly edition. The text of each regulation isn't included."
        ),
        primary_key=("granule_id",),
        row_meaning="One section in one yearly edition.",
        upstream_key="cfr_sections.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="congress_bills",
        sources=("congress",),
        title="Bills and resolutions in Congress",
        description=(
            "Bills and resolutions introduced in Congress, with basic details such as title and "
            "latest action, from Congress.gov. We don't know whether this list is complete."
        ),
        usage=(
            "No column says whether a bill became law. A latest_action_text that starts with 'Became "
            "Public Law' finds most laws but misses some. To count laws, use stage = 'law' in the "
            "SpicyGov catalog's bills dataset. Don't go by bill type: joint resolutions (hjres and sjres) "
            "can become law, just like bills. The congress column is text, so turn it into a number "
            "before sorting."
        ),
        limitations=(
            "Has only basic details. For stages, sponsors and subjects, use the bills dataset in the "
            "SpicyGov catalog, which has a slightly different count. The Congressional Tech list is much "
            "shorter: mostly bills tied to committee work, votes or laws since 2013."
        ),
        primary_key=("bill_id",),
        row_meaning="One bill or resolution.",
        upstream_key="congress_bills.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="unified_agenda",
        sources=("agenda",),
        title="Rules agencies plan to make",
        description=(
            "Rules that federal agencies said they were working on or planning, from the "
            "government's twice-yearly Unified Agenda."
        ),
        primary_key=("rin", "agenda_edition"),
        row_meaning="One planned rule in one edition of the agenda.",
        upstream_key="unified_agenda.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="oira_reviews",
        sources=("oira",),
        title="White House reviews of federal rules",
        description=(
            "Rules sent to the White House regulatory office, OIRA, for review under Executive "
            "Order 12866. Covers reviews finished since 1981 and those still under way. A rule "
            "can be reviewed more than once."
        ),
        row_meaning="One review of one rule.",
        upstream_key="oira_reviews.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="oira_meetings",
        sources=("oira",),
        title="White House meetings about rules under review",
        description=(
            "Meetings that the White House regulatory office, OIRA, held with outside groups "
            "about rules under review. Covers 2024 only. Other years are on reginfo.gov but "
            "aren't in this dataset."
        ),
        primary_key=("rin", "meeting_date", "requestor_organization", "requestor_name"),
        row_meaning=(
            "One request for a meeting, naming the group that asked. A meeting can have several rows."
        ),
        upstream_key="oira_meetings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="federal_register",
        sources=("register",),
        title="Federal Register documents",
        description=(
            "Proposed rules, final rules, notices and other documents published in the Federal "
            "Register, the government's daily journal."
        ),
        usage=(
            "To count new final rules, don't count every document of type Rule. That type also covers "
            "corrections, delayed effective dates and confirmations of earlier rules. No column here "
            "tells them apart. The Federal Register dataset in the SpicyGov catalog has an action column "
            "that does."
        ),
        limitations=(
            "Some titles end in words such as Correction or Delay of Effective Date, but not every title "
            "says what kind of rule it is, so counts made from titles are rough."
        ),
        primary_key=("document_number",),
        row_meaning="One published document.",
        upstream_key="federal_register.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="state_program_approvals",
        sources=("register",),
        title="Federal actions on state programs",
        description=(
            "Federal rules and proposals about a state's own program, such as an air quality "
            "plan. Mostly from the Environmental Protection Agency. State rules that don't go to "
            "a federal agency aren't included."
        ),
        primary_key=("document_number", "jurisdiction"),
        row_meaning="One state named in one rule or proposed rule.",
        upstream_key="state_program_approvals.parquet",
        layer="extracted",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="state_actions",
        sources=("virginia",),
        title="State rulemakings in Virginia",
        description=(
            "New rules and rule changes that Virginia state agencies worked on, from the Virginia"
            " Regulatory Town Hall. Goes back to 1999. No other state is covered yet, and some "
            "older rulemakings may be missing."
        ),
        primary_key=("jurisdiction", "action_id"),
        row_meaning="One state rulemaking.",
        upstream_key="state_actions.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="state_stages",
        sources=("virginia",),
        title="Steps in Virginia rulemakings",
        description=(
            "Each step in a Virginia rulemaking, such as first notice, proposed or final, with "
            "its comment period and publication date. From the Virginia Regulatory Town Hall. No "
            "other state is covered yet."
        ),
        primary_key=("jurisdiction", "stage_id"),
        row_meaning="One step in one rulemaking.",
        upstream_key="state_stages.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="state_comments",
        sources=("virginia",),
        title="Public comments on Virginia rules",
        description=(
            "What people told Virginia state agencies about proposed rules, petitions and other "
            "notices, with the full text. From the Virginia Regulatory Town Hall. No other state "
            "is covered yet."
        ),
        primary_key=("jurisdiction", "comment_id"),
        row_meaning="One public comment.",
        upstream_key="state_comments.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="sam_entities",
        sources=("sam",),
        title="Organizations registered to do business with the government",
        description=(
            "Organizations with an active, public registration in SAM.gov, the federal registry "
            "for contractors and grant recipients. Registration doesn't mean an organization has "
            "received any money. Some may not have been added yet."
        ),
        primary_key=("uei",),
        row_meaning="One active registration.",
        upstream_key="sam_entities.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="lobbying_filings",
        sources=("lobbying",),
        title="Lobbying disclosure filings",
        description=(
            "What lobbyists reported to the Senate: their clients, the money involved, the "
            "issues, and the parts of government they lobbied. We don't know whether this list is"
            " complete."
        ),
        primary_key=("filing_uuid",),
        row_meaning="One filing.",
        upstream_key="lobbying_filings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="fec_committees",
        sources=("fec",),
        title="Political committees",
        description=(
            "Campaign committees, party committees and PACs registered with the Federal Election "
            "Commission. Contributions aren't included."
        ),
        primary_key=("committee_id",),
        row_meaning="One political committee.",
        upstream_key="fec_committees.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="org_committee_links",
        sources=("regulations", "mirrulations", "fec"),
        title="Commenting organizations matched to political committees",
        description=(
            "Organizations that commented on federal rules, matched to political committees with "
            "a similar name. Few comments name an organization, so no match here doesn't mean "
            "there is no committee."
        ),
        primary_key=("organization", "committee_id"),
        row_meaning="One match between an organization's name and a committee.",
        upstream_key="org_committee_links.parquet",
        layer="linked",
        role="derived",
        origin="rule",
    ),
    TableSpec(
        name="gao_reports",
        sources=("gao",),
        title="Government Accountability Office reports since July 2026",
        description=(
            "Reports and testimony from the Government Accountability Office, the agency that "
            "audits the government for Congress. Starts on July 13, 2026. Earlier reports aren't "
            "included."
        ),
        primary_key=("report_id",),
        row_meaning="One report or testimony.",
        upstream_key="gao_reports.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="crs_reports",
        sources=("congress",),
        title="Congressional Research Service reports",
        description=(
            "Reports that the Congressional Research Service wrote for Congress, with title and "
            "date. The text isn't included."
        ),
        primary_key=("report_id",),
        row_meaning="One report.",
        upstream_key="crs_reports.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="court_dockets",
        sources=("courts",),
        title="Lawsuits challenging federal agency actions",
        description=(
            "Federal court cases filed under the Administrative Procedure Act, the law used to "
            "challenge agency decisions, from CourtListener. Mostly trial courts since 1992. Many"
            " challenges go straight to appeals courts and are missing, so no case here doesn't "
            "mean a rule went unchallenged."
        ),
        primary_key=("cl_docket_id",),
        row_meaning="One court docket as recorded by CourtListener. A case can have more than one.",
        upstream_key="court_dockets.parquet",
        layer="source",
        role="source_record",
        origin="third_party",
    ),
    TableSpec(
        name="usaspending_recipients",
        sources=("spending",),
        title="Organizations receiving the most federal money",
        description=(
            "The largest recipients of federal awards, from USAspending. Smaller recipients "
            "aren't included, so a missing name doesn't mean an organization received nothing."
        ),
        primary_key=("recipient_id",),
        row_meaning="One recipient.",
        upstream_key="usaspending_recipients.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="fcc_proceedings",
        sources=("fcc",),
        title="Federal Communications Commission proceedings",
        description=(
            "Dockets opened by the Federal Communications Commission, which runs its own system "
            "outside Regulations.gov. The few with no creation date are left out."
        ),
        primary_key=("name",),
        row_meaning="One FCC docket.",
        upstream_key="fcc_proceedings.parquet",
        layer="source",
        role="source_record",
        origin="publisher",
    ),
    TableSpec(
        name="fcc_filings",
        sources=("fcc",),
        title="Comments and filings sent to the Federal Communications Commission",
        description=(
            "Comments, replies, letters and other papers sent to the Federal Communications "
            "Commission. Most older filings aren't included, so a missing filing doesn't mean "
            "none was sent."
        ),
        primary_key=("id_submission",),
        row_meaning="One filing.",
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
    {
        "upstream": "documents",
        "downstream": "rulemaking_lifecycles",
        "label": "first_rule_after_proposal",
        "meaning": "Pairs each docket's first proposed rule with the first matching final rule.",
    },
    {
        "upstream": "dockets",
        "downstream": "agency_stats",
        "label": "docket_totals",
        "meaning": "Counts dockets by agency.",
    },
    {
        "upstream": "documents",
        "downstream": "agency_stats",
        "label": "document_totals",
        "meaning": "Counts documents by agency.",
    },
    {
        "upstream": "comments_index",
        "downstream": "agency_stats",
        "label": "comment_totals",
        "meaning": "Adds up the monthly comment counts by agency.",
    },
    {
        "upstream": "dockets",
        "downstream": "feed_summary",
        "label": "docket_details",
        "meaning": "Takes each docket's own details.",
    },
    {
        "upstream": "documents",
        "downstream": "feed_summary",
        "label": "comment_period_dates",
        "meaning": "Finds the last comment deadline and the first posting date in each docket.",
    },
    {
        "upstream": "comments_index",
        "downstream": "feed_summary",
        "label": "docket_comment_totals",
        "meaning": "Adds up the monthly comment counts by docket.",
    },
    {
        "upstream": "documents",
        "downstream": "discovery_signals",
        "label": "unusual_volume",
        "meaning": "Compares each agency's last 30 days of documents with its usual month.",
    },
    {
        "upstream": "comments",
        "downstream": "org_committee_links",
        "label": "comment_organizations",
        "meaning": "Takes the organization names people gave on their comments.",
    },
    {
        "upstream": "fec_committees",
        "downstream": "org_committee_links",
        "label": "similar_names",
        "meaning": "Matches those names to political committees with similar names.",
    },
    {
        "upstream": "federal_register",
        "downstream": "state_program_approvals",
        "label": "state_program_rules",
        "meaning": "Picks out rules and proposed rules about a state's own program.",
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
