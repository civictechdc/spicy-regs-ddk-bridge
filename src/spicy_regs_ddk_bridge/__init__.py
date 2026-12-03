"""Read-only DDK external-generation sidecar bridge for civictechdc/spicy-regs."""

from .contracts import build_odcs_contract
from .r2_store import R2ObjectStore, UpstreamHttpStorageAdapter
from .snapshots import prune_expired_snapshots, sync_snapshots
from .tables import ALL_TABLES, TABLES_BY_NAME, TableSpec, resolve_selected_tables
from .upstream import (
    DEFAULT_DESCRIPTIONS_URL,
    DEFAULT_UPSTREAM_BASE_URL,
    USER_AGENT,
    HttpRangeParquetReader,
    discover_upstream_tables,
    load_descriptions,
)

__version__ = "0.1.0"

__all__ = [
    "ALL_TABLES",
    "DEFAULT_DESCRIPTIONS_URL",
    "DEFAULT_UPSTREAM_BASE_URL",
    "HttpRangeParquetReader",
    "R2ObjectStore",
    "TABLES_BY_NAME",
    "TableSpec",
    "USER_AGENT",
    "UpstreamHttpStorageAdapter",
    "__version__",
    "build_odcs_contract",
    "discover_upstream_tables",
    "load_descriptions",
    "prune_expired_snapshots",
    "resolve_selected_tables",
    "sync_snapshots",
]
