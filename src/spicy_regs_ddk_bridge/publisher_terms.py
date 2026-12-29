"""Apply the reviewed D36 notices to the selected datasets and check DDK's public output."""

from __future__ import annotations

import json
from hashlib import sha256
from pathlib import Path
from typing import Any

DISCOVERY = "urn:ddk:publisher:discovery"
_ASSETS = Path(__file__).parent
# Pin the reviewed bytes. A deleted exception is still valid DDK and would silently inherit the default.
_REVIEW_SHA256 = "a1e62348bc06aef0b78c64436c29fa618e93fc059696a8bc2597e8cf3bb61ccf"


def _review() -> dict[str, Any]:
    raw = (_ASSETS / "spicyregs.discovery.json").read_bytes()
    if sha256(raw).hexdigest() != _REVIEW_SHA256:
        raise ValueError("Publisher terms differ from the D36 review")
    return json.loads(raw)


def apply_terms(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Keep native metadata and let DDK bind each target to the newly assembled definition."""
    review = _review()
    reviewed = {r["target"]["datasetId"]: r for r in review["records"]}
    selected = []
    for record in records:
        alias = record["target"]["dataset"]
        source = reviewed.get(f"urn:ddk:dataset:{alias}")
        if "terms" in record and (source is None or record["terms"] != source.get("terms")):
            raise ValueError(f"Conflicting publisher terms for {alias}")
        if source is None:
            # Tables added after review inherit the restrictive default.
            if record.get("publishers") or record.keys() - {"target", "publishers"}:
                selected.append(record)
            continue
        if source["publishers"] != record.get("publishers"):
            raise ValueError(f"Publishers changed for {alias}. Review the terms before use.")
        target = {**record["target"], **source["target"]}
        selected.append({**source, **record, "target": target})
    return {**review, "records": selected}


def granted_extensions(discovery: dict[str, Any], project_id: str, version: str) -> dict[str, Any]:
    """DDK grants the supplied keys alongside its own grants. A policy argument replaces them all."""
    policy = json.loads((_ASSETS / "spicyregs.policy_grant.json").read_bytes())
    project = {"id": project_id, "version": version}
    grant = {"project": project, "extensions": [DISCOVERY]}
    if policy != {"identifiers": [project_id], "projectExtensions": [grant]}:
        raise ValueError("Missing publisher discovery grant for this project and version")
    return {DISCOVERY: discovery}


def check_disclosure(catalog_dir: Path) -> None:
    """Refuse a bundle if DDK omitted the grant or a selected table lost its reviewed notices."""
    catalog = json.loads((catalog_dir / "catalog.ddk.json").read_bytes())
    assembly = catalog["extensions"]["urn:ddk:catalog:assembly"]
    roots = [
        entry["extensions"]
        for entry in assembly.get("projectExtensions", [])
        if entry["namespace"] == "" and entry["project"] == catalog["project"]
    ]
    if len(roots) != 1 or DISCOVERY not in roots[0]:
        raise ValueError("Missing publisher discovery in the assembled project")
    actual = roots[0][DISCOVERY]
    expected = _review()
    if actual.get("defaults") != expected["defaults"]:
        raise ValueError("Publisher defaults changed during assembly")
    records = {r["target"]["datasetId"]: r for r in actual["records"]}
    if len(records) != len(actual["records"]):
        raise ValueError("Duplicate publisher discovery target")
    reviewed = {r["target"]["datasetId"]: r for r in expected["records"]}
    for dataset in catalog["datasets"]:
        key = dataset["id"]
        record = records.get(key, {})
        source = reviewed.get(key, {})
        if record.get("terms") != source.get("terms") or (
            source and any(record.get(k) != source.get(k) for k in ("unknowns", "publishers"))
        ):
            raise ValueError(f"Publisher notices changed during assembly for {key}")
