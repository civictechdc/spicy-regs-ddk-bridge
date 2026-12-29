"""D36 parity, scoped grants and refusal of silent fallback to the catalog default."""

from __future__ import annotations

import json
import re
from hashlib import sha256
from pathlib import Path
from typing import Any

import pytest

from spicy_regs_ddk_bridge import cli, publisher_terms
from spicy_regs_ddk_bridge.tables import TABLES_BY_NAME

_ASSETS = Path(publisher_terms.__file__).parent
_DISCOVERY = "spicyregs.discovery.json"
_GRANT = "spicyregs.policy_grant.json"
_PROJECT = "urn:ddk:project:civictechdc-spicy-regs"
_HELD = "fec-committees"


def _discovery() -> dict[str, Any]:
    options = cli._catalog_read_options(TABLES_BY_NAME)
    return options["extensions"][publisher_terms.DISCOVERY]


def test_bridge_matches_reviewed_notices_and_grant() -> None:
    # Independent pins from D3_CLEAR_430_D36_REVIEWS/verification.txt.
    raw = (_ASSETS / _DISCOVERY).read_bytes()
    grant = (_ASSETS / _GRANT).read_bytes()
    assert sha256(raw).hexdigest() == "a1e62348bc06aef0b78c64436c29fa618e93fc059696a8bc2597e8cf3bb61ccf"
    assert sha256(grant).hexdigest() == "3a49e4e0c063fdf36435a4f5469fc0ef2a19d63133b1e795a35695344224691e"
    expected = json.loads(raw)
    actual = _discovery()
    assert actual["defaults"] == expected["defaults"]
    assert "No open license" in actual["defaults"]["terms"][0]["label"]
    extensions = publisher_terms.granted_extensions(actual, _PROJECT, "1.0.0")
    assert json.loads(grant) == {
        "identifiers": [_PROJECT],
        "projectExtensions": [
            {"project": {"id": _PROJECT, "version": "1.0.0"}, "extensions": list(extensions)}
        ],
    }
    by_alias = {row["target"]["dataset"]: row for row in actual["records"]}
    assert len(by_alias) == len(actual["records"])
    for source in expected["records"]:
        alias = source["target"]["datasetId"].rsplit(":", 1)[1]
        row = by_alias.pop(alias)
        # DDK consumes the selection alias and refreshes only the staged definition fingerprint.
        assert row["target"].pop("dataset") == alias
        assert row == source, alias
    assert not by_alias


def test_restricted_material_stays_on_hold() -> None:
    rows = {row["target"]["dataset"]: row for row in _discovery()["records"]}
    assert "§ 30111(a)(4)" in json.dumps(rows[_HELD]["terms"], ensure_ascii=False)
    assert rows[_HELD]["unknowns"] and rows["org-committee-links"]["unknowns"]
    assert "Daniel Anderl" in json.dumps(rows["court-dockets"]["terms"])
    assert "terms" not in rows["comments"] and rows["comments"]["unknowns"]


def test_existing_guidance_survives_and_cannot_override_a_hold() -> None:
    record = next(r for r in _discovery()["records"] if r["target"]["dataset"] == _HELD)
    native = {
        "target": {"kind": "dataset", "dataset": _HELD},
        "publishers": record["publishers"],
        "cautions": [{"summary": "Read the source", "details": "Check before reuse."}],
        "coverage": {"geography": "United States"},
        "topics": [{"id": "elections", "label": "Elections"}],
        "citation": {"text": "Federal Election Commission"},
    }
    [enriched] = publisher_terms.apply_terms([native])["records"]
    assert all(enriched[k] == native[k] for k in ("publishers", "cautions", "coverage", "topics", "citation"))
    assert enriched["terms"] == record["terms"]
    with pytest.raises(ValueError, match="Conflicting publisher terms"):
        publisher_terms.apply_terms([{**native, "terms": []}])


def test_lost_restriction_cannot_inherit_default(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    review = json.loads((_ASSETS / _DISCOVERY).read_bytes())
    row = next(r for r in review["records"] if r["target"]["datasetId"].endswith(":" + _HELD))
    del row["terms"]
    altered = json.dumps(review, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
    (tmp_path / _DISCOVERY).write_text(altered, encoding="utf-8")
    (tmp_path / _GRANT).write_bytes((_ASSETS / _GRANT).read_bytes())
    monkeypatch.setattr(publisher_terms, "_ASSETS", tmp_path)
    with pytest.raises(ValueError, match="D36 review"):
        _discovery()


def test_missing_project_grant_stops_build(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    policy = json.loads((_ASSETS / _GRANT).read_bytes())
    del policy["projectExtensions"]
    (tmp_path / _GRANT).write_text(json.dumps(policy), encoding="utf-8")
    (tmp_path / _DISCOVERY).write_bytes((_ASSETS / _DISCOVERY).read_bytes())
    monkeypatch.setattr(publisher_terms, "_ASSETS", tmp_path)
    with pytest.raises(ValueError, match="discovery grant"):
        cli._catalog_read_options(TABLES_BY_NAME)


def test_assembled_catalog_must_retain_notices_and_grant(tmp_path: Path) -> None:
    review = json.loads((_ASSETS / _DISCOVERY).read_bytes())
    row = next(r for r in review["records"] if r["target"]["datasetId"].endswith(":" + _HELD))
    review["records"] = [row]
    project = {"id": _PROJECT, "version": "1.0.0"}
    root = {"namespace": "", "project": project, "extensions": {publisher_terms.DISCOVERY: review}}
    catalog = {
        "project": project,
        "datasets": [{"id": row["target"]["datasetId"]}],
        "extensions": {"urn:ddk:catalog:assembly": {"projectExtensions": [root]}},
    }
    output = tmp_path / "catalog.ddk.json"
    output.write_text(json.dumps(catalog), encoding="utf-8")
    publisher_terms.check_disclosure(tmp_path)
    terms = row.pop("terms")
    output.write_text(json.dumps(catalog), encoding="utf-8")
    with pytest.raises(ValueError, match="notices changed"):
        publisher_terms.check_disclosure(tmp_path)
    row["terms"] = terms
    root["extensions"] = {}
    output.write_text(json.dumps(catalog), encoding="utf-8")
    with pytest.raises(ValueError, match="Missing publisher discovery"):
        publisher_terms.check_disclosure(tmp_path)


def test_public_metadata_has_no_local_paths_or_credentials() -> None:
    payload = json.dumps(_discovery()) + (_ASSETS / _GRANT).read_text(encoding="utf-8")
    assert not re.search(r"/(?:Users|home)/|~[/]|[.](?:ssh|gemini)|anti[g]ravity", payload, re.I)
    assert not re.search(r"https?://[^/\s]+@|[?&](?:api[_-]?key|token|signature|x-amz-.+?)=", payload, re.I)
    assert not re.search(r"-----BEGIN .*PRIVATE KEY|(?:AKIA|ASIA)[A-Z0-9]{16}|gh[pousr]_\w{30,}", payload)
