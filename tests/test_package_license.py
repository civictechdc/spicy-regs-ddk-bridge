"""Verify PEP 639 license metadata and LICENSE bytes in the built wheel."""

from __future__ import annotations

import shutil
import subprocess
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_built_wheel_declares_mit_and_includes_license(tmp_path: Path) -> None:
    uv = shutil.which("uv")
    assert uv is not None, "uv binary required to verify wheel license metadata"
    out_dir = tmp_path / "dist"
    subprocess.run(
        [uv, "build", "--wheel", "--out-dir", str(out_dir), str(ROOT)],
        check=True,
        capture_output=True,
        text=True,
    )
    wheels = list(out_dir.glob("spicy_regs_ddk_bridge-*.whl"))
    assert len(wheels) == 1
    with zipfile.ZipFile(wheels[0]) as zf:
        metadata_names = [n for n in zf.namelist() if n.endswith(".dist-info/METADATA")]
        assert len(metadata_names) == 1
        metadata = zf.read(metadata_names[0]).decode("utf-8")
        assert "License-Expression: MIT\n" in metadata
        assert "License-File: LICENSE\n" in metadata
        license_names = [n for n in zf.namelist() if n.endswith(".dist-info/licenses/LICENSE")]
        assert len(license_names) == 1
        packaged = zf.read(license_names[0])
        assert packaged == (ROOT / "LICENSE").read_bytes()
        assert b"Civic Tech DC and Michael F. Deeb" in packaged
