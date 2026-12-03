"""Verify vendored native dependency bytes against the reviewed manifest."""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def main():
    manifest = json.loads((ROOT / "native/third_party/dependencies.json").read_text(encoding="utf-8"))
    if manifest["schema_version"] != 1:
        raise ValueError("unknown native dependency manifest")
    for dependency in manifest["dependencies"]:
        if not re.fullmatch(r"[0-9a-f]{40}", dependency["commit"]):
            raise ValueError("dependency must pin a full commit SHA")
        if dependency["license"] not in ("MIT", "BSL-1.0") or dependency["local_patches"]:
            raise ValueError("dependency license/patch policy needs explicit review")
        for item in dependency["files"]:
            path = (ROOT / item["local_path"]).resolve()
            if not path.is_relative_to(ROOT / "native/third_party"):
                raise ValueError("dependency path outside vendor directory")
            if hashlib.sha256(path.read_bytes()).hexdigest() != item["sha256"]:
                raise ValueError(f"native dependency hash mismatch: {item['local_path']}")
    print("native dependency SHA, license and file hashes verified")


if __name__ == "__main__":
    main()
