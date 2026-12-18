#!/usr/bin/env python3
"""Generate docs/data.json for the GitHub Pages browser.

Reads the machine-readable source of truth (catalog/components.json and
blueprints/archetypes.json) so the site can never drift from them.
Run after editing either file: python3 tools/generate_site.py
"""
import datetime
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "docs" / "data.json"


def main():
    catalog = json.loads((ROOT / "catalog" / "components.json").read_text())
    blueprints = json.loads((ROOT / "blueprints" / "archetypes.json").read_text())

    data = {
        "generated": datetime.date.today().isoformat(),
        "layers": catalog["layers"],
        "components": catalog["components"],
        "archetypes": blueprints["archetypes"],
    }
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text(json.dumps(data, indent=1))
    print(f"wrote {OUT}: {len(data['components'])} components, "
          f"{len(data['archetypes'])} archetypes, {len(data['layers'])} layers")


if __name__ == "__main__":
    main()
