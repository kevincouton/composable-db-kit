"""Manifest integrity: implementations reference real archetypes and directories."""

import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class ImplementationsManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.manifest = json.loads(
            (ROOT / "implementations" / "manifest.json").read_text(encoding="utf-8")
        )
        cls.archetypes = {
            a["id"] for a in json.loads(
                (ROOT / "blueprints" / "archetypes.json").read_text(encoding="utf-8")
            )["archetypes"]
        }

    def test_ids_unique(self):
        ids = [i["id"] for i in self.manifest["implementations"]]
        self.assertEqual(len(ids), len(set(ids)), "duplicate implementation ids")

    def test_archetypes_exist(self):
        for impl in self.manifest["implementations"]:
            self.assertIn(
                impl["archetype"], self.archetypes,
                f"{impl['id']} references unknown archetype {impl['archetype']}",
            )

    def test_proven_impls_have_real_dirs(self):
        for impl in self.manifest["implementations"]:
            if impl["status"] == "proven":
                d = ROOT / impl["dir"]
                self.assertTrue(d.is_dir(), f"proven impl {impl['id']} missing dir {impl['dir']}")
                self.assertTrue((d / "Cargo.toml").exists(), f"{impl['id']} lacks Cargo.toml")

    def test_taste_tags_nonempty(self):
        for impl in self.manifest["implementations"]:
            self.assertTrue(impl["taste"], f"{impl['id']} must declare at least one taste tag")

    def test_status_vocabulary(self):
        for impl in self.manifest["implementations"]:
            self.assertIn(impl["status"], ("planned", "scaffolded", "proven"))

    def test_every_archetype_has_proven_implementation(self):
        for arch in sorted(self.archetypes):
            self.assertTrue(
                any(i["archetype"] == arch and i["status"] == "proven" for i in self.manifest["implementations"]),
                f"archetype {arch} has no proven implementation",
            )

    def test_at_least_one_proven(self):
        self.assertTrue(
            any(i["status"] == "proven" for i in self.manifest["implementations"]),
            "the kit must keep at least one proven implementation",
        )


if __name__ == "__main__":
    unittest.main()
