"""Unit tests for dbcompose: catalog/blueprint integrity, diagnosis, scaffold output."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "cli"))

import dbcompose  # noqa: E402


class CatalogBlueprintIntegrity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = dbcompose.load_catalog()
        cls.arch = dbcompose.load_archetypes()
        cls.comp_ids = dbcompose.component_ids(cls.catalog)

    def test_catalog_has_18_components(self):
        self.assertEqual(len(self.catalog["components"]), 18)

    def test_catalog_has_9_layers(self):
        self.assertEqual(len(self.catalog["layers"]), 9)

    def test_all_layers_have_components(self):
        used = {c["layer"] for c in self.catalog["components"]}
        # 'storage_format' and 'distributed' etc. — every declared layer must be used
        self.assertEqual(used, set(self.catalog["layers"]))

    def test_required_crates_present(self):
        for cid in [
            "datafusion", "sqlparser-rs", "pg_query", "arrow-rs", "parquet-rs",
            "lance", "vortex", "iceberg-rust", "delta-rs", "object_store", "opendal",
            "slatedb", "fjall", "redb", "pgwire", "arrow-flight", "datafusion-ballista", "tonic",
        ]:
            self.assertIn(cid, self.comp_ids, f"missing component {cid}")

    def test_archetypes_reference_valid_components(self):
        for arch in self.arch["archetypes"]:
            for layer, ids in arch["layers"].items():
                self.assertIn(layer, self.catalog["layers"], f"{arch['id']} bad layer {layer}")
                for cid in ids:
                    self.assertIn(cid, self.comp_ids, f"{arch['id']} references unknown {cid}")

    def test_archetype_component_layers_match(self):
        """A component listed under a layer in an archetype must have that layer in the catalog."""
        by_id = {c["id"]: c for c in self.catalog["components"]}
        for arch in self.arch["archetypes"]:
            for layer, ids in arch["layers"].items():
                for cid in ids:
                    self.assertEqual(
                        by_id[cid]["layer"], layer,
                        f"{arch['id']} puts {cid} in {layer} but catalog says {by_id[cid]['layer']}",
                    )


class DiagnoseTests(unittest.TestCase):
    def base(self, **over):
        a = {
            "access": "analytics", "mutability": "append-only",
            "gravity": "local", "scale": "gb", "interface": "embedded",
            "workload": "generic", "distributed": False,
        }
        a.update(over)
        return dbcompose.recommend(a)

    def test_analytics_object_store_is_lakehouse(self):
        r = self.base(gravity="object-store", scale="tb")
        self.assertEqual(r["verdict"], "build")
        self.assertEqual(r["archetype"], "lakehouse-sql-node")
        self.assertIn("object_store", r["components"])

    def test_analytics_local_is_embedded(self):
        self.assertEqual(self.base()["archetype"], "embedded-analytics")

    def test_oltp_is_adopt_first(self):
        r = self.base(access="oltp", interface="pgwire")
        self.assertEqual(r["verdict"], "adopt")
        self.assertIsNone(r["archetype"])
        self.assertTrue(any("PostgreSQL" in w for w in r["warnings"]))

    def test_hybrid_access_is_htap(self):
        r = self.base(access="hybrid", mutability="row-updates")
        self.assertEqual(r["archetype"], "local-htap")

    def test_vector_workload(self):
        self.assertEqual(self.base(workload="vector")["archetype"], "ai-vector-db")

    def test_federation_workload(self):
        self.assertEqual(self.base(workload="federation")["archetype"], "sql-federation-proxy")

    def test_streaming_workload(self):
        self.assertEqual(self.base(workload="streaming")["archetype"], "hybrid-streaming-db")

    def test_pb_scale_warns_without_distributed(self):
        r = self.base(gravity="object-store", scale="pb")
        self.assertEqual(r["archetype"], "lakehouse-sql-node")
        self.assertTrue(any("single node" in w or "exhaust" in w for w in r["warnings"]))

    def test_pb_with_distributed_flag(self):
        r = self.base(gravity="object-store", scale="pb", distributed=True)
        self.assertEqual(r["archetype"], "distributed-analytics")
        self.assertIn("datafusion-ballista", r["components"])

    def test_row_updates_on_lakehouse_warns(self):
        r = self.base(gravity="object-store", mutability="row-updates")
        self.assertTrue(any("LSM" in w for w in r["warnings"]))

    def test_recommendations_use_known_archetypes(self):
        known = {a["id"] for a in dbcompose.load_archetypes()["archetypes"]}
        for access in ("analytics", "hybrid"):
            for gravity in ("local", "object-store", "hybrid"):
                r = self.base(access=access, gravity=gravity)
                if r["verdict"] == "build":
                    self.assertIn(r["archetype"], known)


class ScaffoldTests(unittest.TestCase):
    def test_scaffold_writes_three_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            files = dbcompose.scaffold("lakehouse-sql-node", "mydb", Path(tmp))
            self.assertEqual(len(files), 3)
            for f in files:
                self.assertTrue(f.exists())

    def test_scaffold_cargo_has_core_deps(self):
        with tempfile.TemporaryDirectory() as tmp:
            dbcompose.scaffold("embedded-analytics", "mydb", Path(tmp))
            cargo = (Path(tmp) / "Cargo.toml").read_text()
            for dep in ['datafusion', 'sqlparser', 'parquet', 'arrow', 'redb', 'tokio']:
                self.assertIn(dep, cargo)

    def test_scaffold_main_mentions_archetype(self):
        with tempfile.TemporaryDirectory() as tmp:
            dbcompose.scaffold("ai-vector-db", "vectordb", Path(tmp))
            main = (Path(tmp) / "src" / "main.rs").read_text()
            self.assertIn("ai-vector-db", main)
            self.assertIn("SessionContext", main)

    def test_scaffold_lakehouse_mentions_s3(self):
        with tempfile.TemporaryDirectory() as tmp:
            dbcompose.scaffold("lakehouse-sql-node", "mydb", Path(tmp))
            main = (Path(tmp) / "src" / "main.rs").read_text()
            self.assertIn("AmazonS3Builder", main)

    def test_scaffold_architecture_md_references_seams(self):
        with tempfile.TemporaryDirectory() as tmp:
            dbcompose.scaffold("sql-federation-proxy", "fed", Path(tmp))
            md = (Path(tmp) / "ARCHITECTURE.md").read_text()
            self.assertIn("When to choose", md)
            self.assertIn("Component stack", md)

    def test_scaffold_unknown_archetype_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(SystemExit):
                dbcompose.scaffold("nope", "x", Path(tmp))

    def test_all_archetypes_scaffold(self):
        with tempfile.TemporaryDirectory() as tmp:
            for arch in dbcompose.load_archetypes()["archetypes"]:
                out = Path(tmp) / arch["id"]
                files = dbcompose.scaffold(arch["id"], "demo", out)
                cargo = (out / "Cargo.toml").read_text()
                assert 'name = "demo"' in cargo
                assert len(files) == 3


class CliSmokeTests(unittest.TestCase):
    def test_catalog_json_valid(self):
        rc = dbcompose.main(["catalog", "--json"])
        self.assertEqual(rc, 0)

    def test_blueprints_json_valid(self):
        rc = dbcompose.main(["blueprints", "--json"])
        self.assertEqual(rc, 0)

    def test_diagnose_flagged_returns_0(self):
        rc = dbcompose.main([
            "diagnose", "--access", "analytics", "--mutability", "append-only",
            "--gravity", "object-store", "--scale", "tb", "--interface", "pgwire",
        ])
        self.assertEqual(rc, 0)

    def test_diagnose_oltp_returns_2(self):
        rc = dbcompose.main([
            "diagnose", "--access", "oltp", "--mutability", "row-updates",
            "--gravity", "local", "--scale", "gb", "--interface", "pgwire",
        ])
        self.assertEqual(rc, 2)



class ScaffoldFromVariantTests(unittest.TestCase):
    def test_proven_variants_match_manifest(self):
        manifest = json.loads((ROOT / "implementations" / "manifest.json").read_text(encoding="utf-8"))
        expected = sorted(i["id"] for i in manifest["implementations"] if i["status"] == "proven")
        got = [v["id"] for v in dbcompose.proven_variants()]
        self.assertEqual(got, expected)
        self.assertEqual(len(got), 16)

    def test_from_variant_renames_ballista_everywhere(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "my-dist-db"
            written = dbcompose.scaffold_from_variant("ballista-distributed-sql", "my-dist-db", out)
            self.assertGreater(len(written), 10)
            cargo = (out / "Cargo.toml").read_text(encoding="utf-8")
            self.assertIn('name = "my-dist-db"', cargo)
            self.assertNotIn('name = "ballista-distributed-sql"', cargo)
            lock = (out / "Cargo.lock").read_text(encoding="utf-8")
            self.assertIn('name = "my-dist-db"', lock)
            self.assertNotIn('name = "ballista-distributed-sql"', lock)
            test_rs = (out / "tests" / "remote_cluster.rs").read_text(encoding="utf-8")
            self.assertIn("my_dist_db::", test_rs)
            self.assertIn("CARGO_BIN_EXE_my-dist-db", test_rs)
            self.assertTrue((out / "docs" / "PERF.md").is_file())
            self.assertFalse((out / "target").exists())
            self.assertFalse((out / "data").exists())
            origin = (out / "DBCOMPOSE_ORIGIN.md").read_text(encoding="utf-8")
            self.assertIn("ballista-distributed-sql", origin)
            for path in out.rglob("*"):
                if path.is_file() and path.name != "DBCOMPOSE_ORIGIN.md":
                    txt = path.read_text(encoding="utf-8")
                    self.assertNotIn("ballista-distributed-sql", txt, str(path))
                    self.assertNotIn("ballista_distributed_sql", txt, str(path))

    def test_from_variant_handles_lib_and_examples_and_underscore_name(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "edge"
            dbcompose.scaffold_from_variant("embedded-analytics-minimal", "edge_analytics", out)
            cargo = (out / "Cargo.toml").read_text(encoding="utf-8")
            self.assertIn('name = "edge_analytics"', cargo)
            self.assertNotIn("embedded-analytics-minimal", cargo)

    def test_from_variant_excludes_data_symlink(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "codec"
            dbcompose.scaffold_from_variant("parquet-codec-lab", "codec", out)
            self.assertFalse((out / "data").exists())

    def test_from_variant_rejects_bad_inputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            for bad_name in ("../evil", "-lead", "UPPER", "has space", "trail-", "a--b"):
                with self.assertRaises(SystemExit):
                    dbcompose.scaffold_from_variant("cli-repl", bad_name, Path(tmp) / "x")
            with self.assertRaises(SystemExit):
                dbcompose.scaffold_from_variant("does-not-exist", "okname", Path(tmp) / "x")
            # unproven/unknown id must fail even if it looks like an archetype-only name
            non_empty = Path(tmp) / "occupied"
            non_empty.mkdir()
            (non_empty / "keep.txt").write_text("hi", encoding="utf-8")
            with self.assertRaises(SystemExit):
                dbcompose.scaffold_from_variant("cli-repl", "okname", non_empty)
            self.assertEqual((non_empty / "keep.txt").read_text(encoding="utf-8"), "hi")

    def test_cli_scaffold_modes_and_listing(self):
        self.assertEqual(dbcompose.main(["scaffold", "--list-variants"]), 0)
        self.assertEqual(dbcompose.main(["scaffold", "--name", "foo"]), 3)
        self.assertEqual(
            dbcompose.main(["scaffold", "--name", "foo", "--archetype", "cli-repl", "--from-variant", "cli-repl"]),
            3,
        )
        self.assertEqual(dbcompose.main(["scaffold", "--from-variant", "cli-repl"]), 3)
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "my-repl"
            rc = dbcompose.main(["scaffold", "--from-variant", "cli-repl", "--name", "my-repl", "--path", str(out)])
            self.assertEqual(rc, 0)
            self.assertIn('name = "my-repl"', (out / "Cargo.toml").read_text(encoding="utf-8"))
            rc2 = dbcompose.main(["scaffold", "--archetype", "embedded-analytics", "--name", "my-min", "--path", str(Path(tmp) / "my-min")])
            self.assertEqual(rc2, 0)

    def test_generic_scaffold_rejects_traversal_and_nonempty(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(SystemExit):
                dbcompose.scaffold("lakehouse-sql-node", "../escape", Path(tmp) / "x")



if __name__ == "__main__":
    unittest.main()
