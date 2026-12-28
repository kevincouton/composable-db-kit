import importlib.util
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("check_freshness", ROOT / "scripts" / "check_freshness.py")
cf = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cf)


class FreshnessParserTests(unittest.TestCase):
    def test_parse_dependencies_section_only(self):
        toml = """
[package]
name = "demo"

[dependencies]
datafusion = "46"
arrow = { version = "54", features = ["ipc"] } # lockstep comment
pgwire = "0.32"
tokio.workspace = true

[dev-dependencies]
tempfile = "3"
"""
        deps = cf.parse_cargo_deps(toml)
        self.assertEqual(deps, {"datafusion": "46", "arrow": "54", "pgwire": "0.32"})

    def test_sparse_index_paths(self):
        self.assertEqual(cf.sparse_index_path("a"), "1/a")
        self.assertEqual(cf.sparse_index_path("pq"), "2/pq")
        self.assertEqual(cf.sparse_index_path("sql"), "3/s/sql")
        self.assertEqual(cf.sparse_index_path("redb"), "re/db/redb")
        self.assertEqual(cf.sparse_index_path("DataFusion"), "da/ta/datafusion")

    def test_classify_semver_levels(self):
        self.assertEqual(cf.classify("46", "46.0.5"), "patch")
        self.assertEqual(cf.classify("46", "46.2.0"), "minor")
        self.assertEqual(cf.classify("46", "47.0.0"), "major")
        self.assertEqual(cf.classify("0.28", "0.28.1"), "patch")
        self.assertEqual(cf.classify("0.28", "0.32.1"), "minor")
        self.assertEqual(cf.classify("1.2.3", "1.2.3"), "current")
        self.assertEqual(cf.classify("1.2.3", "1.2.2"), "current")

    def test_family_mapping(self):
        self.assertEqual(cf.family_for("datafusion"), "datafusion-stack")
        self.assertEqual(cf.family_for("arrow-schema"), "datafusion-stack")
        self.assertEqual(cf.family_for("parquet"), "datafusion-stack")
        self.assertEqual(cf.family_for("opentelemetry-otlp"), "opentelemetry")
        self.assertEqual(cf.family_for("tracing-opentelemetry"), "opentelemetry")
        self.assertIsNone(cf.family_for("tokio"))


if __name__ == "__main__":
    unittest.main()
