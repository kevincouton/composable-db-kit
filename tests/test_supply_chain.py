"""Validate shared cargo-deny supply-chain configuration and CI wiring."""
import pathlib
import tomllib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


class SupplyChainConfigTests(unittest.TestCase):
    def setUp(self):
        self.cfg_path = ROOT / "implementations" / "deny.toml"
        self.cfg = tomllib.loads(self.cfg_path.read_text())

    def test_license_allowlist_permissive_only(self):
        allow = set(self.cfg["licenses"]["allow"])
        self.assertIn("MIT", allow)
        self.assertIn("Apache-2.0", allow)
        # Copyleft licenses must never slip into a permissive allowlist.
        for forbidden in ("GPL-2.0", "GPL-3.0", "AGPL-3.0", "LGPL-3.0", "SSPL-1.0"):
            self.assertNotIn(forbidden, allow)
        self.assertEqual(self.cfg["licenses"]["private"], {"ignore": True})

    def test_sources_crates_io_only_and_no_git(self):
        sources = self.cfg["sources"]
        self.assertEqual(sources["unknown-git"], "deny")
        self.assertEqual(sources["unknown-registry"], "deny")
        self.assertEqual(sources["allow-registry"],
                         ["https://github.com/rust-lang/crates.io-index"])

    def test_ignores_are_narrow_and_justified(self):
        cfg_lines = self.cfg_path.read_text().splitlines()
        ignores = self.cfg["advisories"]["ignore"]
        self.assertGreater(len(ignores), 0)
        self.assertEqual(len(ignores), len(set(ignores)), "duplicate advisory ignores")
        for adv_id in ignores:
            self.assertRegex(adv_id, r"^RUSTSEC-\d{4}-\d{4}$")
            idx = next(i for i, l in enumerate(cfg_lines) if f'"{adv_id}"' in l)
            start = idx
            while start > 0 and (cfg_lines[start - 1].lstrip().startswith(("#", '"RUSTSEC-'))
                                 or not cfg_lines[start - 1].strip()):
                start -= 1
            context = "\n".join(cfg_lines[start:idx])
            self.assertIn("#", context, f"{adv_id} lacks justification comment")
            self.assertRegex(context, r"(mitigation|Exposure|mitigat|Exit condition)",
                             f"{adv_id} must state exposure mitigation or exit condition")

    def test_unmaintained_policy_active_for_direct_deps(self):
        self.assertEqual(self.cfg["advisories"]["unmaintained"], "workspace")

    def test_gate_script_and_ci_wired(self):
        script = ROOT / "scripts" / "deny-gate.sh"
        self.assertTrue(script.is_file())
        self.assertTrue(script.stat().st_mode & 0o111, "deny-gate.sh not executable")
        ci = (ROOT / ".github" / "workflows" / "supply-chain.yml").read_text()
        self.assertIn("bash scripts/deny-gate.sh", ci)
        self.assertIn("implementations/deny.toml", ci)
        # `deny` is a required check in ruleset protect-main, so its PR trigger
        # must never have a `paths:` filter that would skip it on docs/CLI PRs.
        pr_block = ci.split("pull_request:", 1)[1].split("  push:", 1)[0]
        self.assertNotIn("paths:", pr_block)


if __name__ == "__main__":
    unittest.main()
