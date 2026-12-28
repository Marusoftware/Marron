import importlib.util
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "license_compliance.py"
SPEC = importlib.util.spec_from_file_location("license_compliance", SCRIPT)
LICENSE = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(LICENSE)


POLICY = {
    "allowed": ["MIT", "Apache-2.0", "Unicode-3.0"],
    "review": ["LGPL-2.1-or-later", "MPL-2.0", "CDLA-Permissive-2.0"],
    "forbidden_families": ["GPL", "AGPL", "SSPL"],
}


class SpdxPolicyTests(unittest.TestCase):
    def test_allowlisted_license(self):
        self.assertEqual(LICENSE.evaluate_spdx("MIT", POLICY)[0], "allowed")

    def test_unicode_license_is_allowed(self):
        self.assertEqual(LICENSE.evaluate_spdx("Unicode-3.0", POLICY)[0], "allowed")

    def test_common_permissive_license_aliases_are_recognized(self):
        for expression in ("Apache 2.0", "Expat", "MIT/X11", "X11"):
            with self.subTest(expression=expression):
                self.assertEqual(LICENSE.evaluate_spdx(expression, POLICY)[0], "allowed")

    def test_legacy_slash_separated_license_choices_are_or(self):
        for expression in ("MIT/Apache-2.0", "Apache-2.0/MIT", "Apache-2.0 / MIT"):
            with self.subTest(expression=expression):
                self.assertEqual(LICENSE.evaluate_spdx(expression, POLICY)[0], "allowed")

    def test_slash_inside_non_license_text_is_not_rewritten(self):
        expression = "https://example.invalid/license/MIT"
        self.assertEqual(LICENSE.normalize_legacy_spdx_expression(expression), expression)

    def test_gpl_families_are_forbidden(self):
        for expression in ("GPL-2.0-only", "GPL-3.0-or-later", "AGPL-3.0-only", "SSPL-1.0"):
            with self.subTest(expression=expression):
                self.assertEqual(LICENSE.evaluate_spdx(expression, POLICY)[0], "forbidden")

    def test_permitted_or_alternative_satisfies_expression(self):
        self.assertEqual(LICENSE.evaluate_spdx("MIT OR LGPL-2.1-or-later", POLICY)[0], "allowed")

    def test_and_requires_each_license_to_be_allowed(self):
        self.assertEqual(LICENSE.evaluate_spdx("MIT AND LGPL-2.1-or-later", POLICY)[0], "review")

    def test_exception_clause_keeps_base_license_category(self):
        self.assertEqual(
            LICENSE.evaluate_spdx("GPL-2.0-only WITH Classpath-exception-2.0", POLICY)[0],
            "forbidden",
        )
        policy = POLICY | {
            "allowed": POLICY["allowed"] + ["GPL-2.0-only WITH Classpath-exception-2.0"],
        }
        self.assertEqual(
            LICENSE.evaluate_spdx("GPL-2.0-only WITH Classpath-exception-2.0", policy)[0],
            "forbidden",
        )

    def test_unknown_exception_clause_requires_review(self):
        self.assertEqual(LICENSE.evaluate_spdx("MIT WITH Unrecognized-exception", POLICY)[0], "review")

    def test_explicitly_allowlisted_exception_clause_is_allowed(self):
        policy = POLICY | {"allowed": POLICY["allowed"] + ["Apache-2.0 WITH LLVM-exception"]}
        self.assertEqual(LICENSE.evaluate_spdx("Apache-2.0 WITH LLVM-exception", policy)[0], "allowed")

    def test_with_cannot_be_applied_to_a_compound_expression(self):
        self.assertEqual(LICENSE.evaluate_spdx("(MIT OR Apache-2.0) WITH LLVM-exception", POLICY)[0], "unknown")
        self.assertEqual(LICENSE.evaluate_spdx("MIT WITH (Classpath-exception-2.0)", POLICY)[0], "unknown")

    def test_grouped_spdx_choices_remain_valid(self):
        self.assertEqual(LICENSE.evaluate_spdx("(MIT OR Apache-2.0)", POLICY)[0], "allowed")

    def test_unapproved_license_requires_review(self):
        self.assertEqual(LICENSE.evaluate_spdx("CDLA-Permissive-2.0", POLICY)[0], "review")

    def test_missing_and_invalid_expressions_are_unknown(self):
        self.assertEqual(LICENSE.evaluate_spdx(None, POLICY)[0], "unknown")
        self.assertEqual(LICENSE.evaluate_spdx("MIT / Apache 2.0", POLICY)[0], "unknown")

    def test_syft_license_metadata_is_normalized(self):
        component = {"licenses": [
            {"license": {"id": "GPL-3.0-only"}},
            {"license": {"name": "MIT"}},
            {"expression": "LGPL-2.1-or-later"},
            {"license": {"id": "sha256:" + "a" * 64}},
            {"license": {"id": "AND"}},
        ]}
        self.assertEqual(
            LICENSE.syft_license_expressions(component),
            ["GPL-3.0-only", "LGPL-2.1-or-later", "MIT"],
        )

    def test_container_package_purl_ecosystem(self):
        self.assertEqual(LICENSE.purl_ecosystem("pkg:deb/debian/bash@5.2"), "deb")
        self.assertEqual(LICENSE.purl_ecosystem("pkg:apk/alpine/busybox@1.2"), "apk")


class ExceptionTests(unittest.TestCase):
    def test_exact_exception_matches_all_dimensions(self):
        entries = [{
            "ecosystem": "cargo", "name": "sample", "version": "1.2.3",
            "license": "MPL-2.0", "reason": "Reviewed for this release",
        }]
        self.assertIsNotNone(LICENSE.find_exception(entries, "cargo", "sample", "1.2.3", "MPL-2.0"))
        self.assertIsNone(LICENSE.find_exception(entries, "cargo", "sample", "1.2.4", "MPL-2.0"))
        self.assertIsNone(LICENSE.find_exception(entries, "cargo", "sample", "1.2.3", "LGPL-2.1-only"))
        self.assertIsNone(LICENSE.find_exception(entries, "npm", "sample", "1.2.3", "MPL-2.0"))

    def test_wildcard_versions_are_rejected(self):
        with self.assertRaises(LICENSE.ComplianceError):
            LICENSE.validate_exceptions({"exceptions": [{
                "ecosystem": "npm", "name": "sample", "version": "1.*",
                "license": "MIT", "reason": "too broad",
            }]})

    def test_semver_ranges_are_rejected_for_registry_ecosystems(self):
        for version in ("^1.2.3", "~1.2.3"):
            with self.subTest(version=version):
                with self.assertRaises(LICENSE.ComplianceError):
                    LICENSE.validate_exceptions({"exceptions": [{
                        "ecosystem": "npm", "name": "sample", "version": version,
                        "license": "MIT", "reason": "not exact",
                    }]})

    def test_container_purl_ecosystem_is_supported_for_exact_exceptions(self):
        entries = LICENSE.validate_exceptions({"exceptions": [{
            "ecosystem": "golang", "name": "golang.org/x/sys", "version": "0.1.0",
            "license": "BSD-3-Clause", "reason": "Reviewed the exact image package version",
        }]})
        self.assertEqual(entries[0]["ecosystem"], "golang")
        with self.assertRaises(LICENSE.ComplianceError):
            LICENSE.validate_exceptions({"exceptions": [{
                "ecosystem": "go lang", "name": "sample", "version": "1.0.0",
                "license": "MIT", "reason": "invalid ecosystem syntax",
            }]})

    def test_npm_exception_must_match_exact_metadata(self):
        entries = [{
            "ecosystem": "npm", "name": "sample", "version": "1.2.3",
            "license": "MPL-2.0", "reason": "reviewed exact version",
        }]
        records = [{"name": "sample", "version": "1.2.3", "license": "MPL-2.0"}]
        self.assertEqual(LICENSE.validate_npm_exceptions(entries, records), [])
        records[0]["license"] = "MIT"
        self.assertEqual(len(LICENSE.validate_npm_exceptions(entries, records)), 1)


class PnpmLockTests(unittest.TestCase):
    def test_scoped_package_key(self):
        self.assertEqual(
            LICENSE.parse_pnpm_package_key("'@scope/example@2.3.4'"),
            ("@scope/example", "2.3.4"),
        )
        self.assertEqual(
            LICENSE.parse_pnpm_package_key("@scope/example@2.3.4(peer@5.6.7)"),
            ("@scope/example", "2.3.4"),
        )

    def test_runtime_and_development_are_separate(self):
        lock = {
            "importers": {".": {
                "dependencies": {"runtime-root": {"version": "1.0.0"}},
                "devDependencies": {"dev-root": {"version": "2.0.0"}},
            }},
            "snapshots": {
                "runtime-root@1.0.0": {"dependencies": {"shared": "3.0.0"}},
                "shared@3.0.0": {},
                "dev-root@2.0.0": {"dependencies": {"dev-child": "4.0.0"}},
                "dev-child@4.0.0": {},
            },
        }
        runtime, development = LICENSE.pnpm_runtime_and_dev(lock)
        self.assertEqual(runtime, {("runtime-root", "1.0.0"), ("shared", "3.0.0")})
        self.assertEqual(development, {("dev-root", "2.0.0"), ("dev-child", "4.0.0")})

    def test_dependency_path_distinguishes_direct_and_transitive(self):
        lock = {
            "importers": {".": {"dependencies": {"runtime-root": {"version": "1.0.0"}}}},
            "snapshots": {
                "runtime-root@1.0.0": {"dependencies": {"shared": "3.0.0"}},
                "shared@3.0.0": {},
            },
        }
        self.assertEqual(LICENSE.pnpm_shortest_path(lock, ("runtime-root", "1.0.0")), ["runtime-root@1.0.0"])
        self.assertEqual(
            LICENSE.pnpm_shortest_path(lock, ("shared", "3.0.0")),
            ["runtime-root@1.0.0", "shared@3.0.0"],
        )


class CargoMetadataTests(unittest.TestCase):
    def test_all_metadata_packages_are_evaluated_with_exact_paths(self):
        root = "path+marron#0.1.0"
        allowed = "registry+https://example.invalid#allowed-1.0.0"
        review = "registry+https://example.invalid#review-1.0.0"
        unknown = "registry+https://example.invalid#unknown-1.0.0"
        metadata = {
            "packages": [
                {"id": root, "name": "marron-core", "version": "0.1.0", "source": None, "license": "MIT"},
                {"id": allowed, "name": "allowed", "version": "1.0.0", "source": "registry+https://example.invalid", "license": "MIT/Apache-2.0"},
                {"id": review, "name": "review", "version": "1.0.0", "source": "registry+https://example.invalid", "license": "CDLA-Permissive-2.0"},
                {"id": unknown, "name": "unknown", "version": "1.0.0", "source": "registry+https://example.invalid", "license": None},
            ],
            "resolve": {
                "root": root,
                "nodes": [
                    {"id": root, "deps": [
                        {"name": "allowed", "pkg": allowed, "dep_kinds": [{"kind": None}]},
                        {"name": "review", "pkg": review, "dep_kinds": [{"kind": None}]},
                        {"name": "unknown", "pkg": unknown, "dep_kinds": [{"kind": "dev"}]},
                    ]},
                    {"id": allowed, "deps": []},
                    {"id": review, "deps": []},
                    {"id": unknown, "deps": []},
                ],
            },
        }
        findings = LICENSE.evaluate_cargo_packages(metadata, POLICY, [], {allowed, review})
        self.assertEqual({item["name"]: item["status"] for item in findings}, {
            "review": "review", "unknown": "unknown",
        })
        review_finding = next(item for item in findings if item["name"] == "review")
        self.assertEqual(review_finding["dependency_path"], ["marron-core@0.1.0", "review@1.0.0"])
        self.assertEqual(review_finding["dependency_type"], "direct")
        unknown_finding = next(item for item in findings if item["name"] == "unknown")
        self.assertEqual(unknown_finding["dependency_scope"], "development/build-or-target-specific")


class ContainerAuditTests(unittest.TestCase):
    def test_build_only_findings_fail_the_audit(self):
        finding = {"status": "forbidden", "name": "bash"}
        self.assertEqual(LICENSE.container_audit_status([], [], [finding], []), "fail")
        self.assertEqual(LICENSE.container_audit_status([], [], [], []), "pass")

    def test_source_fingerprint_ignores_mtime_but_tracks_content(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "frontend").mkdir()
            (root / "src").mkdir()
            (root / "migrations").mkdir()
            source = root / "src" / "main.rs"
            source.write_text("fn main() {}\n", encoding="utf-8")
            first = LICENSE.container_source_fingerprint(root)
            source.touch()
            self.assertEqual(LICENSE.container_source_fingerprint(root), first)
            source.write_text("fn main() { println!(\"changed\"); }\n", encoding="utf-8")
            self.assertNotEqual(LICENSE.container_source_fingerprint(root), first)


if __name__ == "__main__":
    unittest.main()
