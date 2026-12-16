"""Exercise validation selection independently from release builds and GitHub credentials."""
import importlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest
from unittest.mock import patch

planner = importlib.import_module("plan-pr-images")


class ValidationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.services = ("agent", "codemode", "api-rs", "slackbotv2", "linearbot")
        self.all = {("api-rs", "linux/amd64"), ("agent", "linux/amd64"), ("agent", "linux/arm64"),
                    ("slackbotv2", "linux/amd64"), ("linearbot", "linux/amd64"),
                    ("codemode", "linux/amd64"), ("codemode", "linux/arm64")}
        for service, platform in self.all:
            if service in ("codemode", "agent"):
                sources = ["Cargo.toml", "Cargo.lock", "crates", "connectors"]
                if service == "agent":
                    sources.append("harness")
            elif service == "api-rs":
                sources = ["Cargo.toml", "Cargo.lock", "crates", "services/console/web"]
            else:
                sources = [f"services/{service}", "packages", "pnpm-lock.yaml"]
            filename = f"{service}-{platform.split('/')[1]}.json"
            (self.directory / filename).write_text(json.dumps({"inputs": sources, "materials": [["base", "digest"]]}))

    def select(self, paths, digest="digest", baseline="base", **options):
        with patch.object(planner.images, "SERVICES", self.services), \
             patch.object(planner.images, "changed_paths", return_value=set(paths)), \
             patch.object(planner.images, "manifest", return_value=(digest, {})):
            return {(row["service"], row["platform"]) for row in planner.matrix(self.directory, baseline, "HEAD", **options)}

    def test_isolated_shared_and_probe_changes(self):
        self.assertEqual(self.select(["services/slackbotv2/src/user-input.ts"]), {("slackbotv2", "linux/amd64")})
        self.assertEqual(self.select(["packages/shared/file"]), {p for p in self.all if p[0] in ("slackbotv2", "linearbot")})
        self.assertEqual(self.select([planner.images.AGENT_PROBE]), {p for p in self.all if p[0] == "agent"})
        self.assertEqual(self.select(["docs/intro.md"]), set())

    def test_codemode_inputs_on_both_platforms(self):
        for path in ("Cargo.toml", "Cargo.lock", "crates/centaur-codemode/src/lib.rs",
                     "crates/centaur-sandbox-core/src/lib.rs"):
            with self.subTest(path=path):
                self.assertEqual(self.select([path]), {p for p in self.all if p[0] in ("codemode", "agent", "api-rs")})
        self.assertEqual(self.select(["connectors/example/index.ts"]),
                         {p for p in self.all if p[0] in ("codemode", "agent")})
        for path in ("Dockerfile.rust", "Dockerfile.rust.dockerignore"):
            self.assertEqual(self.select([path]), {p for p in self.all if p[0] in ("codemode", "api-rs")})
        self.assertEqual(self.select(["services/console/web/src/App.tsx"]), {("api-rs", "linux/amd64")})

    def test_missing_proof_moved_base_and_ignores(self):
        self.assertEqual(self.select([".dockerignore"]), self.all)
        self.assertEqual(self.select([], digest="moved"), self.all)
        self.assertEqual(self.select([], baseline=None), self.all)
        (self.directory / "agent-arm64.json").unlink()
        self.assertEqual(self.select([]), {("agent", "linux/arm64")})

    def test_full_pr_matrix_uses_publication_recipes(self):
        published = planner.images.plan("", "a" * 40)["build"]["include"]
        expected = [
            {key: value for key, value in row.items() if key != "context"}
            for row in published
            if row["platform"] == "linux/amd64" or row["service"] in ("agent", "codemode")
        ]
        self.assertCountEqual(planner.matrix(self.directory, None, "HEAD"), expected)

    def test_prs_check_amd64_only(self):
        amd64 = {p for p in self.all if p[1] == "linux/amd64"}
        self.assertEqual(self.select([], baseline=None, arm64=False), amd64)
        self.assertEqual(self.select(["connectors/example/index.ts"], arm64=False),
                         {("codemode", "linux/amd64"), ("agent", "linux/amd64")})

    def test_amd64_rust_services_share_one_job(self):
        selected = planner.matrix(self.directory, None, "HEAD")
        jobs = planner.jobs(selected)
        self.assertCountEqual(jobs["rust"], planner.images.RUST_TARGETS)
        separate = jobs["matrix"]["include"]
        self.assertEqual([(row["service"], row["platform"]) for row in separate
                          if row["dockerfile"] == "Dockerfile.rust"], [("codemode", "linux/arm64")])
        self.assertEqual(len(separate) + len(jobs["rust"]), len(selected))
        self.assertTrue(jobs["has_build"])
        self.assertEqual(planner.jobs([]), {"matrix": {"include": []}, "has_build": False, "rust": []})
        bake = Path(__file__).parents[1].joinpath("docker-bake.rust.hcl").read_text()
        targets = json.loads(re.search(r"matrix += \{ service = (\[.*\]) \}", bake)[1])
        self.assertCountEqual(targets, planner.images.RUST_TARGETS)

    def snapshot(self, base, runs, ancestors):
        """Run the lookup against passing push runs per branch, newest first."""
        calls = []
        def result(*args):
            calls.append(args)
            if args[:3] == ("gh", "run", "list"):
                shas = runs.get(args[args.index("--branch") + 1], [])
                return json.dumps([dict(databaseId=sha, headSha=sha, url="example") for sha in shas]).encode()
            if args[:3] == ("gh", "run", "download"):
                (self.directory / "revision").write_text(args[3])
            if args[:2] == ("git", "merge-base"):
                self.assertEqual((args[2], args[4]), ("--is-ancestor", "base"))
                if args[3] not in ancestors:
                    raise subprocess.CalledProcessError(1, args)
            return b""
        with patch.dict(os.environ, GITHUB_REPOSITORY="example/project", BASE_BRANCH=base, BASE_SHA="base"), \
             patch.object(planner.images, "run", side_effect=result):
            try:
                baseline = planner.base_snapshot(self.directory)
            except ValueError:
                baseline = None
        lookups = [args for args in calls if args[:3] == ("gh", "run", "list")]
        for lookup in lookups:
            for option, value in (("--event", "push"), ("--status", "success")):
                self.assertEqual(lookup[lookup.index(option) + 1], value)
        return baseline, [lookup[lookup.index("--branch") + 1] for lookup in lookups]

    def test_only_successful_base_push_runs_can_seed_other_prs(self):
        for base in ("main", "release/aws-core"):
            self.assertEqual(self.snapshot(base, {base: ["landed"]}, {"landed"}), ("landed", [base]))

    def test_stacked_prs_compare_with_a_protected_branch(self):
        # A run on the parent PR's own branch is never consulted, even if it exists.
        runs = {"feat/parent": ["unreviewed"], "release/aws-core": ["newer", "landed", "older"], "main": ["other"]}
        self.assertEqual(self.snapshot("feat/parent", runs, {"unreviewed", "landed", "older"}),
                         ("landed", ["release/aws-core"]))
        self.assertEqual(self.snapshot("feat/parent", runs, {"other"}), ("other", ["release/aws-core", "main"]))

    def test_baseline_must_be_an_ancestor(self):
        self.assertEqual(self.snapshot("feat/parent", {"release/aws-core": ["newer"], "main": ["other"]}, set()),
                         (None, ["release/aws-core", "main"]))
        self.assertEqual(self.snapshot("release/aws-core", {"main": ["other"]}, {"other"}),
                         (None, ["release/aws-core"]))


if __name__ == "__main__":
    unittest.main()
