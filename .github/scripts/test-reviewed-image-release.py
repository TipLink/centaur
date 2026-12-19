"""Exercise the release admission script without credentials or GitHub writes."""
import importlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import unittest

SCRIPT = Path(__file__).with_name("verify-reviewed-image-release.sh")
SHA = "a" * 40
RELEASE_HEAD = "c" * 40
REPOSITORY = "example/centaur"
CHECKS = [
    ("Validate upstream patch source", "validate-patches.yml"),
    ("CI success", "ci.yml"),
    ("Console CI success", "console-ci.yml"),
    ("Validate CLI pyproject packaging", "validate-cli-packaging.yml"),
    ("Image validation success", "validate-images.yml"),
]


class AdmissionTest(unittest.TestCase):
    def run_gate(
        self,
        *,
        base="main",
        verified=True,
        draft=False,
        state="open",
        merged_at=None,
        merge_commit_sha=None,
        head_repo=REPOSITORY,
        base_repo=REPOSITORY,
        conclusion="success",
        run_sha=SHA,
        patch_check=True,
        event_name="workflow_dispatch",
        trigger_ref="refs/heads/candidate",
        trigger_ref_name="candidate",
        trigger_ref_type="branch",
        trigger_ref_created="",
        trigger_sha=SHA,
        dispatch_commit=SHA,
        ancestors=(),
        tag_object_type="commit",
        tag_object_sha=SHA,
    ):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            commit = {"sha": SHA, "verification": {"verified": verified, "reason": "valid"}}
            pull = {
                "number": 1,
                "base": {"ref": base, "repo": {"full_name": base_repo}},
                "head": {"sha": SHA, "ref": "candidate", "repo": {"full_name": head_repo}},
                "draft": draft,
                "state": state,
                "merged_at": merged_at,
                "merge_commit_sha": merge_commit_sha,
            }
            prefix = f"https://api.github.com/repos/{REPOSITORY}"
            replies = {
                f"{prefix}/git/commits/{SHA}": commit,
                f"{prefix}/commits/{SHA}/pulls": [pull],
            }
            if event_name == "push":
                replies[f"{prefix}/git/ref/tags/{trigger_ref_name}"] = {
                    "ref": trigger_ref,
                    "object": {"type": tag_object_type, "sha": tag_object_sha},
                }
            checks = []
            for number, (name, workflow) in enumerate(CHECKS, 1):
                if name == "Validate upstream patch source" and not patch_check:
                    continue
                checks.append({
                    "name": name,
                    "head_sha": SHA,
                    "app": {"slug": "github-actions"},
                    "status": "completed",
                    "conclusion": conclusion,
                    "details_url": f"https://github.com/{REPOSITORY}/actions/runs/{number}/job/1",
                })
                replies[f"{prefix}/actions/runs/{number}"] = {
                    "head_sha": run_sha,
                    "event": "pull_request",
                    "status": "completed",
                    "conclusion": conclusion,
                    "path": ".github/workflows/" + workflow,
                    "head_repository": {"full_name": REPOSITORY},
                    "head_branch": "candidate",
                }
            replies[f"{prefix}/commits/{SHA}/check-runs?filter=latest&per_page=100"] = {"check_runs": checks}
            (root / "replies.json").write_text(json.dumps(replies))
            (root / "ancestors.json").write_text(json.dumps([list(pair) for pair in ancestors]))
            output_file = root / "github_output"
            output_file.write_text("")
            curl = root / "curl"
            curl.write_text(
                f"#!{sys.executable}\n"
                "import json, pathlib, sys\n"
                "replies = json.loads(pathlib.Path(__file__).with_name('replies.json').read_text())\n"
                "url = sys.argv[-1]\n"
                "if url not in replies:\n"
                "    sys.stderr.write(f'unexpected URL: {url}\\n')\n"
                "    sys.exit(22)\n"
                "print(json.dumps(replies[url]))\n"
            )
            git = root / "git"
            git.write_text(
                f"#!{sys.executable}\n"
                "import json, pathlib, sys\n"
                "args = sys.argv[1:]\n"
                "if args == ['rev-parse', 'HEAD']:\n"
                f"    print({trigger_sha!r})\n"
                "    sys.exit(0)\n"
                "if len(args) == 4 and args[:2] == ['merge-base', '--is-ancestor']:\n"
                "    pairs = {tuple(p) for p in json.loads(pathlib.Path(__file__).with_name('ancestors.json').read_text())}\n"
                "    sys.exit(0 if (args[2], args[3]) in pairs else 1)\n"
                "sys.stderr.write(f'unexpected git args: {args}\\n')\n"
                "sys.exit(2)\n"
            )
            curl.chmod(0o755)
            git.chmod(0o755)
            env = dict(
                os.environ,
                PATH=str(root) + os.pathsep + os.environ["PATH"],
                GITHUB_API_TOKEN="synthetic-fixture",
                GITHUB_OUTPUT=str(output_file),
                TRIGGER_API_URL="https://api.github.com",
                TRIGGER_EVENT_NAME=event_name,
                TRIGGER_REF=trigger_ref,
                TRIGGER_REF_NAME=trigger_ref_name,
                TRIGGER_REF_TYPE=trigger_ref_type,
                TRIGGER_REF_CREATED=trigger_ref_created,
                TRIGGER_REPOSITORY=REPOSITORY,
                TRIGGER_SHA=trigger_sha,
                DISPATCH_REVIEWED_COMMIT=dispatch_commit,
            )
            result = subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True)
            result.github_output = output_file.read_text()
            return result

    def test_reviewed_main_and_aws_release_branches(self):
        for branch in ("main", "release/aws-core"):
            with self.subTest(branch=branch):
                result = self.run_gate(base=branch)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"reviewed_commit={SHA}\n", result.github_output)

    def test_dispatch_from_release_branch_with_ancestor_commit(self):
        for branch in ("release/aws-core", "main"):
            with self.subTest(branch=branch):
                result = self.run_gate(
                    base=branch,
                    state="closed",
                    merged_at="2026-12-16T17:18:22Z",
                    merge_commit_sha=RELEASE_HEAD,
                    trigger_ref=f"refs/heads/{branch}",
                    trigger_ref_name=branch,
                    trigger_sha=RELEASE_HEAD,
                    dispatch_commit=SHA,
                    ancestors=[(SHA, RELEASE_HEAD)],
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"reviewed_commit={SHA}\n", result.github_output)

    def test_dispatch_from_release_branch_with_squash_merged_pr(self):
        result = self.run_gate(
            base="release/aws-core",
            state="closed",
            merged_at="2026-12-16T17:30:12Z",
            merge_commit_sha=RELEASE_HEAD,
            trigger_ref="refs/heads/release/aws-core",
            trigger_ref_name="release/aws-core",
            trigger_sha=RELEASE_HEAD,
            dispatch_commit=SHA,
            ancestors=[(RELEASE_HEAD, RELEASE_HEAD)],
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"reviewed_commit={SHA}\n", result.github_output)

    def test_dispatch_from_release_branch_rejects_unmerged_pr(self):
        result = self.run_gate(
            base="release/aws-core",
            state="open",
            merged_at=None,
            trigger_ref="refs/heads/release/aws-core",
            trigger_ref_name="release/aws-core",
            trigger_sha=RELEASE_HEAD,
            dispatch_commit=SHA,
            ancestors=[],
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.github_output, "")

    def test_dispatch_from_release_branch_rejects_other_branch_or_unanchored_merge(self):
        # PR merged into main is not accepted when dispatching from release/aws-core unless an ancestor.
        other_branch = self.run_gate(
            base="main",
            state="closed",
            merged_at="2026-12-16T17:30:12Z",
            merge_commit_sha=RELEASE_HEAD,
            trigger_ref="refs/heads/release/aws-core",
            trigger_ref_name="release/aws-core",
            trigger_sha=RELEASE_HEAD,
            dispatch_commit=SHA,
            ancestors=[(RELEASE_HEAD, RELEASE_HEAD)],
        )
        self.assertNotEqual(other_branch.returncode, 0)

        # Squash merge whose merge_commit_sha is no longer an ancestor of TRIGGER_SHA is rejected.
        unanchored = self.run_gate(
            base="release/aws-core",
            state="closed",
            merged_at="2026-12-16T17:30:12Z",
            merge_commit_sha="d" * 40,
            trigger_ref="refs/heads/release/aws-core",
            trigger_ref_name="release/aws-core",
            trigger_sha=RELEASE_HEAD,
            dispatch_commit=SHA,
            ancestors=[],
        )
        self.assertNotEqual(unanchored.returncode, 0)

    def test_dispatch_from_release_branch_rejects_unsigned_and_wrong_repo(self):
        unsigned = self.run_gate(
            base="release/aws-core",
            verified=False,
            state="closed",
            merged_at="2026-12-16T17:18:22Z",
            merge_commit_sha=RELEASE_HEAD,
            trigger_ref="refs/heads/release/aws-core",
            trigger_ref_name="release/aws-core",
            trigger_sha=RELEASE_HEAD,
            dispatch_commit=SHA,
            ancestors=[(SHA, RELEASE_HEAD)],
        )
        self.assertNotEqual(unsigned.returncode, 0)

        wrong_head_repo = self.run_gate(
            base="release/aws-core",
            head_repo="fork/centaur",
            state="closed",
            merged_at="2026-12-16T17:18:22Z",
            merge_commit_sha=RELEASE_HEAD,
            trigger_ref="refs/heads/release/aws-core",
            trigger_ref_name="release/aws-core",
            trigger_sha=RELEASE_HEAD,
            dispatch_commit=SHA,
            ancestors=[(SHA, RELEASE_HEAD)],
        )
        self.assertNotEqual(wrong_head_repo.returncode, 0)

        wrong_base_repo = self.run_gate(
            base="release/aws-core",
            base_repo="other/centaur",
            state="closed",
            merged_at="2026-12-16T17:18:22Z",
            merge_commit_sha=RELEASE_HEAD,
            trigger_ref="refs/heads/release/aws-core",
            trigger_ref_name="release/aws-core",
            trigger_sha=RELEASE_HEAD,
            dispatch_commit=SHA,
            ancestors=[(SHA, RELEASE_HEAD)],
        )
        self.assertNotEqual(wrong_base_repo.returncode, 0)

    def test_dispatch_from_non_release_branch_rejects_mismatched_commit(self):
        result = self.run_gate(
            base="release/aws-core",
            state="closed",
            merged_at="2026-12-16T17:18:22Z",
            merge_commit_sha=RELEASE_HEAD,
            trigger_ref="refs/heads/candidate",
            trigger_ref_name="candidate",
            trigger_sha=RELEASE_HEAD,
            dispatch_commit=SHA,
            ancestors=[(SHA, RELEASE_HEAD)],
        )
        self.assertNotEqual(result.returncode, 0)

    def test_dispatch_rejects_invalid_reviewed_commit_format(self):
        result = self.run_gate(
            trigger_ref="refs/heads/release/aws-core",
            trigger_ref_name="release/aws-core",
            trigger_sha=RELEASE_HEAD,
            dispatch_commit="not-a-sha",
        )
        self.assertNotEqual(result.returncode, 0)

    def test_tag_push_trigger(self):
        now = int(time.time())
        tag_name = f"reviewed-images-publish-{SHA}-at-{now}"
        valid = self.run_gate(
            base="release/aws-core",
            event_name="push",
            trigger_ref=f"refs/tags/{tag_name}",
            trigger_ref_name=tag_name,
            trigger_ref_type="tag",
            trigger_ref_created="true",
            trigger_sha=SHA,
            dispatch_commit="",
        )
        self.assertEqual(valid.returncode, 0, valid.stderr)
        self.assertIn(f"reviewed_commit={SHA}\n", valid.github_output)

        stale_tag = f"reviewed-images-publish-{SHA}-at-{now - 1000}"
        stale = self.run_gate(
            base="release/aws-core",
            event_name="push",
            trigger_ref=f"refs/tags/{stale_tag}",
            trigger_ref_name=stale_tag,
            trigger_ref_type="tag",
            trigger_ref_created="true",
            trigger_sha=SHA,
            dispatch_commit="",
        )
        self.assertNotEqual(stale.returncode, 0)

        annotated = self.run_gate(
            base="release/aws-core",
            event_name="push",
            trigger_ref=f"refs/tags/{tag_name}",
            trigger_ref_name=tag_name,
            trigger_ref_type="tag",
            trigger_ref_created="true",
            trigger_sha=SHA,
            dispatch_commit="",
            tag_object_type="tag",
        )
        self.assertNotEqual(annotated.returncode, 0)

    def test_publication_contract(self):
        planner = importlib.import_module("plan-reviewed-images")
        rust = ("api-rs", "company-context", "proxy-sync", "codemode", "token-broker", "brain", "hand")
        others = ("slackbotv2", "linearbot", "discordbot", "githubbot", "teamsbot", "iron-proxy", "chart-renderer")
        recipes = {service: ("Dockerfile.rust", service) for service in rust}
        recipes.update({service: (f"services/{service}/Dockerfile", "") for service in others})
        recipes["agent"] = ("services/sandbox/Dockerfile", "sandbox")
        planned = planner.plan("", SHA)
        builds = planned["build"]["include"]
        self.assertCountEqual(builds, [
            dict(service=service, image=f"centaur-{service}", context=".", target=target,
                 dockerfile=dockerfile, platform=platform)
            for service, (dockerfile, target) in recipes.items()
            for platform in ("linux/amd64", "linux/arm64")])

        job_plan = planner.jobs(planned)
        self.assertCountEqual(job_plan["rust"], rust)
        self.assertTrue(job_plan["has_build"])
        self.assertTrue(job_plan["has_other"])
        self.assertCountEqual(
            job_plan["other"]["include"],
            [row for row in builds if row["dockerfile"] != "Dockerfile.rust"],
        )
        self.assertEqual(
            planner.jobs({"build": {"include": []}, "reuse": {"centaur-agent": {"digest": "d", "arm64": "a"}}}),
            {
                "build": {"include": []},
                "reuse": {"centaur-agent": {"digest": "d", "arm64": "a"}},
                "rust": [],
                "other": {"include": []},
                "has_build": False,
                "has_other": False,
            },
        )
        rust_only = planner.jobs({"build": {"include": [r for r in builds if r["service"] == "codemode"]}, "reuse": {}})
        self.assertEqual(rust_only["rust"], ["codemode"])
        self.assertTrue(rust_only["has_build"])
        self.assertFalse(rust_only["has_other"])
        self.assertEqual(rust_only["other"]["include"], [])

        bake = (SCRIPT.parents[1] / "docker-bake.publish-rust.hcl").read_text()
        bake_targets = json.loads(re.search(r"matrix += \{ service = (\[.*\]) \}", bake)[1])
        self.assertCountEqual(bake_targets, rust)

        workflow = (SCRIPT.parents[1] / "workflows/publish-images.yml").read_text()
        images = ["centaur-" + service for service in planner.SERVICES]
        image_loops = re.findall(r"for image in \\\n((?: +centaur-[\w-]+(?: \\|; do)\n)+)", workflow)
        self.assertEqual(len(image_loops), 2)
        for block in image_loops:
            self.assertCountEqual(re.findall(r"^ +(centaur-[\w-]+)(?: \\|; do)$", block, re.M), images)

        merge_block = workflow.split("\n  merge:\n", 1)[1].split("\n  release-descriptor:\n", 1)[0]
        descriptor_block = workflow.split("\n  release-descriptor:\n", 1)[1]
        self.assertNotIn("matrix:", merge_block)
        self.assertNotIn("docker/setup-buildx-action", merge_block)
        self.assertNotIn("docker/setup-buildx-action", descriptor_block)
        self.assertNotIn("blacksmith", workflow)
        self.assertNotIn("depot-", workflow)

        components = {service: "centaur-" + service for service in (*rust, "slackbotv2", "iron-proxy", "chart-renderer")}
        components["sandbox"] = "centaur-agent"
        self.assertCountEqual(re.findall(r"^ +(\S+)\t(centaur-[\w-]+)$", workflow, re.M), components.items())

    def test_missing_patch_reproduction_check_fails(self):
        self.assertNotEqual(self.run_gate(patch_check=False).returncode, 0)

    def test_unreviewed_base_branch_fails(self):
        self.assertNotEqual(self.run_gate(base="unreviewed").returncode, 0)

    def test_unsigned_head_fails(self):
        self.assertNotEqual(self.run_gate(verified=False).returncode, 0)

    def test_draft_fails(self):
        self.assertNotEqual(self.run_gate(draft=True).returncode, 0)

    def test_failed_checks_fail(self):
        self.assertNotEqual(self.run_gate(conclusion="failure").returncode, 0)

    def test_checks_on_different_commit_fail(self):
        self.assertNotEqual(self.run_gate(run_sha="b" * 40).returncode, 0)


if __name__ == "__main__":
    unittest.main()
