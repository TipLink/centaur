from __future__ import annotations

import os
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path


SANDBOX_DIR = Path(__file__).parent
GIT_BRANCH = SANDBOX_DIR / "git-branch.sh"
COMMIT_MSG_HOOK = SANDBOX_DIR / "git-hooks" / "commit-msg"


class GitBranchTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tempdir.name)
        self.home = self.root / "home"
        self.source = self.home / "github" / "acme" / "centaur"
        self.source.mkdir(parents=True)
        self._git("init", "--initial-branch=main", str(self.source))
        self._git("-C", str(self.source), "config", "user.name", "Seed User")
        self._git("-C", str(self.source), "config", "user.email", "seed@example.com")
        (self.source / "README.md").write_text("seed\n")
        self._git("-C", str(self.source), "add", "README.md")
        self._git("-C", str(self.source), "commit", "-m", "chore: seed repository")

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def _git(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["git", *args],
            check=True,
            capture_output=True,
            text=True,
            env={**os.environ, "GIT_CONFIG_NOSYSTEM": "1"},
        )

    def _run_git_branch(self, extra_env: dict[str, str]) -> Path:
        result = subprocess.run(
            [str(GIT_BRANCH), "acme/centaur", "fix-attribution"],
            check=True,
            capture_output=True,
            text=True,
            env={
                **os.environ,
                "GIT_CONFIG_NOSYSTEM": "1",
                "HOME": str(self.home),
                **extra_env,
            },
        )
        return Path(result.stdout.strip())

    def test_uses_authenticated_github_identity(self) -> None:
        bin_dir = self.root / "bin"
        bin_dir.mkdir()
        gh = bin_dir / "gh"
        gh.write_text("#!/bin/sh\nprintf 'Perry Dime\\tsvc_ai@paradigm.xyz\\n'\n")
        gh.chmod(gh.stat().st_mode | stat.S_IXUSR)

        destination = self._run_git_branch(
            {
                "GITHUB_TOKEN": "placeholder",
                "PATH": f"{bin_dir}:{os.environ['PATH']}",
            }
        )

        self.assertEqual(
            self._git("-C", str(destination), "config", "user.name").stdout.strip(),
            "Perry Dime",
        )
        self.assertEqual(
            self._git("-C", str(destination), "config", "user.email").stdout.strip(),
            "svc_ai@paradigm.xyz",
        )
        (destination / "CHANGELOG.md").write_text("fixed\n")
        self._git("-C", str(destination), "add", "CHANGELOG.md")
        self._git("-C", str(destination), "commit", "-m", "fix: test attribution")
        commit = self._git(
            "-C",
            str(destination),
            "show",
            "-s",
            "--format=%an <%ae>%n%B",
            "HEAD",
        ).stdout
        self.assertTrue(commit.startswith("Perry Dime <svc_ai@paradigm.xyz>\n"))
        self.assertNotIn("Co-authored-by:", commit)

    def test_explicit_identity_does_not_require_github(self) -> None:
        destination = self._run_git_branch(
            {
                "CENTAUR_GIT_USER_NAME": "Release Bot",
                "CENTAUR_GIT_USER_EMAIL": "release@example.com",
                "GITHUB_TOKEN": "",
            }
        )

        self.assertEqual(
            self._git("-C", str(destination), "config", "user.name").stdout.strip(),
            "Release Bot",
        )
        self.assertEqual(
            self._git("-C", str(destination), "config", "user.email").stdout.strip(),
            "release@example.com",
        )

    def test_refreshes_identity_when_reusing_clone(self) -> None:
        destination = self._run_git_branch(
            {
                "CENTAUR_GIT_USER_NAME": "Old Bot",
                "CENTAUR_GIT_USER_EMAIL": "old@example.com",
                "GITHUB_TOKEN": "",
            }
        )
        reused = self._run_git_branch(
            {
                "CENTAUR_GIT_USER_NAME": "New Bot",
                "CENTAUR_GIT_USER_EMAIL": "new@example.com",
                "GITHUB_TOKEN": "",
            }
        )

        self.assertEqual(reused, destination)
        self.assertEqual(
            self._git("-C", str(destination), "config", "user.name").stdout.strip(),
            "New Bot",
        )
        self.assertEqual(
            self._git("-C", str(destination), "config", "user.email").stdout.strip(),
            "new@example.com",
        )

    def test_rejects_partial_explicit_identity(self) -> None:
        result = subprocess.run(
            [str(GIT_BRANCH), "acme/centaur", "fix-attribution"],
            check=False,
            capture_output=True,
            text=True,
            env={
                **os.environ,
                "GIT_CONFIG_NOSYSTEM": "1",
                "HOME": str(self.home),
                "CENTAUR_GIT_USER_NAME": "Release Bot",
                "CENTAUR_GIT_USER_EMAIL": "",
                "GITHUB_TOKEN": "",
            },
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must be set together", result.stderr)

    def _advance_upstream(self, default_branch: str = "main") -> str:
        upstream = self.root / "upstream"
        self._git("clone", str(self.source), str(upstream))
        self._git("-C", str(upstream), "config", "user.name", "Seed User")
        self._git("-C", str(upstream), "config", "user.email", "seed@example.com")
        self._git("-C", str(upstream), "branch", "-m", default_branch)
        (upstream / "README.md").write_text("latest upstream\n")
        self._git("-C", str(upstream), "commit", "-am", "chore: advance upstream")
        self._git("-C", str(self.source), "remote", "add", "origin", str(upstream))
        return self._git("-C", str(upstream), "rev-parse", "HEAD").stdout.strip()

    def test_starts_at_upstream_default_branch_not_pinned_cache(self) -> None:
        cached_head = self._git("-C", str(self.source), "rev-parse", "HEAD").stdout
        self._git("-C", str(self.source), "checkout", "--detach")
        upstream_head = self._advance_upstream("trunk")

        destination = self._run_git_branch({"GITHUB_TOKEN": ""})

        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "HEAD").stdout.strip(),
            upstream_head,
        )
        self.assertEqual(
            self._git("-C", str(self.source), "rev-parse", "HEAD").stdout,
            cached_head,
        )

    def test_moved_tag_does_not_block_fresh_branch(self) -> None:
        self._git("-C", str(self.source), "tag", "v1")
        upstream_head = self._advance_upstream()
        self._git("-C", str(self.root / "upstream"), "tag", "-f", "v1")

        destination = self._run_git_branch({"GITHUB_TOKEN": ""})

        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "HEAD").stdout.strip(),
            upstream_head,
        )

    def test_reuse_refreshes_refs_without_changing_work(self) -> None:
        destination = self._run_git_branch({"GITHUB_TOKEN": ""})
        original_head = self._git("-C", str(destination), "rev-parse", "HEAD").stdout
        original_branch = self._git(
            "-C", str(destination), "branch", "--show-current"
        ).stdout
        (destination / "README.md").write_text("unfinished work\n")
        (destination / "untracked.txt").write_text("keep me\n")
        upstream_head = self._advance_upstream()
        self._git(
            "-C", str(destination), "remote", "set-url", "origin", str(self.root / "upstream")
        )

        self.assertEqual(self._run_git_branch({"GITHUB_TOKEN": ""}), destination)

        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "origin/main").stdout.strip(),
            upstream_head,
        )
        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "HEAD").stdout, original_head
        )
        self.assertEqual(
            self._git("-C", str(destination), "branch", "--show-current").stdout,
            original_branch,
        )
        self.assertEqual((destination / "README.md").read_text(), "unfinished work\n")
        self.assertEqual((destination / "untracked.txt").read_text(), "keep me\n")

    def test_fetch_failure_does_not_report_a_stale_checkout_as_success(self) -> None:
        self._git(
            "-C", str(self.source), "remote", "add", "origin", str(self.root / "missing")
        )
        for _ in range(2):
            result = subprocess.run(
                [str(GIT_BRANCH), "acme/centaur", "fix-attribution"],
                check=False,
                capture_output=True,
                text=True,
                env={**os.environ, "HOME": str(self.home), "GITHUB_TOKEN": ""},
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertFalse((self.home / "branches" / "acme" / "centaur").exists())

        self._git("-C", str(self.source), "remote", "remove", "origin")
        upstream_head = self._advance_upstream()
        destination = self._run_git_branch({"GITHUB_TOKEN": ""})
        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "HEAD").stdout.strip(),
            upstream_head,
        )

    def test_clones_uncached_repo_from_github(self) -> None:
        upstream = self.root / "uncached"
        self.source.rename(upstream)
        upstream_head = self._git("-C", str(upstream), "rev-parse", "HEAD").stdout.strip()
        destination = self._run_git_branch(
            {
                "GITHUB_TOKEN": "",
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": f"url.{upstream}.insteadOf",
                "GIT_CONFIG_VALUE_0": "https://github.com/acme/centaur",
            }
        )

        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "HEAD").stdout.strip(),
            upstream_head,
        )
        self.assertEqual(
            self._git("-C", str(destination), "remote", "get-url", "origin").stdout.strip(),
            "https://github.com/acme/centaur",
        )
        self.assertEqual(list(destination.parent.glob(".git-branch.*")), [])

    def test_hand_keeps_a_rewritten_checkout_inside_the_file_workspace(self) -> None:
        workspace = self.home / "hand workspace"
        upstream = self.root / "upstream"
        self.source.rename(upstream)
        self._git("-C", str(upstream), "config", "uploadpack.allowFilter", "true")
        destination = self._run_git_branch(
            {
                "CENTAUR_HAND_WORKSPACE": str(workspace),
                "GITHUB_TOKEN": "",
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": f"url.{upstream.as_uri()}.insteadOf",
                "GIT_CONFIG_VALUE_0": "https://github.com/acme/centaur",
            }
        )

        self.assertEqual(destination, workspace / "branches/acme/centaur")
        self.assertEqual((destination / "README.md").read_text(), "seed\n")
        config = self._git(
            "-C", str(destination), "config", "--local", "--name-only", "--list"
        )
        self.assertNotIn("remote.origin.partialclonefilter", config.stdout.splitlines())

    def test_hand_checkout_does_not_query_the_proxy_for_a_user_identity(self) -> None:
        gh = self.root / "gh"
        gh.write_text('#!/bin/sh\ntouch "$HOME/user-lookup"\n')
        gh.chmod(gh.stat().st_mode | stat.S_IXUSR)
        options = {
            "CENTAUR_HAND_WORKSPACE": str(self.home / "workspace"),
            "GITHUB_TOKEN": "GITHUB_TOKEN",
            "PATH": f"{self.root}:{os.environ['PATH']}",
        }
        self._run_git_branch(options)
        self._run_git_branch(options)
        self.assertFalse((self.home / "user-lookup").exists())

    def test_hand_filters_direct_clones_without_contacting_github(self) -> None:
        self.source.rename(self.root / "uncached")
        trace = self.root / "trace"
        with self.assertRaises(subprocess.CalledProcessError):
            self._run_git_branch(
                {
                    "CENTAUR_HAND_WORKSPACE": str(self.home / "workspace"),
                    "GITHUB_TOKEN": "",
                    "GIT_ALLOW_PROTOCOL": "file",
                    "GIT_TRACE": str(trace),
                }
            )
        self.assertIn(
            "--filter=blob:none https://github.com/acme/centaur", trace.read_text()
        )

    def _set_readonly(self, root: Path, readonly: bool) -> None:
        for dirpath, dirnames, filenames in os.walk(root, topdown=not readonly):
            for name in filenames:
                path = Path(dirpath) / name
                if path.is_symlink():
                    continue
                mode = path.stat().st_mode
                path.chmod(mode & ~0o222 if readonly else mode | 0o200)
            p = Path(dirpath)
            mode = p.stat().st_mode
            p.chmod(mode & ~0o222 if readonly else mode | 0o200)

    def test_hand_checks_out_and_reuses_private_repo_offline_from_readonly_cache(self) -> None:
        upstream = self.root / "private-upstream"
        self._git("clone", str(self.source), str(upstream))
        self._git("-C", str(upstream), "config", "user.name", "Seed User")
        self._git("-C", str(upstream), "config", "user.email", "seed@example.com")

        cache_root = self.home / "github"
        cache_repo = cache_root / "private" / "TipLink" / "fin"
        cache_repo.parent.mkdir(parents=True)
        self._git("clone", "--quiet", str(upstream), str(cache_repo))
        self._git("-C", str(cache_repo), "remote", "set-head", "origin", "-a")
        self._git(
            "-C", str(cache_repo), "remote", "set-url", "origin", "https://github.com/TipLink/fin.git"
        )
        link = cache_root / "TipLink" / "fin"
        link.parent.mkdir(parents=True)
        link.symlink_to("../private/TipLink/fin")
        head_v1 = self._git("-C", str(cache_repo), "rev-parse", "HEAD").stdout.strip()

        self._set_readonly(cache_repo, True)
        self.addCleanup(self._set_readonly, cache_repo, False)

        workspace = self.home / "workspace"
        env = {
            **os.environ,
            "GIT_CONFIG_NOSYSTEM": "1",
            "HOME": str(self.home),
            "CENTAUR_HAND_WORKSPACE": str(workspace),
            "GITHUB_TOKEN": "",
            "GIT_ALLOW_PROTOCOL": "file",
        }
        result = subprocess.run(
            [str(GIT_BRANCH), "TipLink/fin", "offline-edit"],
            check=True,
            capture_output=True,
            text=True,
            env=env,
        )
        destination = Path(result.stdout.strip())
        self.assertEqual(destination, workspace / "branches/TipLink/fin")
        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "HEAD").stdout.strip(),
            head_v1,
        )
        self.assertEqual(
            self._git("-C", str(destination), "remote", "get-url", "origin").stdout.strip(),
            "https://github.com/TipLink/fin.git",
        )
        # Writable checkout despite read-only cache mount.
        (destination / "README.md").write_text("local hand edit\n")

        # Simulate repo-cache DaemonSet advancing the read-only cache on disk.
        (upstream / "README.md").write_text("v2 from upstream\n")
        self._git("-C", str(upstream), "commit", "-am", "chore: advance")
        head_v2 = self._git("-C", str(upstream), "rev-parse", "HEAD").stdout.strip()
        self._set_readonly(cache_repo, False)
        self._git("-C", str(cache_repo), "remote", "set-url", "origin", str(upstream))
        self._git("-C", str(cache_repo), "fetch", "--force", "--prune", "origin")
        self._git("-C", str(cache_repo), "checkout", "-q", "-B", "main", "origin/main")
        self._git(
            "-C", str(cache_repo), "remote", "set-url", "origin", "https://github.com/TipLink/fin.git"
        )
        self._set_readonly(cache_repo, True)

        # Reusing git-branch refreshes origin/main offline without touching edits.
        reused = subprocess.run(
            [str(GIT_BRANCH), "TipLink/fin", "offline-edit"],
            check=True,
            capture_output=True,
            text=True,
            env=env,
        )
        self.assertEqual(Path(reused.stdout.strip()), destination)
        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "origin/main").stdout.strip(),
            head_v2,
        )
        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "HEAD").stdout.strip(),
            head_v1,
        )
        self.assertEqual((destination / "README.md").read_text(), "local hand edit\n")

    def test_hand_checks_out_pinned_detached_repo_offline_from_readonly_cache(self) -> None:
        upstream = self.root / "overlay-upstream"
        self._git("clone", str(self.source), str(upstream))
        self._git("-C", str(upstream), "config", "user.name", "Seed User")
        self._git("-C", str(upstream), "config", "user.email", "seed@example.com")
        pinned_head = self._git("-C", str(upstream), "rev-parse", "HEAD").stdout.strip()

        cache_root = self.home / "github"
        cache_repo = cache_root / "private" / "TipLink" / "fineas-centaur-overlay"
        cache_repo.parent.mkdir(parents=True)
        self._git("clone", "--quiet", str(upstream), str(cache_repo))

        # Advance upstream past the pinned ref; sync cache and detach at pinned ref.
        (upstream / "README.md").write_text("latest main\n")
        self._git("-C", str(upstream), "commit", "-am", "chore: advance main")
        latest_main = self._git("-C", str(upstream), "rev-parse", "HEAD").stdout.strip()

        self._git("-C", str(cache_repo), "fetch", "--force", "--prune", "--tags", "origin")
        self._git("-C", str(cache_repo), "remote", "set-head", "origin", "-a")
        self._git("-C", str(cache_repo), "checkout", "-q", "-f", "--detach", pinned_head)
        self._git("-C", str(cache_repo), "branch", "-D", "main")
        self._git(
            "-C",
            str(cache_repo),
            "remote",
            "set-url",
            "origin",
            "https://github.com/TipLink/fineas-centaur-overlay.git",
        )
        # Also verify lookup under private/ even without a top-level symlink.
        self._set_readonly(cache_repo, True)
        self.addCleanup(self._set_readonly, cache_repo, False)

        workspace = self.home / "workspace"
        result = subprocess.run(
            [str(GIT_BRANCH), "TipLink/fineas-centaur-overlay", "overlay-fix"],
            check=True,
            capture_output=True,
            text=True,
            env={
                **os.environ,
                "GIT_CONFIG_NOSYSTEM": "1",
                "HOME": str(self.home),
                "CENTAUR_HAND_WORKSPACE": str(workspace),
                "GITHUB_TOKEN": "",
                "GIT_ALLOW_PROTOCOL": "file",
            },
        )
        destination = Path(result.stdout.strip())
        self.assertEqual(
            destination, workspace / "branches/TipLink/fineas-centaur-overlay"
        )
        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "HEAD").stdout.strip(),
            latest_main,
        )
        self.assertEqual((destination / "README.md").read_text(), "latest main\n")
        self.assertEqual(
            self._git("-C", str(destination), "remote", "get-url", "origin").stdout.strip(),
            "https://github.com/TipLink/fineas-centaur-overlay.git",
        )

    def test_reuses_clone_when_cache_is_missing(self) -> None:
        upstream_head = self._advance_upstream()
        destination = self.home / "branches" / "acme" / "centaur"
        destination.parent.mkdir(parents=True)
        self._git("clone", str(self.root / "upstream"), str(destination))
        self.source.rename(self.root / "removed-cache")
        (destination / "README.md").write_text("unfinished work\n")

        self.assertEqual(self._run_git_branch({"GITHUB_TOKEN": ""}), destination)
        self.assertEqual((destination / "README.md").read_text(), "unfinished work\n")
        self.assertEqual(
            self._git("-C", str(destination), "rev-parse", "HEAD").stdout.strip(),
            upstream_head,
        )

    def test_uncached_clone_failure_cleans_up_and_explains_access(self) -> None:
        self.source.rename(self.root / "removed-cache")
        result = subprocess.run(
            [str(GIT_BRANCH), "acme/centaur", "fix-attribution"],
            check=False,
            capture_output=True,
            text=True,
            env={
                **os.environ,
                "HOME": str(self.home),
                "GITHUB_TOKEN": "",
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": f"url.{self.root / 'missing'}.insteadOf",
                "GIT_CONFIG_VALUE_0": "https://github.com/acme/centaur",
            },
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertIn("check the org/repo name", result.stderr)
        self.assertIn("active GitHub credential can read it", result.stderr)
        parent = self.home / "branches" / "acme"
        self.assertFalse((parent / "centaur").exists())
        self.assertEqual(list(parent.glob(".git-branch.*")), [])


class CommitMessageHookTest(unittest.TestCase):
    def test_rejects_centaur_ai_coauthor(self) -> None:
        with tempfile.NamedTemporaryFile(mode="w") as message:
            message.write(
                "fix: remove generated attribution\n\n"
                "Co-authored-by: Centaur AI <ai@centaur.local>\n"
            )
            message.flush()

            result = subprocess.run(
                [str(COMMIT_MSG_HOOK), message.name],
                check=False,
                capture_output=True,
                text=True,
            )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("AI co-author attribution", result.stderr)


if __name__ == "__main__":
    unittest.main()
