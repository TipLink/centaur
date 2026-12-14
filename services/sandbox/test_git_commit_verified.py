"""Exercise the staged snapshot and branch update without network access."""

import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import git_commit_verified as helper


class VerifiedCommitTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.git("init", "-q", "-b", "topic")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.com")
        self.git("commit", "-qm", "base", "--allow-empty")
        self.parent = self.git("rev-parse", "HEAD")
        (self.root / "file").write_text("staged\n")
        self.git("add", "file")
        self.tree = self.git("write-tree")
        (self.root / "file").write_text("unstaged\n")
        self.oid = "a" * 40
        self.commit = {
            "sha": self.oid,
            "verification": {"verified": True},
            "tree": {"sha": self.tree},
            "parents": [{"sha": self.parent}],
        }
        self.remote = self.parent
        self.updates = []

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True).strip()

    def api(self, endpoint, *, method="GET", payload=None, allow_not_found=False):
        if endpoint == "repos/example/project/git/ref/heads/topic":
            return {"object": {"sha": self.remote}} if self.remote else None
        if endpoint == "repos/example/project":
            return {"node_id": "project"}
        if endpoint == f"repos/example/project/git/commits/{self.parent}":
            return {"sha": self.parent}
        if endpoint == "repos/example/project/git/trees":
            self.assertEqual(payload["tree"][0]["content"], "staged\n")
            return {"sha": self.tree}
        if endpoint == "repos/example/project/git/commits":
            self.assertEqual(
                payload,
                {"message": "edit", "tree": self.tree, "parents": [self.parent]},
            )
            return {"sha": self.oid}
        if endpoint == f"repos/example/project/git/commits/{self.oid}":
            return self.commit
        if endpoint == "graphql":
            self.updates.extend(payload["variables"]["input"]["refUpdates"])
            return {"data": {"updateRefs": {}}}
        self.fail(f"unexpected GitHub request: {method} {endpoint}")

    def publish(self):
        with (
            patch.object(helper, "gh_api", self.api),
            patch.object(helper, "sync_local_branch", return_value=(True, None)),
        ):
            return helper.publish_verified_commit(
                self.root,
                repository="example/project",
                branch="topic",
                remote="origin",
                message="edit",
                body="",
            )

    def test_staged_tree_and_guarded_update(self):
        for before in (self.parent, None):
            with self.subTest(before=before):
                self.remote = before
                self.updates.clear()
                self.assertTrue(self.publish()["verified"])
                self.assertEqual(
                    self.updates,
                    [
                        {
                            "name": "refs/heads/topic",
                            "beforeOid": before or "0" * 40,
                            "afterOid": self.oid,
                            "force": False,
                        }
                    ],
                )

    def test_no_branch_update_on_mismatched_receipt(self):
        for field, value in [
            ("verification", {"verified": False}),
            ("tree", {"sha": helper.EMPTY_TREE}),
            ("parents", []),
        ]:
            with self.subTest(field=field), patch.dict(self.commit, {field: value}):
                with self.assertRaises(helper.VerifiedCommitError):
                    self.publish()
                self.assertEqual(self.updates, [])

    def test_stale_head_stops_before_upload(self):
        self.remote = "b" * 40
        with patch.object(helper, "upload_tree") as upload:
            with self.assertRaisesRegex(helper.VerifiedCommitError, "head changed"):
                self.publish()
            upload.assert_not_called()
            self.assertEqual(self.updates, [])
