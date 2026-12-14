#!/usr/bin/env python3
"""Publish staged changes or a resolved merge as a GitHub-verified commit."""

from __future__ import annotations

import argparse
import base64
import json
import pathlib
import re
import subprocess
import sys
import urllib.parse
from typing import Any

MUTATION = """
mutation($input: UpdateRefsInput!) {
  updateRefs(input: $input) { clientMutationId }
}
"""
ZERO_OID = "0" * 40
EMPTY_TREE = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
REMOTE_RE = re.compile(
    r"^(?:https?://github\.com/|ssh://git@github\.com/|git@github\.com:)"
    r"(?P<repo>[\w.-]+/[\w.-]+?)(?:\.git)?/?$"
)


class VerifiedCommitError(RuntimeError):
    pass


def command(
    args: list[str], *, cwd: pathlib.Path | None = None, stdin: bytes | None = None
) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        args,
        cwd=cwd,
        input=stdin,
        capture_output=True,
        check=False,
    )


def output(result: subprocess.CompletedProcess[bytes], action: str) -> bytes:
    if result.returncode:
        detail = (result.stderr or result.stdout).decode(errors="replace").strip()
        raise VerifiedCommitError(f"{action}: {detail or 'command failed'}")
    return result.stdout


def git(root: pathlib.Path, *args: str) -> bytes:
    return output(command(["git", *args], cwd=root), f"git {' '.join(args)}")


def gh_api(
    endpoint: str,
    *,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    allow_not_found: bool = False,
) -> dict[str, Any] | None:
    args = ["gh", "api"]
    if method != "GET":
        args += ["--method", method]
    args.append(endpoint)
    body = None
    if payload is not None:
        args += ["--input", "-"]
        body = json.dumps(payload, separators=(",", ":")).encode()
    result = command(args, stdin=body)
    error = result.stderr.decode(errors="replace")
    if allow_not_found and result.returncode and "HTTP 404" in error:
        return None
    raw = output(result, f"GitHub {method} {endpoint}")
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise VerifiedCommitError("GitHub API returned invalid JSON") from exc
    if not isinstance(value, dict):
        raise VerifiedCommitError("GitHub API returned an unexpected value")
    return value


def repository_from_remote(remote_url: str) -> str:
    match = REMOTE_RE.fullmatch(remote_url.strip())
    if not match:
        raise VerifiedCommitError("cannot derive GitHub owner/repository from remote")
    return match.group("repo")


def git_state_path(root: pathlib.Path, name: str) -> pathlib.Path:
    return root / git(root, "rev-parse", "--git-path", name).decode().strip()


def commit_parents(root: pathlib.Path, head: str) -> list[str]:
    for state in (
        "rebase-merge",
        "rebase-apply",
        "sequencer",
        "CHERRY_PICK_HEAD",
        "REVERT_HEAD",
    ):
        if git_state_path(root, state).exists():
            raise VerifiedCommitError(
                "finish or abort the in-progress rebase/cherry-pick/revert first; "
                "this command publishes staged changes and resolved merges"
            )
    merge_head = git_state_path(root, "MERGE_HEAD")
    parents = [head]
    if merge_head.exists():
        parents.extend(merge_head.read_text().splitlines())
    if any(not re.fullmatch(r"[0-9a-f]{40}", parent) for parent in parents):
        raise VerifiedCommitError("invalid Git commit parent")
    return parents


def staged_tree(root: pathlib.Path, parents: list[str]) -> str:
    if git(root, "ls-files", "--unmerged", "-z"):
        raise VerifiedCommitError(
            "the Git index contains merge conflicts; resolve and stage them first"
        )
    tree = git(root, "write-tree").decode().strip()
    if (
        len(parents) == 1
        and tree == git(root, "rev-parse", f"{parents[0]}^{{tree}}").decode().strip()
    ):
        raise VerifiedCommitError("there are no staged changes to publish")
    return tree


def tree_entries(root: pathlib.Path, oid: str | None) -> list[dict[str, str]]:
    if oid is None:
        return []
    entries = []
    for record in git(root, "ls-tree", "-z", oid).split(b"\0"):
        if not record:
            continue
        metadata, path = record.split(b"\t", 1)
        mode, kind, sha = metadata.decode("ascii").split()
        try:
            name = path.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise VerifiedCommitError(
                "GitHub publishing requires UTF-8 file names"
            ) from exc
        entries.append({"path": name, "mode": mode, "type": kind, "sha": sha})
    return entries


def upload_tree(
    root: pathlib.Path, repository: str, oid: str, base_oid: str | None
) -> None:
    """Upload changed objects, reusing unchanged subtrees from the remote parent."""
    # GitHub accepts the canonical empty tree on commits but rejects tree=[].
    if oid in (base_oid, EMPTY_TREE):
        return
    entries = tree_entries(root, oid)
    previous = {entry["path"]: entry for entry in tree_entries(root, base_oid)}
    for entry in entries:
        old = previous.get(entry["path"], {})
        if entry["sha"] == old.get("sha"):
            continue
        if entry["type"] == "tree":
            old_tree = old.get("sha") if old.get("type") == "tree" else None
            upload_tree(root, repository, entry["sha"], old_tree)
        elif entry["type"] == "blob":
            contents = git(root, "cat-file", "blob", entry["sha"])
            try:
                text = contents.decode("utf-8")
            except UnicodeDecodeError:
                pass
            else:
                # Batch text files in the tree request. Binary files use blobs.
                del entry["sha"]
                entry["content"] = text
                continue
            response = gh_api(
                f"repos/{repository}/git/blobs",
                method="POST",
                payload={
                    "encoding": "base64",
                    "content": base64.b64encode(contents).decode("ascii"),
                },
            )
            if response is None or response.get("sha") != entry["sha"]:
                raise VerifiedCommitError(
                    f"GitHub blob differs from the staged object: {entry['path']}"
                )
    # Full immediate entries preserve deleted directories and file/directory swaps.
    response = gh_api(
        f"repos/{repository}/git/trees", method="POST", payload={"tree": entries}
    )
    if response is None or response.get("sha") != oid:
        raise VerifiedCommitError(f"GitHub tree differs from the staged Git tree {oid}")


def branch_head(repository: str, branch: str) -> str | None:
    encoded = urllib.parse.quote(branch, safe="/")
    response = gh_api(
        f"repos/{repository}/git/ref/heads/{encoded}", allow_not_found=True
    )
    if response is None:
        return None
    oid = response.get("object", {}).get("sha")
    if not isinstance(oid, str):
        raise VerifiedCommitError("GitHub branch response has no commit SHA")
    return oid


def verify_commit(
    repository: str, oid: str, expected_tree: str, parents: list[str]
) -> dict[str, Any]:
    response = gh_api(f"repos/{repository}/git/commits/{oid}")
    if response is None:
        raise VerifiedCommitError("GitHub returned no commit")
    verification = response.get("verification", {})
    if verification.get("verified") is not True:
        raise VerifiedCommitError(
            f"GitHub did not verify commit {oid}: {verification.get('reason', 'unknown')}"
        )
    if response.get("tree", {}).get("sha") != expected_tree:
        raise VerifiedCommitError(
            f"GitHub commit {oid} does not match the staged Git tree {expected_tree}"
        )
    if [parent.get("sha") for parent in response.get("parents", [])] != parents:
        raise VerifiedCommitError(f"GitHub commit {oid} has unexpected parents")
    return {"verified": True, "verification_reason": verification.get("reason")}


def update_branch(
    repository: str, repository_id: str, branch: str, before: str, oid: str
) -> None:
    try:
        response = gh_api(
            "graphql",
            method="POST",
            payload={
                "query": MUTATION,
                "variables": {
                    "input": {
                        "repositoryId": repository_id,
                        "refUpdates": [
                            {
                                "name": f"refs/heads/{branch}",
                                "beforeOid": before,
                                "afterOid": oid,
                                "force": False,
                            }
                        ],
                    }
                },
            },
        )
        if (
            response is None
            or response.get("errors")
            or not isinstance((response.get("data") or {}).get("updateRefs"), dict)
        ):
            raise VerifiedCommitError(f"GitHub rejected the branch update: {response}")
    except VerifiedCommitError as exc:
        # A lost response may follow a successful update. Confirm before retrying.
        try:
            actual = branch_head(repository, branch)
        except VerifiedCommitError:
            actual = "unknown"
        if actual != oid:
            raise VerifiedCommitError(
                f"could not confirm publication of verified commit {oid}; remote head is {actual}. "
                f"Inspect the branch history before retrying. {exc}"
            ) from exc


def sync_local_branch(
    root: pathlib.Path,
    remote: str,
    branch: str,
    expected_head: str,
    oid: str,
    parents: list[str],
) -> tuple[bool, str | None]:
    """Return sync success and any error or recovery guidance."""
    result = command(["git", "fetch", remote, branch], cwd=root)
    if result.returncode:
        return False, result.stderr.decode(errors="replace").strip()
    if (
        git(root, "branch", "--show-current").decode().strip() != branch
        or git(root, "rev-parse", "HEAD").decode().strip() != expected_head
        or commit_parents(root, expected_head) != parents
    ):
        return (
            False,
            "local Git state changed during publication; inspect it before syncing",
        )
    # The index already contains the published snapshot. Moving only the ref also
    # preserves any edits staged or left unstaged while the API calls were running.
    result = command(
        ["git", "update-ref", f"refs/heads/{branch}", oid, expected_head], cwd=root
    )
    if result.returncode:
        return False, result.stderr.decode(errors="replace").strip()
    if len(parents) > 1:
        autostash_path = git_state_path(root, "MERGE_AUTOSTASH")
        autostash = (
            autostash_path.read_text().strip() if autostash_path.exists() else None
        )
        result = command(["git", "merge", "--quit"], cwd=root)
        if result.returncode:
            return False, result.stderr.decode(errors="replace").strip()
        if autostash:
            return (
                True,
                (
                    f"Pre-merge edits were saved in the stash as {autostash}. "
                    f"Inspect the working tree, then run git stash apply {autostash} to restore them."
                ),
            )
    return True, None


def publish_verified_commit(
    root: pathlib.Path,
    *,
    repository: str,
    branch: str,
    remote: str,
    message: str,
    body: str,
) -> dict[str, Any]:
    expected_head = git(root, "rev-parse", "HEAD").decode().strip()
    parents = commit_parents(root, expected_head)
    tree = staged_tree(root, parents)
    before = branch_head(repository, branch)
    if before is not None and before != expected_head:
        raise VerifiedCommitError(
            f"remote branch head changed: expected {expected_head}, found {before}"
        )
    repo = gh_api(f"repos/{repository}")
    if repo is None or not isinstance(repo.get("node_id"), str):
        raise VerifiedCommitError("GitHub repository response has no node ID")
    for parent in parents:
        if (
            gh_api(f"repos/{repository}/git/commits/{parent}", allow_not_found=True)
            is None
        ):
            raise VerifiedCommitError(
                f"cannot publish local-only history: parent {parent} is absent from GitHub"
            )
    base_tree = git(root, "rev-parse", f"{expected_head}^{{tree}}").decode().strip()
    upload_tree(root, repository, tree, base_tree)
    # GitHub App signing requires GitHub to choose the author and committer.
    created = gh_api(
        f"repos/{repository}/git/commits",
        method="POST",
        payload={
            "message": message + (f"\n\n{body}" if body else ""),
            "tree": tree,
            "parents": parents,
        },
    )
    if created is None or not isinstance(created.get("sha"), str):
        raise VerifiedCommitError("GitHub commit response has no commit SHA")
    oid = created["sha"]
    verification = verify_commit(repository, oid, tree, parents)
    update_branch(repository, repo["node_id"], branch, before or ZERO_OID, oid)
    try:
        synced, sync_detail = sync_local_branch(
            root, remote, branch, expected_head, oid, parents
        )
    except VerifiedCommitError as exc:
        synced, sync_detail = False, str(exc)
    return {
        "repository": repository,
        "branch": branch,
        "oid": oid,
        "url": f"https://github.com/{repository}/commit/{oid}",
        "tree_oid": tree,
        "parents": parents,
        "published": True,
        **verification,
        "local_synced": synced,
        "local_sync_error": None if synced else sync_detail,
        "local_sync_warning": sync_detail if synced else None,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=(
            "For a merge, run git merge --no-commit --no-ff, resolve conflicts and stage the result. "
            "The command preserves MERGE_HEAD parents and existing history. "
            "It publishes one verified commit with a guarded fast-forward branch update. "
            "Author-preserving rebases require a separately configured signing identity."
        ),
    )
    parser.add_argument("-m", "--message", required=True)
    parser.add_argument("--body", default="")
    parser.add_argument("--repository")
    parser.add_argument("--remote", default="origin")
    parser.add_argument("--repo-root", default=".")
    args = parser.parse_args()
    try:
        root = pathlib.Path(
            git(pathlib.Path(args.repo_root).resolve(), "rev-parse", "--show-toplevel")
            .decode()
            .strip()
        )
        branch = git(root, "branch", "--show-current").decode().strip()
        if not branch:
            raise VerifiedCommitError("detached HEAD is not supported")
        repository = args.repository or repository_from_remote(
            git(root, "remote", "get-url", args.remote).decode()
        )
        result = publish_verified_commit(
            root,
            repository=repository,
            branch=branch,
            remote=args.remote,
            message=args.message,
            body=args.body,
        )
    except VerifiedCommitError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}), file=sys.stderr)
        return 1
    print(json.dumps({"ok": True, **result}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
