#!/bin/bash
# git-branch — create a writable working copy of a GitHub repo.
#
# Usage:  git-branch <org/repo> <branch slug>
# Example: git-branch owner/centaur fix-flaky-slack-delivery
#
# Creates a writable branch under the hand workspace or ~/branches using a
# --shared clone from the read-only mount at ~/github/<org>/<repo> when cached,
# otherwise a clone from GitHub. Start at the upstream default branch.

set -euo pipefail

usage() {
    echo "Usage: git-branch <org/repo> <branch slug>" >&2
    echo "Example: git-branch owner/centaur fix-flaky-slack-delivery" >&2
}

if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
    usage
    exit 0
fi

if [ $# -ne 2 ]; then
    usage
    echo "Error: branch slug is required; choose a short descriptive kebab-case name." >&2
    exit 1
fi

REPO="$1"
SLUG="$2"
# File transfers can only see paths under the hand daemon's workspace.
DEST="${CENTAUR_HAND_WORKSPACE:-$HOME}/branches/$REPO"

resolve_cached_repo() {
    local candidate
    for candidate in \
        "$HOME/github/$REPO" \
        "$HOME/github/private/$REPO" \
        "$HOME/github/public/$REPO"
    do
        if [ -d "$candidate/.git" ] || git -C "$candidate" rev-parse --git-dir >/dev/null 2>&1; then
            printf '%s\n' "$candidate"
            return 0
        fi
    done
    return 1
}

sync_from_cache() {
    local src="$1"
    local repo_dir="$2"
    local cached_head remote_refs

    # Mirror the cache's remote-tracking branches (for example pinned repos in
    # detached HEAD whose latest upstream branches live under refs/remotes/origin/*),
    # or fall back to local branches when the cache checkout has no origin refs.
    remote_refs=$(git -C "$src" for-each-ref --format='%(refname)' refs/remotes/origin/ | grep -v '^refs/remotes/origin/HEAD$' || true)
    if [ -n "$remote_refs" ]; then
        git -C "$repo_dir" fetch --quiet --no-tags "$src" '+refs/remotes/origin/*:refs/remotes/origin/*'
    elif [ -n "$(git -C "$src" for-each-ref --count=1 --format='%(refname)' refs/heads/)" ]; then
        git -C "$repo_dir" fetch --quiet --no-tags "$src" '+refs/heads/*:refs/remotes/origin/*'
    fi

    cached_head=$(git -C "$src" symbolic-ref --quiet refs/remotes/origin/HEAD 2>/dev/null || true)
    if [ -n "$cached_head" ] && git -C "$repo_dir" rev-parse --verify --quiet "${cached_head}^{commit}" >/dev/null 2>&1; then
        git -C "$repo_dir" symbolic-ref refs/remotes/origin/HEAD "$cached_head"
    elif ! git -C "$repo_dir" rev-parse --verify --quiet 'refs/remotes/origin/HEAD^{commit}' >/dev/null 2>&1; then
        cached_head=$(git -C "$src" symbolic-ref --quiet --short HEAD 2>/dev/null || true)
        if [ -n "$cached_head" ] && git -C "$repo_dir" rev-parse --verify --quiet "refs/remotes/origin/${cached_head}^{commit}" >/dev/null 2>&1; then
            git -C "$repo_dir" symbolic-ref refs/remotes/origin/HEAD "refs/remotes/origin/$cached_head"
        elif git -C "$src" rev-parse --verify --quiet 'HEAD^{commit}' >/dev/null 2>&1; then
            git -C "$repo_dir" fetch --quiet --no-tags "$src" HEAD
            git -C "$repo_dir" update-ref refs/remotes/origin/HEAD FETCH_HEAD
        fi
    fi
}

# Match commit authorship to the account that will publish the PR so GitHub does
# not preserve a separate sandbox identity as a squash-merge co-author.
configure_git_identity() {
    local name="${CENTAUR_GIT_USER_NAME:-}"
    local email="${CENTAUR_GIT_USER_EMAIL:-}"
    local github_identity_query='[.name // .login,
        .email // ((.id | tostring) + "+" + .login + "@users.noreply.github.com")
    ] | @tsv'

    if [ -n "$name" ] || [ -n "$email" ]; then
        if [ -z "$name" ] || [ -z "$email" ]; then
            echo "Error: CENTAUR_GIT_USER_NAME and CENTAUR_GIT_USER_EMAIL" \
                "must be set together" >&2
            return 1
        fi
    elif [[ -n "${CENTAUR_HAND_WORKSPACE:-}" ]]; then
        # Hands are shared. GitHub chooses the author for verified commits.
        return 0
    elif [[ -n "${GITHUB_TOKEN:-}" ]] && command -v gh >/dev/null 2>&1; then
        local identity
        identity="$({
            GH_PROMPT_DISABLED=1 gh api user --jq "$github_identity_query"
        } 2>/dev/null || true)"
        IFS=$'\t' read -r name email <<< "$identity"
    fi

    if [ -n "$name" ] && [ -n "$email" ]; then
        git -C "$DEST" config user.name "$name"
        git -C "$DEST" config user.email "$email"
    elif ! git -C "$DEST" var GIT_AUTHOR_IDENT >/dev/null 2>&1; then
        echo "Warning: no Git author identity is configured; set" \
            "CENTAUR_GIT_USER_NAME and CENTAUR_GIT_USER_EMAIL before committing" >&2
    fi
}

if [[ ! "$SLUG" =~ ^[a-z0-9][a-z0-9-]*[a-z0-9]$|^[a-z0-9]$ ]]; then
    usage
    echo "Error: branch slug must be lowercase kebab-case using only a-z, 0-9, and hyphens." >&2
    exit 1
fi

if [ -d "$DEST/.git" ]; then
    echo "$DEST already exists — reusing" >&2
    # Refresh remote refs without moving the user's branch or working files.
    if [[ -n "${CENTAUR_HAND_WORKSPACE:-}" ]] && SRC=$(resolve_cached_repo); then
        sync_from_cache "$SRC" "$DEST"
    else
        git -C "$DEST" fetch --quiet --no-tags origin
    fi
    configure_git_identity
    echo "$DEST"
    exit 0
fi

mkdir -p "$(dirname "$DEST")"

CLONE_DIR=$(mktemp -d "$(dirname "$DEST")/.git-branch.XXXXXX")
trap 'rm -rf -- "$CLONE_DIR"' EXIT

if SRC=$(resolve_cached_repo); then
    if ! git clone --quiet --shared "$SRC" "$CLONE_DIR"; then
        echo "shared clone failed; retrying with regular clone" >&2
        rm -rf -- "$CLONE_DIR"
        git clone --quiet "$SRC" "$CLONE_DIR"
    fi

    # --shared clones set origin to the local path; fix it to the upstream URL
    # so that remote references identify the real GitHub repository.
    UPSTREAM_URL=$(git -C "$SRC" config --get remote.origin.url 2>/dev/null || echo "")
    if [ -n "$UPSTREAM_URL" ]; then
        git -C "$CLONE_DIR" remote set-url origin "$UPSTREAM_URL"
    fi

    if [[ -n "${CENTAUR_HAND_WORKSPACE:-}" ]]; then
        # Hands are credential-free; sync refs offline from the read-only cache.
        sync_from_cache "$SRC" "$CLONE_DIR"
    else
        # A cached ref can be pinned or stale. A direct clone already resolved
        # origin/HEAD and downloaded the current refs.
        git -C "$CLONE_DIR" fetch --quiet --no-tags origin
        git -C "$CLONE_DIR" remote set-head origin --auto >/dev/null
    fi
else
    echo "$REPO is not in the local repo cache; cloning from GitHub" >&2
    origin="https://github.com/$REPO"
    options=(--quiet)
    # GitHub serves complete history and can defer old blobs. A rewritten
    # origin may be a local or shallow mirror without that guarantee.
    if [[ -n "${CENTAUR_HAND_WORKSPACE:-}" && "$(git ls-remote --get-url "$origin")" == "$origin" ]]; then
        options+=(--filter=blob:none)
    fi
    if ! GIT_TERMINAL_PROMPT=0 git clone "${options[@]}" "$origin" "$CLONE_DIR"; then
        if [[ -n "${CENTAUR_HAND_WORKSPACE:-}" ]]; then
            echo "Error: could not clone $REPO from GitHub — check the org/repo name; private repositories require the read-only local repo cache" >&2
        else
            echo "Error: could not clone $REPO from GitHub — check the org/repo name and that the active GitHub credential can read it" >&2
        fi
        exit 1
    fi
fi

BRANCH="centaur/$SLUG-$(date +%s)"
git -C "$CLONE_DIR" checkout -q -b "$BRANCH" refs/remotes/origin/HEAD
mv "$CLONE_DIR" "$DEST"

configure_git_identity

echo "$DEST"
