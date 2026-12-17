# Hand image

`services/hand` builds the Linux image that runs `centaur-hand`.
It includes Git and GitHub CLI, Python 3 with uv, openpyxl and Pillow, Node.js
with npm and pnpm, FFmpeg and Poppler. See [AGENTS.md](AGENTS.md) for usage.
The daemon serves nanocode's Codex workspace tools (`exec_command`,
`write_stdin`, `apply_patch`, `job_*`) over HTTP. Code Mode cells call them as
`tools.hand.<name>(...)`. The image has no harness, session state, repo cache,
or credentials of its own.

## HTTP API

| Route | Auth | Answer |
|---|---|---|
| `POST /tools/{name}` on `:7070` | `Authorization: Bearer <hand token>` | The tool's answer for its JSON input (at most 4 MiB): `{success, output}`, and for `exec_command` and `write_stdin` also `exit_code` once the command exits or a numeric `session_id` while it runs; `404` for an unknown tool, `400` for bad JSON |
| `GET /files?path=<path>` on `:7070` | `Authorization: Bearer <hand token>` | Streams a regular file from the workspace as `application/octet-stream` with `Content-Length`; `404` if missing, `403` on symlink escape, `400` for invalid path or non-regular file |
| `PUT /files?path=<path>` on `:7070` | `Authorization: Bearer <hand token>` | Streams an upload (at most 100 MiB) atomically into the workspace and returns `{path, bytes}`; `413` if oversized, `403` on symlink escape, `400` for invalid path or directory target |
| `GET /healthz` on `:7071` | none | `ok`, once the tool server is serving |

Process state (`exec_command` sessions polled by `write_stdin`) lives in the
daemon across calls and turns. Calls run concurrently; a client that
disconnects mid-call stops that call and the process it started.

## Environment

| Variable | Default | Meaning |
|---|---|---|
| `CENTAUR_HAND_LISTEN` | `0.0.0.0:7070` | Tool server address. |
| `CENTAUR_HAND_HEALTH_LISTEN` | `0.0.0.0:7071` | Readiness address. |
| `CENTAUR_HAND_TOKEN_FILE` | `/var/run/centaur-hand/token` | The per-hand bearer, read once and never logged. The daemon refuses to start without it. |
| `CENTAUR_HAND_WORKSPACE` | `/home/agent/workspace` | Where tools run. |

Everything else comes from the pod spec, `hands.extraEnv` included. When
`/etc/centaur-hand/ca.crt` is mounted, `/entrypoint.sh` points
`SSL_CERT_FILE` and the usual client variables at the image's roots plus that
certificate.

The image sets `NO_COLOR=1` and `PY_COLORS=0` so tool output carries no color
escapes. Git has no identity: set `GIT_AUTHOR_NAME`, `GIT_AUTHOR_EMAIL`,
`GIT_COMMITTER_NAME`, and `GIT_COMMITTER_EMAIL` in `hands.extraEnv` or a
derived image so the hand's commits are attributed the way you want.

## Access

A hand keeps the thread's principal for lease checks. Its proxy acknowledges
that identity with empty secrets, transforms and database routes. The proxy
receives no sandbox API token or SSH grants. Use authorized Code Mode
connectors for authenticated work. Keep credentials out of `hands.extraEnv`,
commands and files.

When enabling hands, set `sandbox.serviceAccountName` to an unprivileged
runner account distinct from the namespace default and the proxy account.
Check that the runner has no cloud grants. Both containers share it.

When the deployment configures a local repo cache (`repoCache.enabled` or
`sandbox.reposPath`), api-rs mounts it read-only at `/home/agent/github` only
on hands leased to principals with `repo_cache: all`. Principals with `public`
or `none` receive cache-less hands and never claim cache-mounted warm hands.

For edits, `git-branch owner/repo short-slug` prints the checkout path under
`$CENTAUR_HAND_WORKSPACE/branches`. When the repository is present in the
read-only repo cache, `git-branch` creates and refreshes the checkout offline
without GitHub credentials. Calling it again refreshes remote refs and keeps
the local branch and edits.

Installed tools grant no access to private repositories or publication. Use
authorized Code Mode connectors (such as `tools.github.create_verified_commit`
and `tools.github.create_pr`) to publish commits and pull requests.

## Extending the image

Deployments build their own hand image with the toolchains their repositories
need, and describe them in `~/AGENTS.md`, which the model reads after checkout.
For example, a deployment can add a compiler and describe it to the model.

```dockerfile
FROM centaur-hand:latest

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*
USER agent
RUN printf '%s\n' '' '- Use gcc and make for native builds.' >> /home/agent/AGENTS.md
```

Keep the full entrypoint, `["/usr/bin/tini", "--", "/entrypoint.sh"]`, and the
`agent` user at uid/gid 1001. Keep per-lease files and secrets out of the image.

## Running locally

```bash
just _build-hand
install -d -m 0700 /tmp/hand-token
printf 'dev-token\n' > /tmp/hand-token/token
docker run --rm -p 7070:7070 -p 7071:7071 \
  -v /tmp/hand-token/token:/var/run/centaur-hand/token:ro \
  centaur-hand:latest
curl -fsS -H 'Authorization: Bearer dev-token' \
  -d '{"cmd": "uname -a"}' http://127.0.0.1:7070/tools/exec_command
```
