# Brain

`centaur-brain` runs agent turns for the `nanocode` harness outside any
sandbox. Each Centaur thread is a nanocode session with a durable turn inbox
over its own session log, so the brain owns turn queueing, steering,
cancellation, crash recovery, and the transcript. api-rs stays the front door:
it authorizes the caller, then submits turns, interrupts, and proxies the
event stream. It writes no execution rows or session events for these turns.
The service is off by default (`brain.enabled`); enabling it also runs the Code
Mode executor (`codemode.executor`), which it requires.

## HTTP

The service listens on `0.0.0.0:8790`:

```bash
centaur-brain serve --listen 0.0.0.0:8790
```

Thread keys are percent-encoded path segments. Every `/v1/threads/*` route
requires `Authorization: Bearer <token>`, a short-lived Ed25519 JWT minted by
api-rs (`iss = "centaur-api"`, `aud = "centaur-brain"`, bound to `thread_key`)
and verified with `CENTAUR_CODEMODE_TOKEN_PUBLIC_KEY`. Its audience is distinct
from Code Mode turn tokens (`aud = "centaur-codemode"`), so neither kind of
token can be accepted as the other. `/healthz` is unauthenticated for probes.

| Route | Purpose |
|-------|---------|
| `GET /healthz` | Readiness and liveness. |
| `POST /v1/threads/{thread_key}/turns` | Submit a turn: `{"request_id", "input_line", "steer", "tool_token", "hands_token", "system_prompt"}`. Idempotent by `request_id`; a different input under the same id is a 409. `steer: true` folds the turn into the running one when there is one. The tokens and `system_prompt` are optional; see [Code Mode](#code-mode), [Hands](#hands), and [System prompt](#system-prompt). |
| `GET /v1/threads/{thread_key}` | The thread's unfinished turns: `{"running", "queued"}`. |
| `POST /v1/threads/{thread_key}/interrupt` | Cancel the running turn. |
| `GET /v1/threads/{thread_key}/events?after_event_id=N[&execution_id=R]` | The thread's session event stream, in the same SSE format as api-rs `/api/session/{key}/events`. |

`input_line` is one blocks-protocol user line, as api-rs would write it to a
harness. The request id is the execution id clients see. A thread gets a fresh
UUIDv7 nanocode session id the first time it appears, recorded in
`nanocode.thread_sessions` (in memory without a database).

## Event stream

Events are projected from the session log on every read, so any cursor can be
replayed and the stream survives restarts. Each turn yields
`session.execution_started`, `session.output.line` events carrying Codex
app-server notifications (translated from nanocode events by harness-server's
turn normalizer), `session.first_token`, and exactly one of
`session.execution_completed` (with `result_text`), `session.execution_failed`,
or `session.execution_cancelled`. Event ids are `seq * 64 + k` for log seq
`seq`: they increase monotonically per thread and are stable across replay.
With `execution_id`, the stream carries only that turn and ends after its
terminal event.

The brain commits the log before it publishes events, so a client never sees an
event that a crash could take back. After a crash, nanocode resumes an
interrupted turn from its last commit point, up to three times.

## System prompt

Each thread's model sees nanocode's own system prompt for its provider, then
the brain's instructions: OpenAI models get them as additional developer
instructions, Anthropic models as project instructions. The brain's
instructions are, separated by horizontal rules:

1. the base prompt, `crates/centaur-brain/src/prompts/base.md`;
2. the Code Mode tool instructions;
3. the hand tool instructions, when hands are on;
4. the deployment's custom system prompt, when it is not empty.

The custom prompt is edited on the Console's System Settings page. api-rs reads
it for every `nanocode` turn and sends it as `system_prompt`, absent when none
is set or it cannot be read (the turn then runs without it). When the turn may
call `centaur_skills`, api-rs puts a `[Console skills]` section first: the name
and description of each Console skill marked `listed_in_prompt` that the turn's
principal may read.

A thread's first turn pins the prompt it brings, empty for none, in
`nanocode.thread_sessions.system_prompt`, and the thread keeps that prompt for
life: nanocode fixes a session's instructions when it opens the session, so a
Console edit applies to new threads. A restart reopens a thread with its pinned
prompt.

Only a submitted turn sets a thread up. The brain checks the input line before
it pins anything, so a rejected request leaves no trace, and the turn creates
the nanocode session with its own model. Status, event, and interrupt requests
never create a session: for a thread without one they answer empty, and an
event stream waiting on such a thread looks again as soon as a thread opens.

## Code Mode

Code Mode is required: the brain refuses to start without
`CENTAUR_CODEMODE_EXECUTOR_URL` and `CENTAUR_CODEMODE_TOKEN_PUBLIC_KEY`, since
its turns have no other tools. Every thread gets three native nanocode tools,
defined by `centaur_codemode_protocol::tools`:
`centaur_catalog_search` and `centaur_catalog_load` call the executor's catalog
(`/v1/search`, `/v1/load`), and `centaur_execute` runs a cell on it (`/v1/exec`,
with the model's tool call id as `cell_id`). The Code Mode instructions join the
thread's instructions (see [System prompt](#system-prompt)).

api-rs sends a turn token as `tool_token` with each turn it submits. The brain
verifies it (signature, issuer, audience, expiry) and that its `thread_key` is
the thread's. A token that fails is logged and dropped: the turn still runs,
only without Code Mode, so a key mismatch never fails every turn.

SessionLog stores turn metadata across restarts and retains it after completion.
Keep it private. A call can use only the running turn's unexpired token. A
queued request cannot change that access. A duplicate request keeps its
original metadata. A steer uses the running turn's token.

Each tool call sends the turn's token as `Authorization: Bearer` and
nothing else, directly rather than through any egress proxy. The executor
verifies it, runs the cell or catalog call in-process, and presents the same
token to the tenant's iron-proxy for connector upstream credentials, so the
brain never holds a credential of its own. A turn that never received a
token, or whose token has expired, gets an error result instead of a call.
Search and load time out after 20 s, cells after 12 minutes, and answers are
capped at 24 MiB. A `503` from the executor tells the model to retry; a `401`
means the turn's access was refused or has expired, and reads as such.

Nanocode checkpoints tool calls. If a process dies during a cell, the resumed
turn reports an unknown outcome unless a result was committed. Check the
destination before repeating any action. Tool calls appear on
the event stream as Codex `mcpToolCall` items (server `centaur`) with their
arguments and result text or error.

## Hands

With `CENTAUR_HANDS_URL` (api-rs's base URL) set, every thread also gets the
direct tool `centaur_hand_checkout`. It leases the thread's hand, a
Linux machine from api-rs's warm pool bound once to the thread's principal
(see `services/hand`), and Code Mode cells then call its tools as
`tools.hand.<name>(...)`.

api-rs sends a `hands_token` next to `tool_token` with each turn: a token for
the `centaur-hands` audience that names the thread and its principal, so the
Code Mode token cannot lease a hand. The brain verifies it like the Code Mode
token, drops one that fails or names another thread, and keeps it in the
turn's metadata. Steers get none; they use the running turn's.

- Checkout calls `POST /api/hands/leases`, which returns the thread's live hand
  or a fresh one, and keeps the lease in memory. After a restart the model
  checks out again and gets the same hand.
- `centaur_execute` sends `hand: {url, token}` to the executor only when the
  thread has a lease and the running turn has a live hands token for its
  principal. That use extends the lease (`POST /api/hands/leases/{id}/touch`)
  at most once a minute; a `404` forgets it.
- Checkout is an external effect, like a cell. Checking out again is always
  safe.

## Migrations

The brain owns its schema, separately from api-rs. `centaur-brain migrate`
applies `crates/centaur-brain/migrations` (the `nanocode` schema and the
`centaur_brain` role, created NOLOGIN) using `DATABASE_URL`, a role that may
create schemas and roles. It records them in its own
`centaur_brain_migrations._sqlx_migrations` table, apart from api-rs's tracking
table and out of the brain role's reach. Given `BRAIN_DATABASE_URL` too, it then
sets the role's login password from that DSN, which must connect as
`centaur_brain`. The chart runs it as an init container of the brain Deployment
when `brain.databaseUrl` is set; only that init container receives the owner
DSN.

Nanocode migrates its own tables on startup. `SessionLog` holds the inbox and
replayable events. `SqlStore` holds provider checkpoints and tool outcomes.
The runtime role must search only `nanocode`. The SDK temporarily uses
`events`, `turns` and `blobs` during migration. Startup rejects collisions.

Drain active turns before upgrading and run a single writer. The new brain
preserves the previous `nanocode_log` and `nanocode_checkpoint` tables. Requests
for those sessions return a conflict or a stream error. Start a new thread.

After accepting a new-format request, disable brain routing before rollback.
Keep the old writer offline until it can reject new-format sessions. It cannot
see their receipts and could repeat a completed action.

## Environment

- `BRAIN_DATABASE_URL` — optional Postgres DSN for nanocode durability,
  connecting as the `centaur_brain` role, whose default search_path is the
  `nanocode` schema. When unset the service keeps state in memory, which is for
  local development only. Store the DSN, with a password you choose, in a
  Secret named by `brain.databaseUrl.existingSecretName`; the migration init
  container enables the login with that password on every start, so rotating
  it means changing the Secret and restarting the pod.
- `CENTAUR_CODEMODE_TOKEN_PUBLIC_KEY` — required SPKI PEM Ed25519 key that
  verifies turn tokens, including the `centaur-hands` token.
- `CENTAUR_CODEMODE_EXECUTOR_URL` — required base URL of the Code Mode
  executor.
- `CENTAUR_HANDS_URL` — api-rs base URL. When set, every thread gets
  `centaur_hand_checkout` and attaches cached hand leases to `centaur_execute`
  cells.
- `BRAIN_DEFAULT_MODEL` — default model for turns that name none; defaults to
  `luna`. Accepts OpenAI/Codex models, Claude models, or Gemini models via
  nanocode's Antigravity harness (`neon`, `gemini-4-neon`, `gemini-*`,
  `antigravity/<model>`, or `google/<model>`).
- `BRAIN_DEFAULT_THINKING` — default reasoning effort; defaults to `low`.
- `OPENAI_API_KEY` / `ANTHROPIC_API_KEY` — OpenAI and Anthropic credentials. The
  chart sets the placeholders `OPENAI_API_KEY` and `ANTHROPIC_API_KEY` (the same
  literal strings) unless `brain.extraEnv` overrides them: behind a proxy those
  placeholders are what iron-proxy substitutes on the wire, and a direct key can
  be supplied through `extraEnv` instead.
- `GEMINI_API_KEY` / `GOOGLE_API_KEY` / `GOOGLE_GENAI_USE_VERTEXAI` /
  `AGY_LLM_GATEWAY_URL` — Google / Antigravity credentials for Gemini models
  (such as `neon` / `gemini-4-neon`), supplied through `brain.extraEnv`.
  `GEMINI_BASE_URL` optionally overrides the Gemini API base URL.
- `CODEX_AUTH_MODE` defaults to `api_key`. In `access_token` mode, configure
  `HTTPS_PROXY` for `chatgpt.com` and leave `OPENAI_BASE_URL` unset. The brain
  sends stateless Responses requests over HTTPS with SSE and full history
  replay. The proxy supplies the subscription bearer and account ID. The brain
  rejects proxy bypasses on startup and rejects requests with local credentials,
  redirects or a different destination. Authentication failures end the turn.
  Claude uses its own `BRAIN_ANTHROPIC_AUTH_MODE` independently.
- `BRAIN_CODEX_FAST_MODELS` is an optional comma-separated list of exact model
  IDs for new Codex threads in `access_token` mode. Leave it unset for Standard.
  For example, set `brain.extraEnv.BRAIN_CODEX_FAST_MODELS` to `gpt-6.3-astra`
  to request Fast only for that model. The provider decides availability and
  may charge more. The tier is independent of reasoning effort and stays with
  the thread after restarts. Removing the setting affects new threads.
- `BRAIN_CODEX_RESPONSES_EVAL` is unset by default. For a temporary comparison
  in `access_token` mode, assign fresh signed API threads to `lite` (the current
  path), `ordinary_off` or `ordinary_on`. Compare the two ordinary groups to
  isolate `parallel_tool_calls`. Hold the model (`gpt-6.3-astra`), effort, tier,
  prompt and connector policy fixed. For example, supply this JSON string in
  `brain.extraEnv`.

  ```json
  {
    "threads": {
      "slack:C123:eval-0123456789abcd": "lite",
      "slack:C123:eval-0123456789abce": "ordinary_off",
      "slack:C123:eval-0123456789abcf": "ordinary_on"
    },
    "read_methods": ["reports.read"]
  }
  ```

  Use exact keys in an allowed channel with 14 lowercase hex digits after
  `eval-`. **Unlisted keys run normally.** Verify the deployed assignment before
  dispatch. Review every method for read-only behavior. The executor enforces
  exact names and cannot infer side effects. All three groups retain normal catalog discovery,
  disable hands and limit execution to the listed functions within the signed
  grant. Update the executor first. Older executors reject restricted cells.
  Drain the trials before removing the setting or rolling back. A changed or
  missing assignment or method set blocks reopening those trials. The previous
  brain also refuses to resume them. Ordinary sessions keep their original format.
- `SESSION_ACTIVITY_SUMMARY_OPENAI_API_KEY` optionally supplies a separate key
  for enabled activity summaries. Set it via a single Secret key reference.
  It only targets `SESSION_ACTIVITY_SUMMARY_OPENAI_BASE_URL` or, by default,
  `https://api.openai.com/v1`. An empty override disables summaries. Omitting
  the override preserves the existing `OPENAI_API_KEY` and base URL behavior.
- `OPENAI_BASE_URL` — optional API base override in API key mode, from `brain.openaiBaseUrl`.
  Empty uses the provider default, `https://api.openai.com/v1`, and nanocode
  calls its Responses API over HTTPS with SSE (`{base}/responses`,
  `Accept: text/event-stream`).
- `HTTPS_PROXY`, `SSL_CERT_FILE`, `SSL_CERT_DIR`, `NO_PROXY` — honored
  process-wide, so the service can reach model providers through an egress
  proxy. nanocode does not merge these over the platform store: when
  `SSL_CERT_FILE` or `SSL_CERT_DIR` is set it loads trust roots only from those
  paths. `brain.trustReleaseCa` therefore keeps `SSL_CERT_FILE` on the image's
  public bundle (`/etc/ssl/certs/ca-certificates.crt`, 148 roots) and adds the
  release CA through `SSL_CERT_DIR=/etc/centaur-ca`; nanocode reads every regular
  PEM file in that directory and unions the two sets. A single concatenated file
  built by an init container would also work, but this needs no writable volume,
  no extra container, and no file assembly.

For subscription egress, use a dedicated iron-proxy with a model-only
principal. Restrict network access to that proxy and the internal services
the brain calls. Keep model credentials out of hand environments.

## Chart

The chart renders a Deployment, Service, and NetworkPolicies when
`brain.enabled=true` and points api-rs at the Service with
`CENTAUR_BRAIN_URL`.

`brain.trustReleaseCa=true` mounts `firewall.existingCaSecretName` (the public
`ca-cert.pem` entry; the private key lives in a separate Secret and is never
projected) at `/etc/centaur-ca` and sets the two trust variables above. This is
how the e2e stack makes provider hostnames — which CoreDNS rewrites to its fake
model server — verify: that server's certificate is signed by the release CA.
