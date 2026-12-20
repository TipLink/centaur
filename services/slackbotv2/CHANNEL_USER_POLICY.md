# Channel user admission

Set `SLACKBOTV2_CHANNEL_USER_POLICY` to a JSON object keyed by protected Slack
channel ID. Each entry has `team_id` and a nonempty `allowed_user_ids` list:

```json
{"CEXAMPLE":{"team_id":"TEXAMPLE","allowed_user_ids":["UEXAMPLE"]}}
```

Malformed configuration fails startup. Unlisted channels keep normal admission.
In protected channels, only listed humans can mention, follow up, steer, stop,
or invoke channel-bound controls. Bot messages and message edits cannot trigger
execution there. Rejected events receive an HTTP acknowledgement to avoid Slack
retries, but never reach session creation, append, execution or late-file repair.
The SDK still verifies Slack signatures for accepted requests. The message
callback also checks the normalized actor before handoff.

The policy and the thread ownership below belong to the default bot. A named
bot (one served from `/api/slack/bots`) shares the default bot's channels but
keeps its own sessions, so it ignores every event from a protected channel,
including those from listed users.

This policy controls Slack ingress, not direct API calls, Console access or
provider workflows. Those need their own authorization; a signed provider
webhook may deliberately start an automated session without granting it AWS
access. Any separate command/interaction receiver must enforce the same policy.

Sandbox reuse is unchanged. Before granting a sensitive capability, retire or
exclude sessions created before this boundary was enabled: changing admission
does not remove earlier processes or files. Channel membership and session
history are not authorization. Thread context can still contain untrusted
content; this gate does not prevent prompt injection during an approved turn.

## Fixed thread ownership

Set `SLACKBOTV2_THREAD_ADMISSION_URL` to the deployment's trusted admission
service. For channels in the user policy, Slackbot forwards the original signed
message bytes before any SDK callback, late-file repair, append, stop or steering.
Only an explicit `{ "allowed": true }` admits a message. Timeouts, errors and
malformed replies fail closed; other channels do not call this service.
Protected-channel buttons are disabled while this policy is enabled.

The service must verify Slack's signature itself and atomically reserve a fixed
thread owner before the first session starts. It must refuse ownership changes
and pre-existing unowned sessions. Provider workflows must reserve the same
owner before starting their initial execution. The gateway must authorize that
fixed owner from the first execution onward, including provider startup.
The service URL is trusted deployment configuration, never supplied by Slack.

## Opt-in fail-closed ingress

These settings are off by default. When none is set, admission is unchanged.
Each check runs after Slack signature verification and before SDK dispatch,
and every handler checks again. A rejected event gets an HTTP acknowledgement
and causes no session, append, execution, reply, or reaction.

- `SLACKBOTV2_EXPECTED_TEAM_ID`: every signed event, interaction, and command
  must carry this workspace in `team_id` or `team.id`. Every
  `authorizations[].team_id` must match it too. Startup fails if the bot token
  belongs to another workspace.
- `SLACKBOTV2_EXPECTED_APP_ID`: every signed payload must carry this
  `api_app_id`. A named bot checks its own app ID instead.
- `SLACKBOTV2_FAIL_CLOSED_CHANNELS=true`: requires a nonempty
  `SLACKBOTV2_CHANNEL_USER_POLICY`, and startup fails without one. Unlisted
  channels, DMs, group DMs, payloads with no destination, and unlisted users
  are denied. If an expected team is also set, each policy `team_id` must
  equal it.
- `SLACKBOTV2_DISABLE_FILES=true`: Slack files are never downloaded, hydrated
  with `files.info`, or forwarded to a turn. Late-file repair is skipped.

Slack's `url_verification` handshake carries no team or app, so it is answered
once its signature verifies.

In `api-rs`, `COMPLIANCE_ZDR_ENCLAVE=true` (or `1`) removes the default access
that public channels the bot belongs to would otherwise grant. Uploads,
downloads, history, and reactions then need explicit channel grants.
