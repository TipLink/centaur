# Slackbot v2

## Selecting a model

The primary bot and named bots start interactive sessions on Nanocode.
Brain must admit the conversation. A model name selects a model within
Nanocode. For example, `--sonnet` selects a Claude model. `-rsn high`
changes effort for one message. Leave the flag off the next message to
use the configured effort again.

`SLACKBOTV2_ENABLED_HARNESSES` must include `nanocode` when set. Other
entries in an older list do not enable CLI agents. A channel assigned to
a retired agent stays unavailable, even with `--nanocode`. Check its
admission and permissions before changing its default. Let existing CLI
threads finish on the matching version and use a fresh thread for new
messages. A flag cannot migrate an existing conversation.

## Agent view

Agent view can show native status and stop controls. The optional
suggested prompts came from a separate Claude Code prediction after an
answer. Nanocode does not produce that event. Setting
`SLACKBOTV2_PROMPT_SUGGESTIONS_ENABLED` or selecting a Claude model does
not generate predictions. Account for this difference before moving DMs.
The renderer still accepts eligible events during replay and clears
outdated suggestions when a new message arrives.

See [Claude prompt suggestions](https://code.claude.com/docs/en/interactive-mode#prompt-suggestions)
and [Slack suggested prompts](https://docs.slack.dev/reference/methods/assistant.threads.setSuggestedPrompts/).
