// Run on the API-key fixture with the same chat and workflow images.
// The provider sees the actual Brain settings, independent of the Slack footer.
import { expect, test } from 'bun:test'
import { DEFAULTS_CHANNEL, db, eventually, model, slack, turnTimeoutMs } from '../lib'

test('an ordinary Slack conversation stays on Brain across a reasoning change', async () => {
  const first = model.says('First native answer.')
  const second = model.says('Second native answer.')
  const third = model.says('Third native answer.')
  const thread = await slack.mention('Hello.', first)
  for (const [script, message] of [
    [first, ''],
    [second, '--model gpt-6.3-astra -rsn high Inspect this.'],
    [third, 'Continue.']
  ] as const) {
    if (message) await thread.mention(message, script)
    const turn = await thread.nextBrainTurn()
    expect(turn.execution.status).toBe('completed')
    expect(turn.reply).toBe(script.text)
    const requests = await model.requests(script)
    expect(requests).toHaveLength(1)
    const request = requests[0]!
    expect(request.effort).toBe(script === second ? 'high' : 'low')
    if (script !== first) {
      expect(request.model).toBe('gpt-6.3-astra')
      expect(request.userText).not.toMatch(/--model|-rsn/)
      expect(request.assistantTurns).toContain(script === second ? first.text : second.text)
    }
  }
  const [session] = await db`
    select harness_type, sandbox_id from sessions where thread_key = ${thread.key}`
  expect(session?.harness_type).toBe('nanocode')
  expect(session?.sandbox_id).toBeNull()
  expect(await thread.sandboxes()).toHaveLength(0)
  expect(await db`select 1 from session_executions where thread_key = ${thread.key}`).toHaveLength(0)
}, 3 * turnTimeoutMs)

test('a Claude model shortcut stays on Brain across follow-ups', async () => {
  const first = model.says('Native Sonnet.')
  const again = model.says('Still on Brain.')
  const thread = await slack.mention('--sonnet Say hello.', first)
  for (const script of [first, again]) {
    if (script === again) await thread.mention('Continue.', script)
    const turn = await thread.nextBrainTurn()
    expect(turn.execution.status).toBe('completed')
    expect(turn.reply).toBe(script.text)
    const requests = await model.requests(script)
    expect(requests).toHaveLength(1)
    expect(requests[0]).toMatchObject({ provider: 'anthropic', model: 'claude-sonnet-5-5' })
    expect(requests[0]!.userText).not.toContain('--sonnet')
    if (script === again) expect(requests[0]!.assistantTurns).toContain(first.text)
  }
  expect(await thread.sandboxes()).toHaveLength(0)
}, 2 * turnTimeoutMs)

test('a flag cannot admit a channel still assigned to a retired harness', async () => {
  const script = model.says('This channel does not run.')
  const thread = await slack.mention('--nanocode Say hello.', script, { channel: DEFAULTS_CHANNEL })
  const reply = await eventually('the channel notice', turnTimeoutMs, async () => (await thread.botReplies())[0]?.text)
  expect(reply).toContain('unavailable in this channel')
  expect(await model.requests(script)).toHaveLength(0)
  expect(await db`select 1 from sessions where thread_key = ${thread.key}`).toHaveLength(0)
}, turnTimeoutMs)

for (const flag of [
  '--claude', '--codex', '--amp', '--pi', '--omp', '--hermes', '--claude --opus', '--meta', '--bedrock',
  '--nanocode --claude', '--codex --nanocode', '--nanocode --meta', '--provider fixture --nanocode'
]) {
  test(`${flag} cannot start a CLI session or silently switch models`, async () => {
    const script = model.says('This request must never reach the provider.')
    const thread = await slack.mention(`${flag} Hello.`, script)
    const reply = await eventually('the retired harness notice', turnTimeoutMs, async () =>
      (await thread.botReplies())[0]?.text)
    expect(reply).toContain('Start a new thread')
    expect(await model.requests(script)).toHaveLength(0)
    expect(await db`select 1 from sessions where thread_key = ${thread.key}`).toHaveLength(0)
  }, turnTimeoutMs)
}
