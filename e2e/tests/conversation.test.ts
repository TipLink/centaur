// CLI conversations still run inside workflows (harnesses.test.ts). A CLI
// request in an active Slack thread must leave its Brain session intact.
import { expect, test } from 'bun:test'
import { db, eventually, model, slack, turnTimeoutMs } from '../lib'

for (const flag of ['--codex', '--claudecode']) {
  test.concurrent(`${flag} cannot replace an active Nanocode conversation`, async () => {
    const firstAnswer = model.says('First answer.')
    const secondAnswer = model.says('Second answer.')
    const rejected = model.says('A retired harness must never execute.')

    const thread = await slack.mention('--nanocode Start the thread.', firstAnswer)
    const first = await thread.nextBrainTurn()
    expect(first.reply).toBe(firstAnswer.text)

    await thread.mention('Follow up.', secondAnswer)
    const second = await thread.nextBrainTurn()
    expect(second.reply).toBe(secondAnswer.text)
    for (const turn of [first, second]) expect(turn.execution.status).toBe('completed')
    const [request] = await model.requests(secondAnswer)
    expect(request?.assistantTurns).toContain(firstAnswer.text)

    await thread.mention(`${flag} switch`, rejected)
    const reply = await eventually('the retired harness notice', turnTimeoutMs, async () =>
      (await thread.botReplies())[2]?.text)
    expect(reply).toContain('Start a new thread')
    expect(await model.requests(rejected)).toHaveLength(0)
    const [session] = await db`select harness_type from sessions where thread_key = ${thread.key}`
    expect(session?.harness_type).toBe('nanocode')
    expect(await thread.sandboxes()).toEqual([])
  }, 3 * turnTimeoutMs)
}
