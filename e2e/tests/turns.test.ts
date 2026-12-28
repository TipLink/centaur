// How a turn ends, and what reaches it while it runs. Every outcome must leave
// one visible reply: an answer, a failure the provider reported, or an answer
// with no text. The same speaker can steer a running turn. Another speaker
// gets a separate turn. Slack marks a steer until it is answered and restores
// the original status. Replies without a mention neither steer nor stop it.
// A mentioned stop ends the turn silently, without an interruption notice.
import { expect, test } from 'bun:test'
import { USER_B, eventually, model, releaseSandboxesAfterAll, slack, turnTimeoutMs, type Channel } from '../lib'

releaseSandboxesAfterAll()

const STEERING_REACTION = 'hourglass_flowing_sand'

test.concurrent('an answer with no text still ends the turn visibly', async () => {
  const thread = await slack.mention('--codex Say nothing.', model.says(''))
  const turn = await thread.nextTurn()

  expect(turn.execution.status).toBe('completed')
  expect(turn.reply).toContain('no final text')
}, 2 * turnTimeoutMs)

test.concurrent('a provider failure shows in the reply', async () => {
  const failure = model.fails({ status: 400, type: 'invalid_request_error', message: 'e2e scripted provider failure' })
  const thread = await slack.mention('--claude Try this.', failure)
  const turn = await thread.nextTurn()

  expect(turn.reply).toContain('e2e scripted provider failure')
}, 2 * turnTimeoutMs)

test.concurrent('replies without a mention neither steer nor stop a running turn', async () => {
  const answer = model.says('Done anyway.', { delayMs: 5_000 })
  const thread = await slack.mention('--codex Work on this.', answer)
  await thread.inFlight()
  await thread.post('One more constraint, no mention.')
  await thread.post('stop')
  const turn = await thread.nextTurn()

  expect(turn.execution.status).toBe('completed')
  expect(turn.reply).toBe('Done anyway.')
  for (const request of await model.requests(answer)) {
    expect(request.prompt).not.toContain('One more constraint, no mention.')
  }
}, 2 * turnTimeoutMs)

test.concurrent('a mentioned stop ends the turn without posting a reply', async () => {
  const thread = await slack.mention('--codex Work until stopped.', model.says('Never shown.', { delayMs: 60_000 }))
  await thread.inFlight()
  await thread.interject('stop')
  const cancelled = await thread.nextCancelledExecution()
  expect(cancelled.status).toBe('cancelled')
  // The render that owned the turn clears the status once it is done.
  await eventually('the stopped turn to clear its status', 60_000, async () =>
    (await thread.status()) === '' ? true : undefined
  )
  expect(await thread.botReplies()).toEqual([])

  // The next turn still answers once; a late interruption notice would show
  // up as a second reply here.
  const answer = model.says('Back to work.')
  await thread.mention('Start again.', answer)
  const turn = await thread.nextTurn()
  expect(turn.reply).toBe('Back to work.')
  expect((await thread.botReplies()).map(reply => reply.text)).toEqual(['Back to work.'])
}, 3 * turnTimeoutMs)

for (const harness of ['codex', 'claude'] as const) {
  test.concurrent(`${harness}: the original speaker can steer a turn, marked until the answer`, async () => {
    const first = model.says('First part.', { delayMs: 5_000 })
    const thread = await slack.mention(`--${harness} Start a long task.`, first, { as: USER_B })
    await thread.inFlight()
    const steer = model.says('Steered answer.')
    const followUp = await thread.interject('Also handle this.', steer, { as: USER_B })
    await waitForReaction(thread.channel, followUp, true)
    const turn = await thread.nextTurn()

    // The turn answers before and after taking the follow-up.
    expect(turn.reply).toContain('Steered answer.')
    expect((await thread.executions()).map(run => run.status)).toEqual(['completed'])
    const [steered] = await model.requests(steer)
    expect(steered?.userMessage).toContain('Also handle this.')
    expect(steered?.userMessage).toContain(`Slack user ID: ${USER_B.id}`)
    await waitForReaction(thread.channel, followUp, false)
  }, 2 * turnTimeoutMs)

  test.concurrent(`${harness}: another speaker's mention starts a separate turn`, async () => {
    const thread = await slack.mention(`--${harness} Start a long task.`, model.says('First part.', { delayMs: 5_000 }))
    await thread.inFlight()
    const followUp = model.says('Separate answer.')
    await thread.mention('Also handle this.', followUp, { as: USER_B })

    // Both mentions precede the first reply, so trigger timestamps cannot partition the replies.
    const replies = await eventually('both speakers to receive replies', 2 * turnTimeoutMs, async () => {
      const messages = await thread.botReplies()
      return messages.length >= 2 && messages.every(message => !message.streaming) ? messages : undefined
    })
    expect(replies.map(reply => reply.text)).toEqual(['First part.', 'Separate answer.'])
    expect((await thread.executions()).map(run => run.status)).toEqual(['completed', 'completed'])
    const [second] = await model.requests(followUp)
    expect(second?.userMessage).toContain('Also handle this.')
    expect(second?.userMessage).toContain(`Slack user ID: ${USER_B.id}`)
  }, 3 * turnTimeoutMs)
}

test.concurrent('a steered turn shows its status again after the follow-up hides it', async () => {
  const first = model.says('First part.', { delayMs: 20_000 })
  const thread = await slack.mention('--codex Start a long task.', first)
  await thread.inFlight()
  const status = await eventually('the running turn to show a status', 15_000, async () =>
    (await thread.status()) || undefined
  )

  // Slack hides the status when the follow-up lands; the turn must restore it
  // once the follow-up reaches it, while the first answer is still held back.
  await thread.interject('Also handle this.', model.says('Steered answer.'))
  await eventually('the status to be restored after steering', 15_000, async () =>
    (await thread.status()) === status ? true : undefined
  )

  const turn = await thread.nextTurn()
  expect(turn.reply).toContain('Steered answer.')
}, 2 * turnTimeoutMs)

async function waitForReaction(channel: Channel, ts: string, present: boolean): Promise<void> {
  await eventually(`the steering reaction on ${ts} to be ${present ? 'added' : 'removed'}`, 60_000, async () => {
    const message = await slack.message(channel, ts)
    const reacted = (message.reactions ?? []).some(reaction => reaction.name === STEERING_REACTION)
    return reacted === present ? true : undefined
  })
}
