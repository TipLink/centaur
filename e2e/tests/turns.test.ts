// How a turn ends, and what reaches it while it runs. Every outcome must leave
// one visible reply: an answer, a failure the provider reported, or an answer
// with no text. The speaker or a teammate can steer a turn that has not
// used personal access. A partner gets a separate turn. Slack marks a steer
// until it is answered and restores the original status. Replies without a
// mention neither steer nor stop a running turn.
// A mentioned stop ends the turn silently, without an interruption notice.
import { expect, test } from 'bun:test'
import { EXTERNAL_USER, USER, USER_B, eventually, model, releaseSandboxesAfterAll, slack, turnTimeoutMs, type Channel } from '../lib'

releaseSandboxesAfterAll()

const STEERING_REACTION = 'hourglass_flowing_sand'

test.concurrent('an answer with no text still ends the turn visibly', async () => {
  const empty = model.says('')
  const thread = await slack.mention('Say nothing.', empty)
  const { execution, turnEvents } = await thread.nextBrainExecution()
  const requests = await model.requests(empty)
  expect(requests).toHaveLength(2)
  expect(requests[1]?.prompt).toContain('<empty_response>')
  expect(execution.status).toBe('completed')
  expect(turnEvents.some(event => event.event === 'session.first_token')).toBe(false)
  const replies = await eventually('the empty-answer notice', turnTimeoutMs, async () => {
    const messages = await thread.botReplies()
    return messages.length && messages.every(message => !message.streaming) ? messages : undefined
  })
  expect(replies).toHaveLength(1)
  expect(replies[0]?.text).toContain('no final text')
}, 2 * turnTimeoutMs)

test.concurrent('a provider failure shows in the reply', async () => {
  const failure = model.fails({ status: 400, type: 'invalid_request_error', message: 'e2e scripted provider failure' })
  const thread = await slack.mention('--sonnet Try this.', failure)
  const turn = await thread.nextBrainTurn()

  expect(turn.reply).toContain('e2e scripted provider failure')
}, 2 * turnTimeoutMs)

test.concurrent('replies without a mention neither steer nor stop a running turn', async () => {
  const answer = model.says('Done anyway.', { delayMs: 5_000 })
  const thread = await slack.mention('Work on this.', answer)
  await thread.inFlight()
  await thread.post('One more constraint, no mention.')
  await thread.post('stop')
  const turn = await thread.nextBrainTurn()

  expect(turn.execution.status).toBe('completed')
  expect(turn.reply).toBe('Done anyway.')
  for (const request of await model.requests(answer)) {
    expect(request.prompt).not.toContain('One more constraint, no mention.')
  }
}, 2 * turnTimeoutMs)

test.concurrent('a mentioned stop ends the turn without posting a reply', async () => {
  const thread = await slack.mention('Work until stopped.', model.says('Never shown.', { delayMs: 60_000 }))
  await thread.inFlight()
  await thread.interject('stop')
  const { execution: cancelled } = await thread.nextBrainExecution()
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
  const turn = await thread.nextBrainTurn()
  expect(turn.reply).toBe('Back to work.')
  expect((await thread.botReplies()).map(reply => reply.text)).toEqual(['Back to work.'])
}, 3 * turnTimeoutMs)

for (const [provider, flag] of [['openai', '--nanocode'], ['anthropic', '--sonnet']] as const) {
  for (const [who, speaker] of [['the original speaker', USER_B], ['a teammate', USER]] as const) {
    test.concurrent(`${provider}: ${who} can steer a turn, marked until the answer`, async () => {
      const first = model.says('First part.', { delayMs: 5_000 })
      const thread = await slack.mention(`${flag} Start a long task.`, first, { as: speaker })
      await thread.inFlight()
      const steer = model.says('Steered answer.')
      const followUp = await thread.interject('Also handle this.', steer, { as: USER_B })
      await waitForReaction(thread.channel, followUp, true)
      const turn = await thread.nextBrainTurn()

      // The turn answers before and after taking the follow-up.
      expect(turn.reply).toContain('Steered answer.')
      expect(turn.execution.status).toBe('completed')
      expect(turn.executionIds).toEqual([turn.execution.execution_id])
      expect(turn.steerIds).toHaveLength(1)
      expect(turn.steerIds).not.toContain(turn.execution.execution_id)
      expect(turn.request?.provider).toBe(provider)
      expect(await thread.executions()).toHaveLength(0)
      const [steered] = await model.requests(steer)
      expect(steered?.userMessage).toContain('Also handle this.')
      expect(steered?.userMessage).toContain(`Slack user ID: ${USER_B.id}`)
      await waitForReaction(thread.channel, followUp, false)
    }, 2 * turnTimeoutMs)
  }

  test.concurrent(`${provider}: an external speaker's mention starts a separate turn`, async () => {
    const thread = await slack.mention(`${flag} Start a long task.`, model.says('First part.', { delayMs: 5_000 }))
    await thread.inFlight()
    const followUp = model.says('Separate answer.')
    await thread.mention('Also handle this.', followUp, { as: EXTERNAL_USER })

    // Both mentions precede the first reply, so trigger timestamps cannot partition the replies.
    const replies = await eventually('both speakers to receive replies', 2 * turnTimeoutMs, async () => {
      const messages = await thread.botReplies()
      return messages.length >= 2 && messages.every(message => !message.streaming) ? messages : undefined
    })
    expect(replies.map(reply => reply.text)).toEqual(['First part.', 'Separate answer.'])
    const firstTurn = await thread.nextBrainExecution()
    const secondTurn = await thread.nextBrainExecution()
    expect([firstTurn, secondTurn].map(turn => turn.execution.status)).toEqual(['completed', 'completed'])
    expect(secondTurn.steerIds).toEqual([])
    expect(secondTurn.executionIds).toEqual([firstTurn.execution.execution_id, secondTurn.execution.execution_id])
    expect(await thread.executions()).toHaveLength(0)
    const [second] = await model.requests(followUp)
    expect(second?.userMessage).toContain('Also handle this.')
    expect(second?.userMessage).toContain(`Slack user ID: ${EXTERNAL_USER.id}`)
  }, 3 * turnTimeoutMs)
}

test.concurrent('a steered turn shows its status again after the follow-up hides it', async () => {
  const first = model.says('First part.', { delayMs: 20_000 })
  const thread = await slack.mention('Start a long task.', first)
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

  const turn = await thread.nextBrainTurn()
  expect(turn.reply).toContain('Steered answer.')
}, 2 * turnTimeoutMs)

async function waitForReaction(channel: Channel, ts: string, present: boolean): Promise<void> {
  await eventually(`the steering reaction on ${ts} to be ${present ? 'added' : 'removed'}`, 60_000, async () => {
    const message = await slack.message(channel, ts)
    const reacted = (message.reactions ?? []).some(reaction => reaction.name === STEERING_REACTION)
    return reacted === present ? true : undefined
  })
}
