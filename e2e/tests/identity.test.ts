// The model sees the speaker. The signed Code Mode turn keeps only the
// channel's authority, even on the first mention by a verified member.
import { expect, test } from 'bun:test'
import { CHANNEL, EXTERNAL_USER, USER, USER_B, ironControl, identityProbe, slack, turnTimeoutMs } from '../lib'

const room = {
  principal: { kind: 'slack_channel', name: `Slack Channel #${CHANNEL.name}` },
  requester: null
}

test.concurrent('a mention identifies the speaker and uses channel access', async () => {
  const script = identityProbe('Hello.')
  const thread = await slack.mention('Who am I?', script)
  const turn = await thread.nextBrainTurn()

  const message = turn.request?.userMessage
  expect(message).toContain(`Slack user ID: ${USER.id}`)
  expect(message).toContain(`GitHub handle from Slack profile: @${USER.github}`)
  expect(message).toContain(`Prompted by: @${USER.github}`)
  expect(await ironControl.turn(script, turn.execution.execution_id)).toMatchObject(room)
}, 2 * turnTimeoutMs)

test.concurrent('a reply changes the speaker and keeps channel access', async () => {
  const start = identityProbe('Started.')
  const thread = await slack.mention('Start this.', start)
  const first = await thread.nextBrainTurn()
  const initial = await ironControl.turn(start, first.execution.execution_id)
  expect(initial).toMatchObject(room)
  const reply = identityProbe('Continuing.')
  await thread.mention('Now I will take it from here.', reply, { as: USER_B })
  const second = await thread.nextBrainTurn()

  // USER_B has no GitHub handle on their profile, so attribution falls back
  // to their Slack display name.
  const message = second.request?.userMessage
  expect(message).toContain(`Slack user ID: ${USER_B.id}`)
  expect(message).toContain('GitHub handle from Slack profile: unavailable')
  expect(message).toContain(`Prompted by: ${USER_B.displayName}`)
  expect(message).not.toContain(`@${USER.github}`)
  expect(second.executionIds).toEqual([first.execution.execution_id, second.execution.execution_id])
  expect(await thread.sandboxes()).toHaveLength(0)
  expect(await ironControl.turn(reply, second.execution.execution_id)).toEqual(initial)
}, 3 * turnTimeoutMs)

test.concurrent('a reply from a Slack Connect partner runs without a requester', async () => {
  const start = identityProbe('Started.')
  const thread = await slack.mention('Start this.', start)
  const first = await thread.nextBrainTurn()
  const initial = await ironControl.turn(start, first.execution.execution_id)
  expect(initial).toMatchObject(room)

  const reply = identityProbe('Noted.')
  await thread.mention('Adding our side.', reply, { as: EXTERNAL_USER })
  const second = await thread.nextBrainTurn()

  expect(second.request?.userMessage).toContain(`Slack user ID: ${EXTERNAL_USER.id}`)
  expect(second.executionIds).toEqual([first.execution.execution_id, second.execution.execution_id])
  expect(await thread.sandboxes()).toHaveLength(0)
  expect(await ironControl.turn(reply, second.execution.execution_id)).toEqual(initial)
  expect(await ironControl.hasSlackEmail(EXTERNAL_USER)).toBe(false)
}, 3 * turnTimeoutMs)
