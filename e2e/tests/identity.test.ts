// The sender's profile reaches the model. The Code Mode cell must also
// receive the correct requester from the verified turn, including after a
// change of speaker. A Slack Connect partner has no requester or stored email.
import { expect, test } from 'bun:test'
import {
  EXTERNAL_USER,
  TEAM,
  USER,
  USER_B,
  ironControl,
  identityProbe,
  slack,
  turnTimeoutMs,
  type SlackUser
} from '../lib'

/** The requester iron-control should bind for a home-workspace user. */
function requester(user: SlackUser) {
  return { slackUserId: user.id, slackTeamId: TEAM.id, slackEmail: user.email }
}

test.concurrent('a mention runs as the Slack user who sent it', async () => {
  const script = identityProbe('Hello.')
  const thread = await slack.mention('Who am I?', script)
  const turn = await thread.nextBrainTurn()

  const message = turn.request?.userMessage
  expect(message).toContain(`Slack user ID: ${USER.id}`)
  expect(message).toContain(`GitHub handle from Slack profile: @${USER.github}`)
  expect(message).toContain(`Prompted by: @${USER.github}`)
  const identity = await ironControl.turn(script, turn.execution.execution_id)
  expect(identity.principal).toMatchObject({ kind: 'slack_channel', name: 'Slack Channel #centaur-e2e' })
  expect(identity.requester).toMatchObject(requester(USER))
}, 2 * turnTimeoutMs)

test.concurrent('a reply from another user runs as that user', async () => {
  const start = identityProbe('Started.')
  const thread = await slack.mention('Start this.', start)
  const first = await thread.nextBrainTurn()
  expect((await ironControl.turn(start, first.execution.execution_id)).requester).toMatchObject(requester(USER))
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
  expect((await ironControl.turn(reply, second.execution.execution_id)).requester).toMatchObject(requester(USER_B))
}, 3 * turnTimeoutMs)

test.concurrent('a reply from a Slack Connect partner runs without a requester', async () => {
  const start = identityProbe('Started.')
  const thread = await slack.mention('Start this.', start)
  const first = await thread.nextBrainTurn()
  expect((await ironControl.turn(start, first.execution.execution_id)).requester).toMatchObject(requester(USER))

  const reply = identityProbe('Noted.')
  await thread.mention('Adding our side.', reply, { as: EXTERNAL_USER })
  const second = await thread.nextBrainTurn()

  expect(second.request?.userMessage).toContain(`Slack user ID: ${EXTERNAL_USER.id}`)
  expect(second.executionIds).toEqual([first.execution.execution_id, second.execution.execution_id])
  expect(await thread.sandboxes()).toHaveLength(0)
  expect((await ironControl.turn(reply, second.execution.execution_id)).requester).toBeNull()
  expect(await ironControl.hasSlackEmail(EXTERNAL_USER)).toBe(false)
}, 3 * turnTimeoutMs)
