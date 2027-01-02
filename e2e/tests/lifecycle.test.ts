// Sandbox lifecycle through real Kubernetes. Workflow jobs exercise pause
// and resume, a sandbox killed between turns, an api-rs restart, a slackbotv2
// restart mid-turn, and cleanup after releasing an idle session. These disrupt shared
// components, so they run one at a time rather than alongside other scenarios.
import { expect, test } from 'bun:test'
import { api, cluster, eventually, model, releaseSandboxesAfterAll, slack, turnTimeoutMs } from '../lib'
import { agentWorkflow } from '../lib/workflows'

releaseSandboxesAfterAll()
const newAgent = agentWorkflow('lifecycle')

test('a paused thread resumes in the same sandbox on its next turn', async () => {
  const first = model.says('First answer.')
  const second = model.says('Second answer.')
  const thread = newAgent()
  const before = await thread.turn(first)

  expect(await api.pause(thread)).toBe(true)
  // Sandbox pods exit on SIGTERM, so a pause frees the pod within seconds.
  await eventually('the paused sandbox to release its pod', 15_000, async () =>
    (await cluster.sandboxResources(before.sandbox.id)).some(name => name === `pod/${before.sandbox.id}`)
      ? undefined
      : true
  )

  const after = await thread.turn(second)
  expect(after.reply).toBe(second.text)
  expect(after.sandbox).toEqual({ ...before.sandbox, source: 'resumed' })
}, 3 * turnTimeoutMs)

test('a thread is answered after its sandbox pod is killed', async () => {
  const first = model.says('First answer.')
  const second = model.says('Second answer.')
  const thread = newAgent()
  const before = await thread.turn(first)

  await cluster.killSandbox(before.sandbox.id)
  const after = await thread.turn(second)
  expect(after.reply).toBe(second.text)
}, 3 * turnTimeoutMs)

test('a thread carries on in the same sandbox after an api-rs restart', async () => {
  const first = model.says('First answer.')
  const second = model.says('Second answer.')
  const thread = newAgent()
  const before = await thread.turn(first)

  await cluster.restart('api-rs')
  const after = await thread.turn(second)
  expect(after.reply).toBe(second.text)
  expect(after.sandbox.id).toBe(before.sandbox.id)
  expect(after.request?.assistantTurns).toContain(first.text)
}, 3 * turnTimeoutMs)

test('a turn answers once after slackbotv2 restarts during it', async () => {
  const answer = model.says('Answered across the restart.', { delayMs: 20_000 })
  const thread = await slack.mention('Start a slow answer.', answer)
  await thread.inFlight()

  await cluster.restart('slackbotv2')
  const turn = await thread.nextBrainTurn()
  expect(turn.reply).toBe(answer.text)
}, 3 * turnTimeoutMs)

test('a rejected switch keeps the workflow sandbox until an explicit release', async () => {
  const first = model.says('First answer.')
  const second = model.says('Second answer.')
  const thread = newAgent()
  const before = await thread.turn(first)
  // Guard against a vacuous pass: the lookup must see what the sandbox owns.
  const owned = await cluster.sandboxResources(before.sandbox.id)
  expect(owned).toContain(`pod/${before.sandbox.id}`)
  expect(owned).toContainEqual(expect.stringMatching(new RegExp(`^pod/${before.sandbox.id}-proxy-`)))
  expect(owned).toContain(`service/${before.sandbox.id}-proxy`)
  expect(owned.filter(name => name.startsWith('networkpolicy'))).toHaveLength(3)

  const path = `/api/session/${encodeURIComponent(thread.key)}`
  const rejected = await api.request('POST', path, { harness_type: 'nanocode', on_harness_conflict: 'restart' })
  expect(rejected.status).toBe(409)
  expect(rejected.body).toMatchObject({
    code: 'harness_conflict', existing_harness: 'codex', requested_harness: 'nanocode'
  })
  expect(await cluster.sandboxResources(before.sandbox.id)).toEqual(expect.arrayContaining(owned))
  expect(await api.ok('DELETE', `${path}/sandbox`)).toMatchObject({ released: true, sandbox_id: before.sandbox.id })
  const after = await thread.turn(second)
  expect(after.reply).toBe(second.text)
  expect(after.sandbox.id).not.toBe(before.sandbox.id)
  await eventually('the old sandbox to be cleaned up', 15_000, async () => {
    const left = await cluster.sandboxResources(before.sandbox.id)
    return left.length === 0 ? true : undefined
  })
}, 3 * turnTimeoutMs)
