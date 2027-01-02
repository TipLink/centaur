import { expect, test } from 'bun:test'
import { api, db, eventually, executionOutput, model, providerCredentials, releaseSandboxesAfterAll, slack, turnTimeoutMs } from '../lib'
import { agentWorkflow, waitForRun } from '../lib/workflows'
import { configuredModelReasoning, findConfiguredModel } from '../../services/slackbotv2/src/model-catalog'

releaseSandboxesAfterAll()
const newAgent = agentWorkflow('custom')
// The model catalog resolves aliases. The workflow API forwards an
// already-selected effort verbatim, without parsing chat flags.
function fixture(model: string, requested?: string) {
  const configured = findConfiguredModel(model, 'fixture')
  if (!configured) throw new Error(`missing model ${model} in the chart's provider catalog`)
  return { provider: configured.provider, model: configured.id, reasoning: configuredModelReasoning(configured, requested) }
}

const credential = 'Bearer e2e-custom-provider-test-key'

test('a custom model runs natively with scoped credentials, effective reasoning, tools, and history', async () => {
  const first = model.says('Native custom provider answer.')
  const thread = newAgent()
  const initial = await thread.turn(first, fixture('fixture', 'medium'))
  expect(initial.reply).toBe(first.text)
  expect(initial.execution.status).toBe('completed')
  expect(initial.sandbox.harness).toBe('codex')
  expect(initial.request?.host).toBe('custom-provider.test')
  expect(initial.request?.credential).toBe(credential)
  expect(initial.request?.model).toBe('fixture-reasoner')
  expect(initial.request?.effort).toBe('high')
  const events = await executionOutput(initial.execution.execution_id)
  expect(events.find(event => event.method === 'thread/tokenUsage/updated')?.params.tokenUsage.modelContextWindow).toBe(62259)

  const followup = model.says('The native session continues.')
  const continued = await thread.turn(followup, fixture('fixture-reasoner'))
  expect(continued.reply).toBe(followup.text)
  expect(continued.sandbox.id).toBe(initial.sandbox.id)
  expect(continued.request?.assistantTurns).toContain(first.text)
  expect(continued.request?.model).toBe('fixture-reasoner')
  expect(continued.request?.effort).toBe('high')
  expect(continued.request?.credential).toBe(credential)

  const maximum = model.says('Maximum effort applied.')
  const maximal = await thread.turn(maximum, fixture('fixture-reasoner', 'xhigh'))
  expect(maximal.reply).toBe(maximum.text)
  expect(maximal.request?.effort).toBe('max')
  expect(maximal.request?.credential).toBe(credential)

  const marker = `native-tools-${Date.now()}`
  const tool = model.runs(`curl -fsS https://custom-provider.test/_e2e/echo/${marker}`, 'Native tools completed.')
  const checked = await thread.turn(tool, fixture('fixture-fast'))
  expect(checked.reply).toBe(tool.text)
  expect(checked.execution.status).toBe('completed')
  expect(checked.sandbox.id).toBe(initial.sandbox.id)
  expect(checked.request?.model).toBe('fixture-fast')
  expect(checked.request?.effort).toBe('low')
  expect(await model.echoes(marker)).toHaveLength(1)
  const requests = await model.requests(tool)
  expect(requests.length).toBeGreaterThanOrEqual(2)
  expect(requests.every(request => request.host === 'custom-provider.test' && request.credential === credential)).toBe(true)

  const switched = model.says('Back on the original provider.')
  const back = await thread.turn(switched, { provider: 'openai', model: 'gpt-6.1-terra' })
  expect(back.reply).toBe(switched.text)
  expect(back.sandbox.id).toBe(initial.sandbox.id)
  expect(back.request?.host).toBe('api.openai.com')
  expect(back.request?.credential).toBe(providerCredentials.openai)
  expect(back.request?.assistantTurns).toContain(first.text)
  expect(back.request?.assistantTurns).toContain(tool.text)
}, 5 * turnTimeoutMs)

test('a cancelled custom model turn accepts a native follow-up', async () => {
  const slow = model.says('This answer should be cancelled.', { delayMs: 60_000 })
  const thread = newAgent()
  const runId = await thread.start(slow, fixture('fixture'))
  await eventually('the slow provider request', turnTimeoutMs, async () =>
    (await model.requests(slow)).length > 0 ? true : undefined)
  const interrupted = await api.ok('POST', `/api/session/${encodeURIComponent(thread.key)}/interrupt`, {})
  expect(interrupted.interrupted).toBe(true)
  // An interrupted agent turn fails its enclosing workflow.
  await waitForRun(runId, 'failed')
  const [cancelled] = await db`
    select status from session_executions where thread_key = ${thread.key} and execution_id = ${interrupted.execution_id}`
  expect(cancelled?.status).toBe('cancelled')

  const answer = model.says('Recovered after cancellation.')
  const recovered = await thread.turn(answer, fixture('fixture'))
  expect(recovered.reply).toBe(answer.text)
  expect(recovered.execution.status).toBe('completed')
  expect(recovered.request?.model).toBe('fixture-reasoner')
  expect(recovered.request?.host).toBe('custom-provider.test')
  expect(recovered.request?.credential).toBe(credential)
}, 2 * turnTimeoutMs)

test('Slack cannot select a workflow-only provider or advertise it in the reply', async () => {
  const script = model.says('This must never reach the provider.')
  const thread = await slack.mention('--provider fixture -rsn medium Say hello.', script)
  const refusal = await eventually('the selection notice', turnTimeoutMs, async () => (await thread.botReplies())[0])
  expect(refusal.text).toContain('Start a new thread')
  expect(JSON.stringify(refusal.blocks ?? [])).not.toContain('Fixture Reasoner')
  expect(await model.requests(script)).toHaveLength(0)
  expect(await db`select 1 from sessions where thread_key = ${thread.key}`).toHaveLength(0)
}, turnTimeoutMs)
