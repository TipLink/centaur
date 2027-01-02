// CLI credentials are still required by workflow jobs. Exercise each real
// provider through its proxy, including the workspace for subscriptions.
import { afterAll, beforeAll, expect, test } from 'bun:test'
import {
  authMode, chatgptAccountId, db, eventually, model, providerCredentials, releaseSandboxesAfterAll, turnTimeoutMs, workflows
} from '../lib'
import { addWorkflow, startRun, uniqueName, waitForRun } from '../lib/workflows'

releaseSandboxesAfterAll()

const name = uniqueName('providers')
beforeAll(async () => {
  await addWorkflow(name, `
WORKFLOW_NAME = "${name}"
SCHEDULE = {"schedule_id": WORKFLOW_NAME, "interval_seconds": 3600, "enabled": False, "input": {}}


async def handler(params, ctx):
    return [await ctx.agent_turn(prompt) for prompt in params["prompts"]]
`)
}, turnTimeoutMs)

afterAll(() => workflows.uninstall(name), turnTimeoutMs)

/**
 * Time from execution start to first token for a sandboxed harness, from the
 * `latency_ms` api-rs stamped in the durable session.first_token row.
 */
async function sandboxFirstTokenMs(executionId: string): Promise<number> {
  const timing = await eventually(`the first-token marker of execution ${executionId}`, turnTimeoutMs, async () => {
    const [row] = await db`
      select (payload->>'latency_ms')::int as "latencyMs"
      from session_events
      where execution_id = ${executionId} and event_type = 'session.first_token'`
    return row ?? undefined
  })
  return timing.latencyMs as number
}

// Pi and OMP support API keys only.
const harnesses = authMode === 'access_token' ? ['codex', 'claudecode'] : ['codex', 'claudecode', 'pi', 'omp']

for (const harness of harnesses) {
  test.concurrent(`${harness} runs in a workflow with its own credentials`, async () => {
    const answers = [model.says('Hello from the harness.')]
    if (harness === 'claudecode' || harness === 'codex') answers.push(model.says('I remember.'))
    for (const answer of answers) await model.register(answer)
    const prompts = answers.map((answer, i) => `${i === 0 ? 'Say hello.' : 'Follow up.'} ${answer.token}`)
    const started = await startRun(name, { prompts }, `${name}-${harness}`, harness)
    const run = await waitForRun(started.run_id, 'completed', turnTimeoutMs)
    const turns = run.result.output
    expect(turns).toHaveLength(answers.length)
    for (const [index, answer] of answers.entries()) {
      const turn = turns[index]
      expect(turn.status).toBe('completed')
      expect(turn.result_text).toBe(answer.text)
      expect(turn.thread_key).toBe(turns[0].thread_key)
      const [request] = await model.requests(answer)
      expect(request).toBeDefined()
      expect(request!.credential).toBe(providerCredentials[request!.provider])
      expect(request!.account).toBe(request!.provider === 'openai' ? chatgptAccountId : undefined)
      if (index) expect(request!.assistantTurns).toContain(answers[0]!.text)
    }
    if (harness === 'codex') {
      const times = await Promise.all(turns.map((turn: { execution_id: string }) => sandboxFirstTokenMs(turn.execution_id)))
      for (const latency of times) expect(latency).toBeGreaterThanOrEqual(0)
      console.log(`time to first token: codex first turn ${times[0]}ms, second turn ${times[1]}ms`)
    }
    const ready = await db`
      select distinct payload->>'sandbox_id' as id, payload->>'harness_type' as harness
      from session_events where thread_key = ${turns[0].thread_key} and event_type = 'session.sandbox_ready'`
    expect(ready).toHaveLength(1)
    expect(ready[0]?.id).toBeTruthy()
    expect(ready[0]?.harness).toBe(harness)
  }, 2 * turnTimeoutMs)
}
