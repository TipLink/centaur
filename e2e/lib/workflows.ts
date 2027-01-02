import { randomUUID } from 'node:crypto'
import { afterAll, beforeAll } from 'bun:test'
import { api, eventually, model, sandboxForExecution, workflows, type Execution, type Script } from './index'

const DISCOVERY_TIMEOUT_MS = 60_000
// Each run, and each resumption after a durable wait, starts a sandbox.
export const RUN_TIMEOUT_MS = 180_000

/** Installs a workflow file and waits until api-rs has scheduled it. */
export async function addWorkflow(name: string, source: string): Promise<void> {
  await workflows.install(name, source)
  await waitForSchedule(name, true)
}

export async function waitForSchedule(name: string, present: boolean): Promise<void> {
  await eventually(`workflow ${name} to be ${present ? 'scheduled' : 'unscheduled'}`, DISCOVERY_TIMEOUT_MS, async () => {
    const { schedules } = await api.ok('GET', '/api/workflows/schedules')
    const scheduled = schedules.some((schedule: any) => schedule.schedule_id === name)
    return scheduled === present ? true : undefined
  })
}

export async function startRun(name: string, input: unknown, idempotencyKey = `${name}-${randomUUID()}`, harness = 'codex') {
  return api.ok('POST', '/api/workflows/runs', {
    workflow_name: name,
    input,
    idempotency_key: idempotencyKey,
    harness_type: harness,
    max_attempts: 1
  })
}

export async function waitForRun(runId: string, status: string, timeoutMs = RUN_TIMEOUT_MS): Promise<any> {
  return eventually(`workflow run ${runId} to be ${status}`, timeoutMs, async () => {
    const { run } = await api.ok('GET', `/api/workflows/runs/${runId}`)
    if (run.status === status) return run
    if (['completed', 'failed', 'cancelled'].includes(run.status)) {
      throw new Error(`workflow run ${runId} ended ${run.status}, expected ${status}: ${JSON.stringify(run)}`)
    }
    return undefined
  })
}

export const uniqueName = (kind: string) => `e2e_${kind}_${randomUUID().replaceAll('-', '')}`

type AgentOptions = { model?: string; provider?: string; reasoning?: string }
type AgentResult = Pick<Execution, 'execution_id' | 'status'> & { thread_key: string; result_text: string }

/** Runs the CLI adapter only through a real workflow. Each test chooses a
 * fresh session key, so two jobs can exercise pause, resume or reattachment
 * on the same session without relying on interactive CLI access. */
export function agentWorkflow(kind: string) {
  const name = uniqueName(kind)
  beforeAll(() => addWorkflow(name, `
WORKFLOW_NAME = "${name}"
SCHEDULE = {"schedule_id": WORKFLOW_NAME, "interval_seconds": 3600, "enabled": False, "input": {}}


async def handler(params, ctx):
    return await ctx.agent_turn(
        params["prompt"], thread_key=params["key"], model=params.get("model"),
        provider=params.get("provider"), reasoning=params.get("reasoning"),
    )
`), RUN_TIMEOUT_MS)
  afterAll(() => workflows.uninstall(name), RUN_TIMEOUT_MS)

  return () => {
    const key = `workflow:${randomUUID()}:agent`
    async function start(script: Script, options: AgentOptions = {}) {
      await model.register(script)
      const run = await startRun(name, { ...options, key, prompt: `Perform the scripted check. ${script.token}` })
      return run.run_id as string
    }
    return {
      key,
      start,
      async turn(script: Script, options?: AgentOptions) {
        const run = await waitForRun(await start(script, options), 'completed')
        const result: AgentResult = run.result.output
        if (result.thread_key !== key) throw new Error(`agent turn returned another session: ${result.thread_key}`)
        return {
          reply: result.result_text,
          execution: result,
          sandbox: await sandboxForExecution(key, result.execution_id),
          request: (await model.requests(script))[0]
        }
      }
    }
  }
}
