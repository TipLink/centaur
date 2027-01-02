// The wire format still distinguishes old harnesses from unknown names.
// Only Nanocode can create a session through the interactive API.
import { randomUUID } from 'node:crypto'
import { expect, test } from 'bun:test'
import { api, db } from '../lib'

const sessionPath = (key: string) => `/api/session/${encodeURIComponent(key)}`

test('both default and explicit interactive sessions start on Brain', async () => {
  for (const options of [{}, { harness_type: 'nanocode' }]) {
    const key = `e2e-api:${randomUUID()}:native`
    const session = await api.ok('POST', sessionPath(key), options)
    expect(session).toMatchObject({ harness_type: 'nanocode', status: 'idle' })
    const [stored] = await db`select harness_type, sandbox_id from sessions where thread_key = ${key}`
    expect(stored?.harness_type).toBe('nanocode')
    expect(stored?.sandbox_id).toBeNull()
  }
}, 30_000)

test('a CLI selection cannot create a session, even as a fallback', async () => {
  for (const harness of ['codex', 'amp', 'claudecode', 'hermes', 'pi', 'omp']) {
    const key = `e2e-api:${randomUUID()}:${harness}`
    for (const field of ['harness_type', 'default_harness_type']) {
      const { status, body } = await api.request('POST', sessionPath(key), { [field]: harness })
      expect({ field, harness, status }).toEqual({ field, harness, status: 400 })
      expect(JSON.stringify(body)).toContain('require nanocode')
      expect(await db`select 1 from sessions where thread_key = ${key}`).toHaveLength(0)
    }
  }
}, 30_000)

test('a stale harness name is rejected', async () => {
  for (const harness of ['claude-code', 'nanocodex']) {
    const key = `e2e-api:${randomUUID()}:${harness}`
    const { status } = await api.request('POST', sessionPath(key), { harness_type: harness })
    expect({ harness, status }).toEqual({ harness, status: 422 })
  }
}, 30_000)
