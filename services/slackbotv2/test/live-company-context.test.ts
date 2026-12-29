import { afterAll, expect, test } from 'bun:test'
import { createHmac } from 'node:crypto'
import { createMemoryState } from '@chat-adapter/state-memory'
import { createPostgresState } from '@chat-adapter/state-pg'
import type { Logger } from 'chat'
import pg from 'pg'
import { createSlackbotV2, type SlackbotV2Options } from '../src/index'
import { createCompanyContextPool } from '../src/live-company-context'

const SECRET = 'secret'
const TS = '1792186000.000001'
const NOTIFY = "SELECT pg_notify('fineas_inbox_refresh', 'slack_mention')"
const slackApi = Bun.serve({ port: 0, fetch: () => Response.json({ ok: true }) })
afterAll(() => slackApi.stop(true))

type Query = { text: string; values?: unknown[] }

function startBot(options: Pick<SlackbotV2Options, 'companyContextPool' | 'postgresPool' | 'state'>) {
  const warnings: Array<{ data?: unknown; message: string }> = []
  const logger: Logger = {
    debug: () => undefined,
    info: () => undefined,
    warn: (message, data) => { warnings.push({ data, message }) },
    error: () => undefined,
    child: () => logger
  }
  const bot = createSlackbotV2({
    allowedExternalTeamIds: ['TPARTNER'],
    apiUrl: 'http://api.test',
    botToken: 'xoxb-test',
    botUserId: 'UBOT',
    logger,
    recoverRenderObligationsOnStart: false,
    signingSecret: SECRET,
    slackApiUrl: `${slackApi.url}api/`,
    slackHomeTeamId: 'THOME',
    ...options
  })
  return { bot, warnings }
}

/** Sends one signed Slack event. */
async function send(
  bot: ReturnType<typeof createSlackbotV2>,
  event: Record<string, unknown>,
  { headers = {}, teamId = 'THOME' }: { headers?: Record<string, string>; teamId?: string } = {}
) {
  const body = JSON.stringify({
    event: { channel: 'CPUBLIC', channel_type: 'channel', event_ts: TS, type: 'message', ...event },
    event_id: `Ev${event.ts ?? 1}`,
    team_id: teamId,
    type: 'event_callback'
  })
  const timestamp = String(Math.floor(Date.now() / 1000))
  const signature = createHmac('sha256', SECRET).update(`v0:${timestamp}:${body}`).digest('hex')
  return bot.app.request('/api/webhooks/slack', {
    body,
    headers: {
      'content-type': 'application/json',
      'x-slack-request-timestamp': timestamp,
      'x-slack-signature': `v0=${signature}`,
      ...headers
    },
    method: 'POST'
  })
}

/** Sends one event to a new bot and returns the queries, warnings and response it caused. */
async function deliver(
  event: Record<string, unknown>,
  { query = async () => ({ rowCount: 1 }), ...input }: {
    headers?: Record<string, string>
    query?: (text: string) => Promise<{ rowCount: number }>
    teamId?: string
  } = {}
) {
  const queries: Query[] = []
  const { bot, warnings } = startBot({
    companyContextPool: {
      query: (text: string, values?: unknown[]) => {
        queries.push({ text, values })
        return query(text)
      }
    } as unknown as pg.Pool,
    state: createMemoryState()
  })
  const response = await send(bot, event, input)
  return { drain: () => bot.drain(1_000), queries, response, warnings }
}

const posted = { team: 'THOME', text: '<@UADA> can you look?', ts: TS, user: 'UBOB' }
const edited = { ...posted, edited: { ts: '1792186060.000000', user: 'UBOB' }, text: '<@UADA> never mind' }

function expectSyncedPublicChannelGuard(text: string | undefined) {
  expect(text).toContain('FROM company_context_system.slack_conversations')
  expect(text).toContain("kind = 'public_channel'")
  expect(text).toContain('history_synced_until IS NOT NULL')
}

test('stores a public channel message, then refreshes the inbox', async () => {
  for (const subtype of [undefined, 'file_share', 'thread_broadcast']) {
    const { drain, queries, response } = await deliver({ ...posted, subtype })
    await drain()
    expect(response.status).toBe(200)
    expect(queries).toHaveLength(2)
    expect(queries[0]?.text).toContain('INSERT INTO company_context_system.slack_messages')
    expect(queries[0]?.text).toContain('ON CONFLICT (conversation_id, message_ts) DO UPDATE')
    expectSyncedPublicChannelGuard(queries[0]?.text)
    expect(queries[0]?.values?.[0]).toBe('CPUBLIC')
    expect(JSON.parse(String(queries[0]?.values?.[1]))).toMatchObject(posted)
    expect(queries[1]?.text).toBe(NOTIFY)
  }
})

test('stores the edited message or the tombstone of a thread parent', async () => {
  for (const message of [edited, { subtype: 'tombstone', text: 'This message was deleted.', ts: TS, user: 'USLACKBOT' }]) {
    const { drain, queries } = await deliver({ message, previous_message: posted, subtype: 'message_changed' })
    await drain()
    expect(queries.map(({ text }) => text.trim().split(' ', 1)[0])).toEqual(['INSERT', 'SELECT'])
    expect(queries[0]?.values).toEqual(['CPUBLIC', JSON.stringify(message)])
    expect(queries[1]?.text).toBe(NOTIFY)
  }
})

test('deletes a deleted message, then refreshes the inbox', async () => {
  const { drain, queries } = await deliver({ deleted_ts: TS, previous_message: posted, subtype: 'message_deleted' })
  await drain()
  expect(queries).toHaveLength(2)
  expect(queries[0]?.text).toContain('DELETE FROM company_context_system.slack_messages')
  expectSyncedPublicChannelGuard(queries[0]?.text)
  expect(queries[0]?.values).toEqual(['CPUBLIC', TS])
  expect(queries[1]?.text).toBe(NOTIFY)
})

test('does not refresh the inbox when no row changed, as in an unsynced channel', async () => {
  for (const event of [posted, { deleted_ts: TS, subtype: 'message_deleted' }]) {
    const { drain, queries } = await deliver(event, { query: async () => ({ rowCount: 0 }) })
    await drain()
    expect(queries).toHaveLength(1)
    expect(queries[0]?.text).not.toBe(NOTIFY)
  }
})

test('never queries for private, DM, other-workspace or non-content events', async () => {
  const ignored: Array<[Record<string, unknown>, Parameters<typeof deliver>[1]?]> = [
    [{ ...posted, channel_type: 'group' }],
    [{ ...posted, channel_type: 'mpim' }],
    [{ ...posted, channel: 'DDIRECT', channel_type: 'im' }],
    [{ ...posted, channel_type: undefined }],
    [{ ...posted, team: 'TOTHER' }, { teamId: 'TOTHER' }],
    // An allowlisted Slack Connect partner may talk to the bot; the sync stores its messages.
    [{ ...posted, team: 'TPARTNER' }],
    [{ message: { ...edited, team: 'TPARTNER' }, subtype: 'message_changed' }],
    [{ ...posted, subtype: 'channel_join' }],
    [{ ...posted, type: 'app_mention' }]
  ]
  for (const [event, input] of ignored) {
    const { drain, queries } = await deliver(event, input)
    await drain()
    expect(queries).toEqual([])
  }
})

test('a redelivery after a timeout replays only deletions', async () => {
  const input = { headers: { 'x-slack-retry-num': '1', 'x-slack-retry-reason': 'http_timeout' } }
  const message = await deliver(posted, input)
  const deletion = await deliver({ deleted_ts: TS, subtype: 'message_deleted' }, input)
  await Promise.all([message.drain(), deletion.drain()])
  expect(message.queries).toEqual([])
  expect(deletion.queries).toHaveLength(2)
})

test('a slow or failing database never delays or fails the webhook', async () => {
  let fail!: (error: Error) => void
  const pending = new Promise<{ rowCount: number }>((_, reject) => { fail = reject })
  const { drain, queries, response, warnings } = await deliver(posted, { query: () => pending })
  expect(response.status).toBe(200)
  expect(queries).toHaveLength(1)
  fail(new Error('connection lost'))
  await drain()
  expect(queries).toHaveLength(1)
  expect(warnings).toEqual([{
    data: { error: 'connection lost', slack_channel: 'CPUBLIC', slack_message_ts: TS },
    message: 'slackbotv2_live_company_context_failed'
  }])
})

const databaseUrl = process.env.SLACKBOTV2_TEST_DATABASE_URL

// Needs a Postgres URL whose user may create databases.
test.skipIf(!databaseUrl)('writes stuck on a table lock fail fast and leave the main pool free', async () => {
  const admin = new pg.Pool({ connectionString: databaseUrl })
  const name = `slackbotv2_live_${process.pid}_${Date.now()}`
  await admin.query(`CREATE DATABASE ${name}`)
  const url = new URL(databaseUrl!)
  url.pathname = `/${name}`
  const connectionString = url.toString()
  const main = new pg.Pool({ connectionString, max: 2 })
  const live = createCompanyContextPool(connectionString, undefined)
  const locker = new pg.Client({ connectionString })
  try {
    await locker.connect()
    await locker.query('CREATE SCHEMA company_context_system; CREATE SCHEMA company_context_data')
    for (const migration of ['0005_slack_discovery', '0006_slack_messages']) {
      await locker.query(await Bun.file(new URL(
        `../../../crates/centaur-company-context/migrations/postgres/${migration}.sql`, import.meta.url
      )).text())
    }
    await locker.query(`INSERT INTO company_context_system.slack_conversations
      (conversation_id, team_id, kind, history_synced_until) VALUES ('CPUBLIC', 'THOME', 'public_channel', now())`)

    const state = createPostgresState({ client: main, keyPrefix: 'test' })
    const { bot, warnings } = startBot({ companyContextPool: live, postgresPool: main, state })
    const post = (index: number) => send(bot, { ...posted, ts: `1792186000.00001${index}` })
    await state.connect()

    await locker.query('BEGIN; LOCK TABLE company_context_system.slack_messages IN ACCESS EXCLUSIVE MODE')
    const startedAt = performance.now()
    const responses = await Promise.all(Array.from({ length: 8 }, (_, index) => post(index)))
    expect(responses.map(({ status }) => status)).toEqual(Array(8).fill(200))
    const lock = await state.acquireLock('thread', 60_000)
    expect(lock).not.toBeNull()
    expect(await state.setIfNotExists('dedupe', true, 60_000)).toBe(true)
    await state.releaseLock(lock!)
    // The main pool answered before any write gave up, with both live connections stuck.
    expect(warnings).toEqual([])
    expect(live.totalCount).toBe(2)
    expect(live.waitingCount).toBe(6)

    expect(await bot.drain(5_000)).toBe(0)
    expect(performance.now() - startedAt).toBeLessThan(4_000)
    expect(warnings.map(({ message }) => message)).toEqual(Array(8).fill('slackbotv2_live_company_context_failed'))
    const errors = new Set(warnings.map(({ data }) => (data as { error: string }).error))
    expect(errors).toEqual(new Set([
      'canceling statement due to lock timeout',
      'timeout exceeded when trying to connect'
    ]))

    await locker.query('ROLLBACK')
    expect((await post(8)).status).toBe(200)
    expect(await bot.drain(5_000)).toBe(0)
    expect(warnings).toHaveLength(8)
    const { rows } = await main.query('SELECT message_ts, text FROM company_context_system.slack_messages')
    expect(rows).toEqual([{ message_ts: '1792186000.000018', text: posted.text }])
  } finally {
    await Promise.all([locker.end(), live.end(), main.end()])
    await admin.query(`DROP DATABASE ${name} WITH (FORCE)`)
    await admin.end()
  }
}, 20_000)
