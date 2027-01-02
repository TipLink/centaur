import { createHmac } from 'node:crypto'
import { afterEach, describe, expect, spyOn, test } from 'bun:test'
import { createMemoryState } from '@chat-adapter/state-memory'
import type { Thread } from 'chat'
import { createSlackbotV2 } from '../src/index'
import { renderAccountApprovals } from '../src/account-approval'
import type { JsonObject, JsonValue, SlackbotV2Options } from '../src/types'

const ID = '11111111-1111-4111-8111-111111111111'
const THREAD = 'slack:C1:1700000000.000001'
const SECRET = 'test-approval-signing-secret'
const CARD_TS = '1700000001.000001'
const event = { eventKind: 'session.account_approval', data: {} }
const BODY = 'Please send a new ID.'
const email = (body = BODY) => ({ service: 'Gmail', action: 'Send email', details: [
  { label: 'To', value: 'customer@example.test' }, { label: 'Body', value: body }
] })

function harness(request: JsonObject, requiredDecision: JsonValue | undefined) {
  const state = createMemoryState()
  const row = { approval_id: ID, owner_principal: 'prn_ada', status: 'pending' }
  const slack: { method: string; body: JsonObject }[] = []
  const posted: JsonObject[] = []
  let failure: number | undefined
  let team: string | undefined = 'T1'
  let gate: Promise<void> | undefined
  const people: Record<string, string> = { U1: 'prn_ada', U2: 'prn_grace' }
  const options: SlackbotV2Options = {
    apiUrl: 'http://session.test', slackApiUrl: 'http://slack.test/api/', state, slackHomeTeamId: 'T1',
    botToken: 'xoxb-test-only', botUserId: 'UBOT', signingSecret: SECRET, recoverRenderObligationsOnStart: false,
    fetch: async (input, init) => {
      const url = new URL(String(input))
      if (url.hostname === 'session.test') {
        if (!decodeURIComponent(url.pathname).endsWith(`/${THREAD}/account-approvals`)) throw new Error(`Unexpected ${url}`)
        if (init?.method !== 'POST') return Response.json({ viewer: 'prn_', approvals: [row] })
        const body: JsonObject = JSON.parse(String(init.body))
        posted.push(body)
        expect(body.slack_team_id).toBe('T1')
        const viewer = people[String(body.slack_user_id)]
        if (!viewer) return Response.json({ error: 'forbidden' }, { status: 403 })
        const decision = body.decision as JsonObject | undefined
        if (decision) {
          await gate
          if (failure) return Response.json({ error: 'refused' }, { status: failure })
          if (viewer !== row.owner_principal) return Response.json({ error: 'forbidden' }, { status: 403 })
          row.status = decision.choice === 'decline' ? 'declined' : 'allowed'
        }
        const own = viewer === row.owner_principal && row.status === 'pending'
        return Response.json({ viewer, approvals: [{ ...row, ...(own && {
          request, payload_hash: 'hash', required_decision: requiredDecision
        }) }] })
      }
      const method = url.pathname.split('/').at(-1)!
      const form = Object.fromEntries([...(init?.body ? new URLSearchParams(String(init.body)) : url.searchParams)]
        .map(([key, value]) => { try { return [key, JSON.parse(value)] } catch { return [key, value] } })) as JsonObject
      if (method === 'users.info') return Response.json({ ok: true, user: { id: form.user!, ...(team && { team_id: team }) } })
      if (method === 'users.profile.get') return Response.json({ ok: true, profile: {} })
      slack.push({ method, body: form })
      if (method === 'views.open') return Response.json({ ok: true, view: { id: 'V1' } })
      return Response.json({ ok: true, ts: CARD_TS })
    }
  }
  // Profile lookups use the global fetch.
  spyOn(globalThis, 'fetch').mockImplementation(options.fetch as typeof fetch)
  const bot = createSlackbotV2(options)
  const deliver = async (payload: JsonObject) => {
    const timestamp = Math.floor(Date.now() / 1000)
    const body = new URLSearchParams({ payload: JSON.stringify({ team: { id: 'T1' }, ...payload }) }).toString()
    const signature = createHmac('sha256', SECRET).update(`v0:${timestamp}:${body}`).digest('hex')
    const response = await bot.app.request('/api/slack/actions', { method: 'POST', body, headers: {
      'content-type': 'application/x-www-form-urlencoded',
      'x-slack-request-timestamp': String(timestamp), 'x-slack-signature': `v0=${signature}`
    } })
    await bot.drain(5000)
    return response
  }
  const of = (method: string) => slack.filter(call => call.method === method).map(call => call.body)
  return {
    row, slack, posted, options, of,
    fail: (status: number | undefined) => { failure = status },
    loseTeam: () => { team = undefined },
    hold: (wait: Promise<void>) => { gate = wait },
    render: async () => {
      await state.connect()
      return renderAccountApprovals({ id: THREAD } as Thread, event, options)
    },
    click: (name: string, user = 'U1') => deliver({
      type: 'block_actions', user: { id: user }, channel: { id: 'C1' }, trigger_id: 'trigger',
      message: { ts: CARD_TS, thread_ts: '1700000000.000001' },
      actions: [{ action_id: `centaur.account_approval:${name}`, value: ID }]
    }),
    shown: () => of('views.update').at(-1)!.view as JsonObject,
    submit: (view: JsonObject, user = 'U1') => deliver({
      type: 'view_submission', user: { id: user },
      view: { id: 'V1', callback_id: view.callback_id!, private_metadata: view.private_metadata! }
    })
  }
}

const fetched = globalThis.fetch
afterEach(() => { globalThis.fetch = fetched })

describe('account approvals in Slack', () => {
  test('the thread learns only that a decision is waiting, once', async () => {
    const h = harness(email(), 'send')
    expect(await h.render()).toBe('waiting')
    expect(await h.render()).toBe('waiting')
    expect(h.of('chat.postMessage')).toHaveLength(1)
    const card = JSON.stringify(h.of('chat.postMessage'))
    expect(card).toContain('Only the person who asked')
    expect(card).not.toContain('customer@example.test')
    expect(card).not.toContain(BODY)
    expect(h.posted).toEqual([])
  })

  test('the owner reads the whole email and sends exactly that request', async () => {
    const long = '😀'.repeat(4000)
    const h = harness(email(long), 'send')
    await h.render()
    await h.click('review')
    const view = h.shown()
    expect(view.submit).toMatchObject({ text: 'Send email' })
    const blocks = view.blocks as { text?: { text: string }; fields?: { text: string }[] }[]
    const texts = blocks.map(block => block.text?.text ?? '')
    expect(blocks[0]!.fields!.map(field => field.text)).toEqual(['*To*', 'customer@example.test'])
    expect(texts.join('')).toContain(long)
    expect(texts.every(text => text.length <= 3000)).toBe(true)

    const response = await (await h.submit(view)).json() as { view: JsonObject }
    expect(JSON.stringify(response.view)).toContain('Approved.')
    expect(h.posted.at(-1)).toMatchObject({ slack_user_id: 'U1', decision: { id: ID, choice: 'send', payload_hash: 'hash' } })
    expect(h.of('chat.update')).toHaveLength(1)
    expect(h.of('chat.update')[0]!.text).toContain('Approved')
    expect(await h.render()).toBe('handled')
    expect(h.of('chat.update')).toHaveLength(1)
  })

  test('nobody else can read, send or decline it', async () => {
    const h = harness(email(), 'send')
    await h.render()
    for (const user of ['U2', 'U3']) {
      await h.click('review', user)
      expect(JSON.stringify(h.shown())).toContain('Only the person who asked')
      expect(h.shown().submit).toBeUndefined()
      await h.click('decline', user)
      expect(h.of('chat.postEphemeral').at(-1)).toMatchObject({ user, text: 'Only the person who asked can review this.' })
    }
    expect(h.posted.every(body => !body.decision)).toBe(true)
    expect(JSON.stringify(h.slack)).not.toContain('customer@example.test')
    await h.click('review')
    const stolen = await (await h.submit(h.shown(), 'U2')).json() as JsonObject
    expect(JSON.stringify(stolen)).toContain('Nothing was approved')
    expect(h.row.status).toBe('pending')
  })

  test('the owner can decline from the thread', async () => {
    const h = harness(email(), 'send')
    await h.render()
    await h.click('decline')
    expect(h.posted.at(-1)).toMatchObject({ decision: { choice: 'decline' } })
    expect(h.of('chat.update')[0]!.text).toBe('Declined.')
  })

  test('a renamed action still asks for and submits Send when Core requires it', async () => {
    for (const service of ['Gmail', 'Messages']) {
      const h = harness({ ...email(), service, action: 'Enviar mensaje' }, 'send')
      await h.click('review')
      const view = h.shown()
      expect(view).toMatchObject({ title: { text: 'Confirm send?' }, submit: { text: 'Send' } })
      const blocks = JSON.stringify(view.blocks)
      expect(blocks).toContain('Enviar mensaje')
      expect(blocks).toContain(BODY)
      expect(blocks).toContain(`from your ${service} account`)
      expect(blocks.includes('Gmail')).toBe(service === 'Gmail')
      await h.submit(view)
      expect(h.posted.at(-1)).toMatchObject({ decision: { id: ID, choice: 'send', payload_hash: 'hash' } })
    }
  })

  test('an explicit Allow overrides every send cue from the old Gmail label', async () => {
    const h = harness(email(), 'allow')
    await h.click('review')
    const view = h.shown()
    expect(view).toMatchObject({ title: { text: 'Use your Gmail?' }, submit: { text: 'Allow' } })
    const blocks = JSON.stringify(view.blocks)
    expect(blocks).toContain(BODY)
    expect(blocks).not.toContain('Send email')
    expect(blocks).not.toContain('This sends')
    await h.submit(view)
    expect(h.posted.at(-1)).toMatchObject({ decision: { id: ID, choice: 'allow', payload_hash: 'hash' } })
  })

  test('an unsupported decision never falls back to the old Gmail label', async () => {
    for (const value of [undefined, 'approve', '', null, false, ['send']]) {
      const h = harness(email(), value)
      await h.click('review')
      expect(h.shown().submit).toBeUndefined()
      expect(h.shown().private_metadata).toBeUndefined()
      expect(JSON.stringify(h.shown())).toContain('Nothing was approved')
      expect(h.posted.every(body => !body.decision)).toBe(true)
      expect(h.row.status).toBe('pending')
    }
  })

  test('submission rejects malformed choices instead of coercing them to Send', async () => {
    const h = harness(email(), 'send')
    await h.click('review')
    const view = h.shown()
    const metadata = JSON.parse(String(view.private_metadata))
    const response = await h.submit({ ...view, private_metadata: JSON.stringify({ ...metadata, choice: ['send'] }) })
    expect(response.status).toBe(400)
    expect(h.posted.every(body => !body.decision)).toBe(true)
  })

  test('an explicit Allow keeps known draft labels and does not turn a matching title into a send', async () => {
    for (const [service, action, title, button] of [
      ['Gmail', 'Create unsent draft', 'Save this draft?', 'Save draft'],
      ['Gmail', 'Replace unsent draft', 'Replace this draft?', 'Replace draft'],
      ['Gmail', 'Read draft', 'Read this draft?', 'Read draft'],
      ['Notion', 'Send email', 'Use your Notion?', 'Allow']
    ] as const) {
      const h = harness({ service, action, details: [{ label: 'To', value: 'a@example.test' }] }, 'allow')
      await h.click('review')
      expect(h.shown()).toMatchObject({ title: { text: title }, submit: { text: button } })
      expect(JSON.stringify(h.shown().blocks).includes(action)).toBe(service === 'Notion')
      await h.submit(h.shown())
      expect(h.posted.at(-1)).toMatchObject({ decision: { choice: 'allow' } })
    }
  })

  test('a subject too long for a heading keeps its label and is never cut', async () => {
    const subject = 's'.repeat(151)
    const h = harness({ service: 'Gmail', action: 'Send email', details: [{ label: 'Subject', value: subject }, { label: 'Body', value: BODY }] }, 'send')
    await h.click('review')
    expect((h.shown().blocks as JsonObject[])[0]).toMatchObject({ type: 'section', fields: [{ text: '*Subject*' }, { text: subject }] })
  })

  test('details read like the card in Magnify, all of them and as plain text', async () => {
    const recipients = 'a@example.test, '.repeat(200)
    const h = harness({ service: 'Gmail', action: 'Send email', details: [
      { label: 'Account', value: 'ada@example.test' }, { label: 'To', value: '<!channel> *x*' }, { label: 'Cc', value: '' },
      { label: 'Bcc', value: recipients }, { label: 'New <label>', value: '1' }, { label: 'Subject', value: 'Hello' },
      { label: 'Body', value: BODY }
    ] }, 'send')
    await h.click('review')
    const plain = (text: string) => ({ type: 'plain_text', text, emoji: false })
    const bold = (text: string) => ({ type: 'mrkdwn', text: `*${text}*` })
    const blocks = h.shown().blocks as JsonObject[]
    expect(blocks[0]).toEqual({ type: 'section', fields: [
      bold('From'), plain('ada@example.test'), bold('To'), plain('<!channel> *x*'), bold('Cc'), { type: 'mrkdwn', text: '_Empty_' }
    ] })
    expect(blocks[1]).toEqual({ type: 'header', text: plain('Bcc') })
    const rest = blocks.findIndex(block => block.type === 'section' && Array.isArray(block.fields) && block !== blocks[0])
    expect(blocks.slice(2, rest).map(block => (block.text as { text: string }).text).join('')).toBe(recipients)
    expect(blocks[rest]).toEqual({ type: 'section', fields: [bold('New &lt;label&gt;'), plain('1')] })
    expect(blocks.slice(rest + 1, rest + 4)).toEqual([{ type: 'divider' }, { type: 'header', text: plain('Hello') }, { type: 'section', text: plain(BODY) }])
  })

  test('reading a draft says the thread can see the answer', async () => {
    const h = harness({ service: 'Gmail', action: 'Read draft', details: [{ label: 'Draft ID', value: 'draft-1' }] }, 'allow')
    await h.click('review')
    expect((h.shown().blocks as JsonObject[]).at(-1)).toMatchObject({
      type: 'context', elements: [{ text: 'Everyone in this thread can see the answer.' }]
    })
  })

  test('text too long to show in full cannot be approved', async () => {
    const h = harness(email('a'.repeat(200_000)), 'send')
    await h.click('review')
    expect(h.shown().submit).toBeUndefined()
    expect(JSON.stringify(h.shown())).toContain('too long')
  })

  test('a stale or unconfirmed decision never reads as sent', async () => {
    const h = harness(email(), 'send')
    await h.click('review')
    const view = h.shown()
    for (const [status, words] of [[409, 'no longer waiting'], [503, 'Could not confirm']] as const) {
      h.fail(status)
      expect(await (await h.submit(view)).text()).toContain(words)
    }
    expect(h.of('chat.update')).toEqual([])
    h.fail(undefined)
    h.row.status = 'expired'
    await h.click('review')
    expect(JSON.stringify(h.shown())).toContain('no longer waiting')
    expect(h.of('chat.update')[0]!.text).toContain('expired')
  })

  test('a click by someone Slack cannot identify reaches nobody\'s account', async () => {
    const h = harness(email(), 'send')
    h.loseTeam()
    await h.click('review')
    expect(JSON.stringify(h.shown())).toContain('Could not load')
    await h.click('decline')
    expect(h.of('chat.postEphemeral')[0]!.text).toContain('try again')
    expect(h.posted).toEqual([])
  })

  test('a slow decision answers Slack in time and then shows the result', async () => {
    const h = harness(email(), 'send')
    await h.click('review')
    h.hold(new Promise(resolve => setTimeout(resolve, 2300)))
    expect(await (await h.submit(h.shown())).text()).toContain('Saving your decision')
    expect(JSON.stringify(h.shown())).toContain('Approved.')
  })
})
