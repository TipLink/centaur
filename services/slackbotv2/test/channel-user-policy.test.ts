import { describe, expect, it } from 'bun:test'
import {
  channelUserAllowed,
  channelWebhookAllowed,
  complianceActorAllowed,
  parseChannelUserPolicy,
  parseComplianceIngress,
  slackWebhookIdentityAllowed
} from '../src/channel-user-policy'
import { isAllowedSlackWebhookBody, isAllowedSlackMessage } from '../src/slack-events'
import { serializeMessage } from '../src/session-api'
import type { Logger, Message } from 'chat'

const policy = parseChannelUserPolicy(JSON.stringify({ CPROTECTED: { team_id: 'THOME', allowed_user_ids: ['UAPPROVED'] } }))
const logger: Logger = { debug() {}, info() {}, warn() {}, error() {}, child: () => logger }
const options = { apiUrl: 'http://localhost', botToken: 'test', signingSecret: 'test', channelUserPolicy: policy }
const event = (user: string | undefined, channel = 'CPROTECTED', type = 'app_mention') => ({
  type: 'event_callback', team_id: 'THOME', event: { type, user, channel }
})

describe('channel user admission', () => {
  it('requires a nonempty valid allowlist and fails startup on malformed policy', () => {
    expect(parseChannelUserPolicy(undefined)).toEqual({})
    for (const raw of ['', '[]', 'null', '{', '{"CPROTECTED":{"team_id":"THOME","allowed_user_ids":[]}}',
      '{"CPROTECTED":{"team_id":"THOME","allowed_user_ids":["*"]}}',
      '{"CPROTECTED":{"team_id":"THOME","allowed_user_ids":["UONE","UONE"]}}']) {
      expect(() => parseChannelUserPolicy(raw)).toThrow()
    }
  })
  it('allows approved humans, denies others and leaves other channels unchanged', () => {
    expect(channelWebhookAllowed(event('UAPPROVED'), policy)).toBe(true)
    expect(channelWebhookAllowed(event('UOTHER'), policy)).toBe(false)
    expect(channelWebhookAllowed(event(undefined), policy)).toBe(false)
    expect(channelWebhookAllowed(event('UOTHER', 'COTHER'), policy)).toBe(true)
    expect(channelWebhookAllowed({ ...event('UAPPROVED'), team_id: 'TOTHER' }, policy)).toBe(false)
  })
  it('blocks follow-ups, rich message mentions, file events and edits before SDK dispatch', async () => {
    for (const type of ['message', 'app_mention', 'file_shared']) {
      expect(await isAllowedSlackWebhookBody(JSON.stringify(event('UOTHER', 'CPROTECTED', type)), options, logger)).toBe(false)
    }
    const edited = event('UAPPROVED', 'CPROTECTED', 'message')
    expect(channelWebhookAllowed({ ...edited, event: { ...edited.event, subtype: 'message_changed', message: { user: 'UAPPROVED' } } }, policy)).toBe(false)
  })
  it('does not grant Slack bots an exception for the separate provider webhook', () => {
    const bot = event('UAPPROVED')
    expect(channelWebhookAllowed({ ...bot, event: { ...bot.event, bot_id: 'BBOT' } }, policy)).toBe(false)
  })
  it('checks workflow buttons, conflicting destinations and slash commands', async () => {
    const action = { type: 'block_actions', team: { id: 'THOME' }, user: { id: 'UOTHER' }, channel: { id: 'CPROTECTED' } }
    expect(channelWebhookAllowed(action, policy)).toBe(false)
    expect(channelWebhookAllowed({ ...action, user: { id: 'UAPPROVED' } }, policy)).toBe(true)
    expect(channelWebhookAllowed({ ...action, channel: { id: 'COTHER' }, container: { channel_id: 'CPROTECTED' } }, policy)).toBe(false)
    expect(channelWebhookAllowed({ ...action, channel: undefined }, policy)).toBe(false)
    const form = new URLSearchParams({ command: '/stop', team_id: 'THOME', channel_id: 'CPROTECTED', user_id: 'UOTHER' })
    expect(await isAllowedSlackWebhookBody(form.toString(), options, logger)).toBe(false)
  })
  it('rechecks the normalized actor before message handoff', async () => {
    const message = { threadId: 'slack:CPROTECTED:1700000000.000001', author: { userId: 'UOTHER', isBot: false }, raw: { team: 'THOME' } } as Message
    expect(await isAllowedSlackMessage(message, options, logger)).toBe(false)
    message.author.userId = 'UAPPROVED'
    expect(await isAllowedSlackMessage(message, options, logger)).toBe(true)
  })
  it('checks the original channel on native modal submissions', () => {
    for (const callback_id of ['centaur.user_input:answer', 'centaur.account_approval:review']) {
      const modal = { type: 'view_submission', team: { id: 'THOME' }, user: { id: 'UOTHER' },
        view: { callback_id, private_metadata: JSON.stringify({ channel_id: 'CPROTECTED' }) } }
      expect(channelWebhookAllowed(modal, policy)).toBe(false)
      expect(channelWebhookAllowed({ ...modal, user: { id: 'UAPPROVED' } }, policy)).toBe(true)
      expect(channelWebhookAllowed({ ...modal, channel: { id: 'COTHER' } }, policy)).toBe(false)
      expect(channelWebhookAllowed({ ...modal, view: { ...modal.view, private_metadata: '{}' } }, policy)).toBe(false)
    }
  })
})

describe('opt-in Compliance ingress', () => {
  const strict = { ...options, failClosedChannels: true, expectedTeamId: 'THOME', expectedAppId: 'AHOME', slackHomeTeamId: 'THOME' }
  const signed = (fields: Record<string, unknown>) => ({ ...event('UAPPROVED'), api_app_id: 'AHOME', ...fields })

  it('refuses startup without a nonempty policy or with malformed identities', () => {
    for (const channelUserPolicy of [undefined, {}]) {
      expect(() => parseComplianceIngress({ channelUserPolicy, failClosedChannels: true })).toThrow()
    }
    expect(() => parseComplianceIngress({ channelUserPolicy: policy, failClosedChannels: true, expectedTeamId: 'TOTHER' })).toThrow()
    expect(() => parseComplianceIngress({ expectedTeamId: 'not-a-team' })).toThrow()
    expect(() => parseComplianceIngress({ expectedAppId: 'not-an-app' })).toThrow()
    expect(parseComplianceIngress({ channelUserPolicy: policy, failClosedChannels: true, expectedTeamId: 'THOME', expectedAppId: 'AHOME' }))
      .toEqual({ failClosedChannels: true, expectedTeamId: 'THOME', expectedAppId: 'AHOME' })
    // Unset settings add nothing, so default admission is untouched.
    expect(parseComplianceIngress({ channelUserPolicy: {}, failClosedChannels: false })).toEqual({})
  })

  it('requires the expected team and app on events, interactions and commands', () => {
    const expected = { expectedTeamId: 'THOME', expectedAppId: 'AHOME' }
    expect(slackWebhookIdentityAllowed(signed({}), expected)).toBe(true)
    expect(slackWebhookIdentityAllowed(signed({ authorizations: [{ team_id: 'THOME' }] }), expected)).toBe(true)
    for (const fields of [{ team_id: 'TOTHER' }, { team_id: undefined }, { team_id: null }, { api_app_id: 'AOTHER' },
      { api_app_id: undefined }, { authorizations: [{ team_id: 'TOTHER' }] }, { authorizations: [{}] },
      { authorizations: 'THOME' }, { team: { id: 'TOTHER' } }]) {
      expect(slackWebhookIdentityAllowed(signed(fields), expected)).toBe(false)
    }
    const action = { type: 'block_actions', api_app_id: 'AHOME', team: { id: 'THOME' } }
    expect(slackWebhookIdentityAllowed(action, expected)).toBe(true)
    expect(slackWebhookIdentityAllowed({ ...action, team: { id: 'TOTHER' } }, expected)).toBe(false)
    expect(slackWebhookIdentityAllowed({ ...action, team: null }, expected)).toBe(false)
    expect(slackWebhookIdentityAllowed({ command: '/x', team_id: 'THOME', api_app_id: 'AOTHER' }, expected)).toBe(false)
    expect(slackWebhookIdentityAllowed(signed({ team_id: 'TOTHER', api_app_id: 'AOTHER' }), {})).toBe(true)
  })

  it('admits url_verification after signature verification but drops unparseable bodies', async () => {
    expect(await isAllowedSlackWebhookBody(JSON.stringify({ type: 'url_verification', challenge: 'c' }), strict, logger)).toBe(true)
    expect(await isAllowedSlackWebhookBody('not json', strict, logger)).toBe(false)
    expect(await isAllowedSlackWebhookBody('not json', options, logger)).toBe(true)
    expect(await isAllowedSlackWebhookBody(JSON.stringify(signed({})), strict, logger)).toBe(true)
    expect(await isAllowedSlackWebhookBody(JSON.stringify(signed({ api_app_id: 'AOTHER' })), strict, logger)).toBe(false)
  })

  it('denies every unlisted destination and user when fail-closed', () => {
    expect(channelWebhookAllowed(event('UAPPROVED'), policy, true)).toBe(true)
    expect(channelWebhookAllowed(event('UOTHER'), policy, true)).toBe(false)
    expect(channelWebhookAllowed(event('UAPPROVED', 'COTHER'), policy, true)).toBe(false)
    expect(channelWebhookAllowed(event('UAPPROVED', 'DDIRECT'), policy, true)).toBe(false)
    expect(channelWebhookAllowed(event('UAPPROVED'), {}, true)).toBe(false)
    expect(channelWebhookAllowed(event('UAPPROVED'), undefined, true)).toBe(false)
    const listed = event('UAPPROVED')
    for (const channel_type of ['im', 'mpim']) {
      expect(channelWebhookAllowed({ ...listed, event: { ...listed.event, channel_type } }, policy, true)).toBe(false)
    }
    expect(channelWebhookAllowed({ type: 'event_callback', team_id: 'THOME', event: { type: 'team_join', user: 'UAPPROVED' } }, policy, true)).toBe(false)
    expect(channelWebhookAllowed({ ...listed, event: { type: 'channel_created', channel: { id: 'CPROTECTED' } } }, policy, true)).toBe(false)
    const action = { type: 'block_actions', team: { id: 'THOME' }, user: { id: 'UAPPROVED' }, channel: { id: 'CPROTECTED' } }
    expect(channelWebhookAllowed(action, policy, true)).toBe(true)
    expect(channelWebhookAllowed({ ...action, channel: { id: 'COTHER' } }, policy, true)).toBe(false)
    expect(channelWebhookAllowed({ ...action, channel: undefined }, policy, true)).toBe(false)
    expect(channelWebhookAllowed({ type: 'view_closed', team: { id: 'THOME' }, user: { id: 'UAPPROVED' } }, policy, true)).toBe(false)
    expect(channelUserAllowed(policy, 'COTHER', 'THOME', 'UAPPROVED', true)).toBe(false)
    expect(channelUserAllowed(policy, undefined, 'THOME', 'UAPPROVED', true)).toBe(false)
    // Default (not fail-closed) admission is unchanged.
    expect(channelUserAllowed(policy, 'COTHER', 'THOME', 'UOTHER')).toBe(true)
    expect(channelWebhookAllowed(event('UOTHER', 'DDIRECT'), policy)).toBe(true)
    expect(channelWebhookAllowed(event('UOTHER'), {})).toBe(true)
  })

  it('rechecks channel, team and user in handlers only when a Compliance setting is enabled', async () => {
    const actor = { channel: 'CPROTECTED', team: 'THOME', user: 'UAPPROVED' }
    expect(complianceActorAllowed(strict, actor)).toBe(true)
    for (const denied of [{ channel: 'COTHER' }, { channel: 'DDIRECT' }, { channel: undefined }, { team: 'TOTHER' },
      { user: 'UOTHER' }, { channelType: 'im' }, { channelType: 'mpim' }]) {
      expect(complianceActorAllowed(strict, { ...actor, ...denied })).toBe(false)
    }
    expect(complianceActorAllowed({ expectedTeamId: 'THOME' }, { ...actor, channel: 'COTHER', user: 'UOTHER' })).toBe(true)
    expect(complianceActorAllowed({ expectedTeamId: 'THOME' }, { ...actor, team: 'TOTHER' })).toBe(false)
    expect(complianceActorAllowed({ channelUserPolicy: policy }, { channel: 'DDIRECT', team: 'TOTHER', user: 'UOTHER' })).toBe(true)

    const message = (threadId: string, raw: Record<string, unknown> = { team: 'THOME' }, userId = 'UAPPROVED') =>
      ({ threadId, author: { userId, isBot: false }, raw }) as Message
    expect(await isAllowedSlackMessage(message('slack:CPROTECTED:1.0'), strict, logger)).toBe(true)
    expect(await isAllowedSlackMessage(message('slack:COTHER:1.0'), strict, logger)).toBe(false)
    expect(await isAllowedSlackMessage(message('slack:DDIRECT:1.0'), strict, logger)).toBe(false)
    expect(await isAllowedSlackMessage(message('slack:CPROTECTED:1.0', { team: 'THOME', channel_type: 'mpim' }), strict, logger)).toBe(false)
    expect(await isAllowedSlackMessage(message('slack:CPROTECTED:1.0', { team: 'TOTHER' }), strict, logger)).toBe(false)
    expect(await isAllowedSlackMessage(message('slack:COTHER:1.0', { team: 'THOME' }, 'UOTHER'), options, logger)).toBe(true)
  })

  it('never fetches or forwards Slack files when files are disabled', async () => {
    let fetched = 0
    const fileMessage = (raw: Record<string, unknown>, attachments: unknown[] = []) => ({
      attachments, author: { userId: 'UAPPROVED', isBot: false }, id: '1.0', links: [],
      metadata: { dateSent: new Date(0) }, raw, text: 'see file', threadId: 'slack:CPROTECTED:1.0'
    }) as unknown as Message
    const sdkAttachment = { type: 'image', url: 'https://files.slack.com/f.png', fetchData: async () => { fetched++; return Buffer.from('x') } }
    const rawFiles = { team: 'THOME', files: [{ id: 'F1', mimetype: 'image/png', url_private: 'https://files.slack.com/f.png' }] }
    const disabled = { ...options, disableFiles: true, fetch: (async () => { fetched++; return new Response('x') }) as unknown as typeof fetch }
    expect((await serializeMessage(fileMessage(rawFiles, [sdkAttachment]), disabled)).attachments).toEqual([])
    expect((await serializeMessage(fileMessage(rawFiles), disabled)).attachments).toEqual([])
    expect(fetched).toBe(0)
    // Default behavior still inlines the attachment.
    expect((await serializeMessage(fileMessage(rawFiles, [sdkAttachment]), options)).attachments[0]?.dataBase64).toBe('eA==')
    expect(fetched).toBe(1)
  })
})
