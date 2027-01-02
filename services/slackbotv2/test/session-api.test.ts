import { describe, expect, test } from 'bun:test'
import { deliverReplyFiles } from '../src/reply-files'
import {
  ATTACHMENT_ALREADY_PROVIDED,
  ATTACHMENT_NOT_FETCHED_FOR_SANDBOX,
  attachmentAlreadyProvided,
  clearConversationNameCacheForTests,
  clearRequesterIdentityCacheForTests,
  DEFAULT_SESSION_IDLE_TIMEOUT_MS,
  dispatchSlackBlockAction,
  forwardToSessionApi,
  getSessionUserInput,
  harnessRestartPreamble,
  slackTextVersion,
  interruptSessionExecution,
  isRetryableEventStreamError,
  isRetryableSessionApiError,
  isSessionPrincipalAdmissionDenied,
  isSlackFileUrl,
  messageIdsWithAttachmentsInExecuteInput,
  namesProvidedAttachments,
  NON_SLACK_FILE_URL_ERROR,
  openSessionEventStream,
  resolveSlackHomeTeamId,
  SessionApiError,
  serializeAttachment,
  serializeMessage,
  submitSessionUserInput,
  withoutProvidedAttachments
} from '../src/session-api'
import { generativeUiTurnNote } from '../src/generative-ui'
import { renderSlackDisplayText } from '../src/slack-display-text'
import type {
  ForwardSessionInput,
  JsonObject,
  JsonValue,
  SlackbotV2ApiMessage,
  SlackbotV2BlockActionPayload,
  SlackbotV2Options
} from '../src/types'

type RecordedRequest = {
  body: unknown
  url: string
}

describe('session admission errors', () => {
  test('recognizes only the typed preapproval denial', () => {
    const error = new SessionApiError({
      action: 'create session',
      body: JSON.stringify({ code: 'session_principal_not_preapproved' }),
      retryable: false,
      status: 403,
      statusText: 'Forbidden'
    })

    expect(isSessionPrincipalAdmissionDenied(error)).toBe(true)
    expect(isSessionPrincipalAdmissionDenied(new Error('forbidden'))).toBe(false)
  })
})

function apiMessage(
  text: string,
  overrides: Partial<SlackbotV2ApiMessage> = {}
): SlackbotV2ApiMessage {
  const raw = overrides.raw ?? {}
  const displayText = renderSlackDisplayText({ raw, text })
  return {
    attachments: [],
    author: {
      fullName: 'Test User',
      isBot: false,
      isMe: false,
      userId: 'U1',
      userName: 'test'
    },
    displayText: displayText.text,
    displayTextSource: displayText.source,
    id: '1700000000.000100',
    isMention: true,
    raw,
    rawSlackAttachmentCount: displayText.rawAttachmentCount,
    rawSlackBlockCount: displayText.rawBlockCount,
    teamId: 'T1',
    text,
    threadId: 'slack:C1:1700000000.000100',
    timestamp: '2026-06-10T00:00:00.000Z',
    ...overrides
  }
}

function forwardInput(
  message: SlackbotV2ApiMessage,
  overrides: Partial<ForwardSessionInput> = {}
): ForwardSessionInput {
  return {
    afterEventId: 0,
    executeMessage: message,
    messages: [message],
    onEventId: () => undefined,
    openStream: false,
    threadId: message.threadId,
    ...overrides
  }
}

function fakeApi(
  responses: {
    createSession?: Array<{ body?: unknown; status: number }>
    /** What the execute response says of `created`; left out when undefined. */
    executeCreated?: boolean
  } = {}
) {
  const requests: RecordedRequest[] = []
  const createResponses = [...(responses.createSession ?? [])]
  const fetchFn = async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const url = String(input)
    const body = init?.body ? JSON.parse(String(init.body)) : undefined
    requests.push({ body, url })
    if (url.endsWith('/execute') || (url.endsWith('/messages') && body?.start)) {
      const execution = {
        ...(responses.executeCreated === undefined ? {} : { created: responses.executeCreated }),
        execution_id: 'exec-1',
        ok: true,
        status: 'running',
        thread_key: decodeURIComponent(new URL(url).pathname.split('/').at(-2)!)
      }
      return Response.json(body.start ? { ok: true, execution } : execution)
    }
    if (url.endsWith('/interrupt')) {
      return Response.json({
        execution_id: 'exec-1',
        interrupted: true,
        ok: true,
        thread_key: 'slack:C1:1700000000.000100'
      })
    }
    if (!url.endsWith('/messages') && createResponses.length > 0) {
      const next = createResponses.shift()!
      return Response.json(next.body ?? { ok: next.status < 400 }, { status: next.status })
    }
    return Response.json({ ok: true })
  }
  return { fetchFn, requests }
}

function options(fetchFn: SlackbotV2Options['fetch']): SlackbotV2Options {
  return {
    apiUrl: 'http://api.test',
    botToken: 'xoxb-test',
    fetch: fetchFn,
    signingSecret: 'secret'
  }
}

for (const busy of [false, true]) {
  test(`Nanocode places a Slack command in one request (busy=${busy})`, async () => {
    const { fetchFn, requests } = fakeApi({ createSession: [{ status: 200, body: { harness_type: 'nanocode' } }] })
    const message = apiMessage('Check the total')
    const receipts: unknown[] = []
    await forwardToSessionApi(options(fetchFn), forwardInput(message,
      busy ? { executeMessage: undefined, followUp: message } : {}), {
      async onMessagesAppended({ steering }) { receipts.push(steering) }
    })
    const writes = requests.filter(r => /\/(messages|execute)$/.test(r.url))
    expect(writes).toHaveLength(1)
    expect(writes[0]!.url).toEndWith('/messages')
    expect(writes[0]!.body).toMatchObject({
      messages: [{ client_message_id: message.id }], start: { idempotency_key: message.id }
    })
    expect(executeLine(requests).client_user_message_id).toBe(message.id)
    expect(receipts).toEqual([busy ? { status: 'delivered', reason: 'missed_turn', execution_id: 'exec-1' } : undefined])
  })
}

test('an unreadable or unknown append receipt cannot start a second turn', async () => {
  for (const body of ['{', 'null', '{"steering":false}', '{"steering":{"status":"unknown"}}']) {
    const { fetchFn, requests } = fakeApi()
    const api = options(async (url, init) =>
      String(url).endsWith('/messages') ? new Response(body) : fetchFn(url, init)
    )
    await expect(forwardToSessionApi(api, forwardInput(apiMessage('one command')))).rejects.toThrow(TypeError)
    expect(requests.some(request => request.url.endsWith('/execute'))).toBeFalse()
  }
})

test('disabled, confirmed and ambiguous uploads never issue a duplicate completion', async () => {
  const files = [{ id: 'att_' + 'b'.repeat(32), name: 'a<!here>.txt', mimetype: 'text/plain', size: 3 }]
  const calls: string[] = []
  const notices: unknown[] = []
  const thread = 'slack:T1:C1:123.456'
  let confirmed = true
  const settings = options(async (input, init) => {
    const path = new URL(String(input)).pathname
    calls.push(path)
    if (path.endsWith('chat.postMessage')) {
      notices.push(new URLSearchParams(String(init?.body)).get('text'))
      return Response.json({ ok: true, ts: '1.2' })
    }
    if (path.includes('/session/')) return new Response('abc', { headers: confirmed ? { 'x-slack-file-id': 'F12345678' } : {} })
    if (path.endsWith('files.getUploadURLExternal')) return Response.json({
      ok: true, file_id: 'F12345678', upload_url: 'https://files.slack.com/upload'
    })
    if (path.endsWith('files.completeUploadExternal')) return Response.json({ ok: true, files: [{ id: 'F87654321' }] })
    return new Response('ok')
  })
  await deliverReplyFiles({ ...settings, disableFiles: true }, thread, files)
  await deliverReplyFiles({ ...settings, complianceZdrEnclave: true }, thread, files)
  expect(calls).toHaveLength(0)
  await deliverReplyFiles(settings, thread, files)
  expect(calls).toHaveLength(1)
  confirmed = false
  await deliverReplyFiles(settings, thread, files)
  expect(calls).toHaveLength(6)
  expect(calls.filter(path => path.endsWith('files.completeUploadExternal'))).toHaveLength(1)
  expect(calls.at(-1)).toEndWith('chat.postMessage')
  expect(notices).toEqual(['I could not confirm the upload of a&lt;!here&gt;.txt. If it is missing here, ask me to send it again.'])
})

test('reply file uploads send alt_txt only for images and log sanitized failure reasons', async () => {
  const tickets: string[] = []
  const warnings: Array<{ message: string; fields?: Record<string, unknown> }> = []
  const thread = 'slack:T1:C1:123.456'
  const settings: SlackbotV2Options = {
    ...options(async (input, init) => {
      const path = new URL(String(input)).pathname
      if (path.includes('/session/') && init?.method !== 'POST') return new Response('abc')
      if (path.endsWith('files.getUploadURLExternal')) {
        const body = String(init?.body)
        tickets.push(body)
        if (body.includes('fail.pdf')) return Response.json({ ok: false, error: 'alt_txt_not_allowed' })
        return Response.json({ ok: true, file_id: 'F12345678', upload_url: 'https://files.slack.com/upload' })
      }
      if (path.endsWith('files.completeUploadExternal')) return Response.json({ ok: true, files: [{ id: 'F12345678' }] })
      return Response.json({ ok: true })
    }),
    logger: {
      debug() {}, info() {}, error() {},
      warn(message: string, fields?: Record<string, unknown>) { warnings.push({ message, fields }) }
    } as never
  }
  await deliverReplyFiles(settings, thread, [
    { id: 'att_' + '1'.repeat(32), name: 'chart.png', mimetype: 'image/png', size: 3, alt: 'Revenue chart' },
    { id: 'att_' + '2'.repeat(32), name: 'audit.pdf', mimetype: 'application/pdf', size: 3, alt: 'Audit PDF' },
    { id: 'att_' + '3'.repeat(32), name: 'fail.pdf', mimetype: 'application/pdf', size: 3, alt: 'Fail PDF' }
  ])
  expect(tickets).toEqual([
    'filename=chart.png&length=3&alt_txt=Revenue+chart',
    'filename=audit.pdf&length=3',
    'filename=fail.pdf&length=3'
  ])
  expect(warnings).toContainEqual({
    message: 'slackbotv2_reply_file_unconfirmed',
    fields: { file_id: 'att_' + '3'.repeat(32), reason: 'Invalid Slack upload ticket (alt_txt_not_allowed)' }
  })
})

describe('scheduled task cancellation', () => {
  const payload: SlackbotV2BlockActionPayload = {
    type: 'block_actions', action_id: 'centaur.schedule.cancel', value: 'tsk_A123',
    team_id: 'T1', user_id: 'U1', channel_id: 'C1', message_id: '123.1',
    thread_id: 'slack:C1:123.1', user_name: 'tester'
  }

  test('accepts only a disabled response for the exact clicked task', async () => {
    for (const data of [{ id: 'tsk_other', enabled: false }, { id: 'tsk_A123', enabled: true }, {}]) {
      await expect(dispatchSlackBlockAction(options(async () => Response.json({ data })), payload))
        .rejects.toThrow('invalid result')
    }
    expect(await dispatchSlackBlockAction(options(async (url, init) => {
      expect(String(url)).toBe('http://api.test/api/slack/scheduled-tasks/tsk_A123/cancel')
      expect(init?.method).toBe('POST')
      expect(JSON.parse(String(init?.body))).toEqual({ team_id: 'T1', user_id: 'U1', channel_id: 'C1' })
      return Response.json({ data: { id: 'tsk_A123', enabled: false } })
    }), payload)).toEqual({ outcome: 'cancelled' })
  })

  test('rejects malformed task IDs before making a request', async () => {
    const config = options(async () => { throw new Error('must not request') })
    for (const value of ['', 'tsk_x/other', '../tasks', 'task_A123']) {
      expect(await dispatchSlackBlockAction(config, { ...payload, value })).toEqual({ outcome: 'unavailable' })
    }
  })

  test('bounds a stalled cancellation response body', async () => {
    const config = {
      ...options(async () => new Response(new ReadableStream())),
      sessionApiTimeoutMs: 20
    }
    await expect(dispatchSlackBlockAction(config, payload)).rejects.toThrow('timed out')
  })
})

describe('native question deployment admission', () => {
  test('does not advertise buttons where fixed-owner admission rejects controls', async () => {
    for (const [threadId, admission, enabled] of [
      ['slack:C1:1700000000.000100', 'http://owner-gate', false],
      ['slack:C2:1700000000.000100', 'http://owner-gate', true],
      ['slack:C1:1700000000.000100', undefined, true]
    ] as const) {
      const { fetchFn, requests } = fakeApi()
      await forwardToSessionApi({ ...options(fetchFn), threadAdmissionUrl: admission,
        channelUserPolicy: { C1: { team_id: 'T1', allowed_user_ids: ['U1'] } }
      }, forwardInput(apiMessage('Choose a project', { threadId })))
      const execute = requests.find(request => request.url.endsWith('/execute'))!.body as JsonObject
      expect((execute.metadata as JsonObject).supports_user_input).toBe(enabled)
      expect((execute.metadata as JsonObject).supports_account_approval).toBe(enabled)
      expect(executeLine(requests).client_user_message_id).toBe(execute.idempotency_key)
      expect((executeLine(requests).trace_metadata as JsonObject).supports_user_input).toBe(enabled)
    }
  })

  test('a named bot decides from the Slack thread, not its slug-prefixed session key', async () => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi({ ...options(fetchFn), botSlug: 'ea', threadAdmissionUrl: 'http://owner-gate',
      channelUserPolicy: { C1: { team_id: 'T1', allowed_user_ids: ['U1'] } }
    }, forwardInput(apiMessage('Choose a project', { threadId: 'slack:C1:1700000000.000100' })))
    const execute = requests.find(request => request.url.endsWith('/execute'))!
    expect(execute.url).toContain(encodeURIComponent('slack:bot:ea:C1:1700000000.000100'))
    expect(((execute.body as JsonObject).metadata as JsonObject).supports_user_input).toBe(false)
    expect((executeLine(requests).trace_metadata as JsonObject).supports_user_input).toBe(false)
  })

  test('a named bot reads and answers questions under its own session key', async () => {
    const threadId = 'slack:C1:1700000000.000100'
    for (const [botSlug, key] of [['ea', 'slack:bot:ea:C1:1700000000.000100'], [undefined, threadId]] as const) {
      const calls: string[] = []
      const fetchFn = (async (input: RequestInfo | URL, init?: RequestInit) => {
        calls.push(`${init?.method ?? 'GET'} ${String(input)}`)
        return Response.json({ request_id: 'request-1', execution_id: 'exe-1' })
      }) as unknown as NonNullable<SlackbotV2Options['fetch']>
      const bot = { ...options(fetchFn), botSlug }
      const request = await getSessionUserInput(bot, threadId, 'request/1')
      await submitSessionUserInput(bot, threadId, request, {}, 'U1')
      const session = `http://api.test/api/session/${encodeURIComponent(key)}/user-input`
      expect(calls).toEqual([`GET ${session}/request%2F1`, `POST ${session}/request-1`])
    }
  })
})

describe('Claude prompt suggestion capability', () => {
  test('opts in only effective Claude executions in Agent-view DMs', async () => {
    for (const [enabled, agentView, harnessType, channel, expected] of [
      [true, true, 'claudecode', 'D1', true],
      [false, true, 'claudecode', 'D1', undefined],
      [true, false, 'claudecode', 'D1', undefined],
      [true, true, 'codex', 'D1', undefined],
      [true, true, 'claudecode', 'C1', undefined]
    ] as const) {
      const { fetchFn, requests } = fakeApi()
      const threadId = `slack:${channel}:1700000000.000100`
      await forwardToSessionApi({
        ...options(fetchFn), promptSuggestionsEnabled: enabled,
        agentViewEnabled: agentView, defaultHarnessType: harnessType
      }, forwardInput(apiMessage('Check the change', { threadId }), { metadataHarnessType: harnessType }))
      const execute = executeBody(requests)
      expect((execute.metadata as JsonObject).supports_prompt_suggestions).toBe(expected)
    }
  })
})

test('a Slack command has the same parts on a busy thread and an idle retry', async () => {
  const message = apiMessage('Use the updated amount')
  const deliver = async (busy: boolean) => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi(options(fetchFn), forwardInput(message, {
      executeMessage: busy ? undefined : message
    }))
    const row = requests.find(r => r.url.endsWith('/messages'))!.body as {
      messages: Array<{ parts: JsonValue[], metadata: JsonObject }>
    }
    return row.messages[0]!
  }
  const busy = await deliver(true)
  const idle = await deliver(false)
  expect(busy.parts).toEqual([{ type: 'text', text: 'Use the updated amount' }])
  expect(idle.parts).toEqual(busy.parts)
  for (const row of [busy, idle]) {
    expect(row.metadata.slack_user_id).toBe('U1')
    expect(row.metadata.slack_requester_context).toContain('# Requester Context')
  }
})

function executeBody(requests: RecordedRequest[]): Record<string, unknown> {
  const execute = requests.find(request => request.url.endsWith('/execute'))
  const command = requests.find(request => request.url.endsWith('/messages'))?.body as { start?: JsonObject } | undefined
  return (execute?.body ?? command?.start ?? {}) as Record<string, unknown>
}

function executeLine(requests: RecordedRequest[]): JsonObject {
  const inputLines = (executeBody(requests) as { input_lines: string[] }).input_lines
  return JSON.parse(inputLines[0]!) as JsonObject
}

function appendedTextParts(requests: RecordedRequest[]): string[] {
  const append = requests.find(request => request.url.endsWith('/messages'))
  const messages = ((append?.body as { messages?: Array<{ parts?: JsonValue[] }> }).messages ?? [])
  return messages.flatMap(message =>
    (message.parts ?? []).flatMap(part =>
      isJsonRecord(part) && part.type === 'text' && typeof part.text === 'string'
        ? [part.text]
        : []
    )
  )
}

function lineContent(line: JsonObject): JsonObject[] {
  const message = line.message
  if (!isJsonRecord(message)) return []
  return Array.isArray(message.content) ? message.content.filter(isJsonRecord) : []
}

function textPartIncludes(part: JsonObject, text: string): boolean {
  return typeof part.text === 'string' && part.text.includes(text)
}

function isJsonRecord(value: JsonValue | undefined): value is JsonObject {
  return Boolean(value && typeof value === 'object' && !Array.isArray(value))
}

describe('Slack home team resolution', () => {
  test('resolves the home team ID from auth.test', async () => {
    const realFetch = globalThis.fetch
    let request: Request | undefined
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      request = new Request(input, init)
      return Response.json({ ok: true, team_id: 'T_HOME' })
    }) as typeof fetch
    try {
      const teamId = await resolveSlackHomeTeamId({
        apiUrl: 'http://api.test',
        botToken: 'xoxb-test',
        signingSecret: 'secret',
        slackApiUrl: 'https://slack.test/api/'
      })

      expect(teamId).toBe('T_HOME')
      expect(request?.url).toBe('https://slack.test/api/auth.test')
      expect(request?.method).toBe('GET')
      expect(request?.headers.get('authorization')).toBe('Bearer xoxb-test')
    } finally {
      globalThis.fetch = realFetch
    }
  })

  test('rejects startup when auth.test cannot resolve a home team ID', async () => {
    const realFetch = globalThis.fetch
    globalThis.fetch = (async (_input: RequestInfo | URL, _init?: RequestInit) =>
      Response.json({ error: 'invalid_auth', ok: false }, { status: 401 })) as typeof fetch
    try {
      await expect(
        resolveSlackHomeTeamId({
          apiUrl: 'http://api.test',
          botToken: 'xoxb-test',
          signingSecret: 'secret',
          slackApiUrl: 'https://slack.test/api/'
        })
      ).rejects.toThrow('Slack auth.test failed to resolve the bot home team ID')
    } finally {
      globalThis.fetch = realFetch
    }
  })
})

describe('Slack home team API metadata', () => {
  test('exposes the home team ID throughout durable session requests', async () => {
    const { fetchFn, requests } = fakeApi()

    await forwardToSessionApi(
      { ...options(fetchFn), slackHomeTeamId: 'T_HOME' },
      forwardInput(apiMessage('hello'))
    )

    const create = requests.find(request => request.url.endsWith('.000100'))?.body as {
      metadata?: JsonObject
    }
    const append = requests.find(request => request.url.endsWith('/messages'))?.body as {
      messages?: Array<{ metadata?: JsonObject }>
    }
    const execute = executeBody(requests) as { metadata?: JsonObject }

    expect(create.metadata?.slack_home_team_id).toBe('T_HOME')
    expect(append.messages?.[0]?.metadata?.slack_home_team_id).toBe('T_HOME')
    expect(execute.metadata?.slack_home_team_id).toBe('T_HOME')
    expect(execute.metadata?.supports_user_input).toBe(true)
    expect(executeLine(requests).trace_metadata).toEqual(
      expect.objectContaining({ slack_home_team_id: 'T_HOME', supports_user_input: true })
    )
  })

  test('omits the home team ID when it is unavailable', async () => {
    const { fetchFn, requests } = fakeApi()

    await forwardToSessionApi(options(fetchFn), forwardInput(apiMessage('hello')))

    const create = requests.find(request => request.url.endsWith('.000100'))?.body as {
      metadata?: JsonObject
    }
    const execute = executeBody(requests) as { metadata?: JsonObject }

    expect(create.metadata?.slack_home_team_id).toBeUndefined()
    expect(execute.metadata?.slack_home_team_id).toBeUndefined()
  })
})

describe('session event streaming', () => {
  test('recognizes transport errors through their cause and preserves HTTP classifications', () => {
    for (const code of ['ECONNRESET', 'EPIPE', 'ETIMEDOUT', 'ECONNREFUSED', 'UND_ERR_SOCKET']) {
      expect(isRetryableEventStreamError(new Error('reading body', { cause: { code } }))).toBe(true)
    }
    expect(isRetryableSessionApiError(Object.assign(new Error('read'), { code: 'ECONNRESET' }))).toBe(false)
    expect(isRetryableEventStreamError({ name: 'SocketError' })).toBe(true)
    expect(isRetryableEventStreamError(new Error('premature EOF'))).toBe(true)
    const cycle = new Error('other error')
    cycle.cause = cycle
    expect(isRetryableEventStreamError(cycle)).toBe(false)
    expect(isRetryableEventStreamError(new SessionApiError({
      action: 'execute session', body: 'ECONNRESET', retryable: false, status: 409, statusText: 'Conflict'
    }))).toBe(false)
  })

  test('replays an incomplete SSE frame after EOF and retains the ready sandbox', async () => {
    const cursors: string[] = []
    const delivered: string[] = []
    const ids: number[] = []
    const stream = await openSessionEventStream(options(async input => {
      cursors.push(new URL(String(input)).searchParams.get('after_event_id')!)
      return new Response(cursors.length === 1
        ? 'id: 4\nevent: session.sandbox_ready\ndata: {"sandbox_id":"sbx-1"}\n\nid: 5\nevent: session.execution_completed\ndata: {"result'
        : 'id: 5\nevent: session.execution_completed\ndata: {"result_text":"done"}\n\n')
    }), {
      afterEventId: 3, executionId: 'exe-1', threadId: 'slack:C1:100.1',
      onEventId: id => ids.push(id),
      onInputDelivered: async receipt => {
        if ('sandboxId' in receipt) delivered.push(receipt.sandboxId)
      }
    })
    const events = []
    for await (const event of stream) events.push(event)
    expect(cursors).toEqual(['3', '4'])
    expect(ids).toEqual([4, 5])
    expect(delivered).toEqual(['sbx-1'])
    expect(events).toMatchObject([{ event: 'session.execution_completed', data: { result_text: 'done' } }])
  })

  test('cancels the response body when the consumer closes during a reconnect', async () => {
    const opening = Promise.withResolvers<void>()
    const response = Promise.withResolvers<Response>()
    let requests = 0
    let cancelled = false
    const stream = await openSessionEventStream(options(async () => {
      if (++requests === 1) return new Response('')
      opening.resolve()
      return response.promise
    }), {
      afterEventId: 0, executionId: 'exe-1', threadId: 'slack:C1:100.1', onEventId: () => {}
    })
    const iterator = stream[Symbol.asyncIterator]()
    const reading = iterator.next()
    await opening.promise
    const closing = iterator.return!()
    response.resolve(new Response(new ReadableStream({
      pull() { throw new Error('An abandoned response body was read') },
      cancel() { cancelled = true }
    }, { highWaterMark: 0 })))
    expect((await reading).done).toBe(true)
    await closing
    expect(cancelled).toBe(true)
    expect(requests).toBe(2)
  })

  test('passes activity summary and steering events through to the renderer source stream', async () => {
    const encoded = new TextEncoder().encode(
      [
        'id: 1',
        'event: session.activity_summary',
        'data: {"summary":"The agent is reading App Server events."}',
        '',
        'id: 2',
        'event: session.steering_delivered',
        'data: {"execution_id":"exec-1","input_line_count":1}',
        '',
        'id: 3',
        'event: session.execution_completed',
        'data: {"result_text":"done"}',
        '',
      ].join('\n') + '\n'
    )
    const fetchFn: SlackbotV2Options['fetch'] = async () =>
      new Response(
        new ReadableStream({
          start(controller) {
            controller.enqueue(encoded)
            controller.close()
          }
        }),
        { headers: { 'content-type': 'text/event-stream' } }
      )
    const seenEventIds: number[] = []

    const stream = await openSessionEventStream(options(fetchFn), {
      afterEventId: 0,
      executionId: 'exec-1',
      onEventId: eventId => seenEventIds.push(eventId),
      threadId: 'slack:C1:1700000000.000100'
    })
    const events = []
    for await (const event of stream) events.push(event)

    expect(events[0]).toEqual({
      data: { summary: 'The agent is reading App Server events.' },
      event: 'session.activity_summary',
      eventId: 1,
      eventKind: 'session.activity_summary'
    })
    expect(events[1]).toEqual({
      data: { execution_id: 'exec-1', input_line_count: 1 },
      event: 'session.steering_delivered',
      eventId: 2,
      eventKind: 'session.steering_delivered'
    })
    expect(events[2]).toMatchObject({
      event: 'session.execution_completed',
      eventId: 3,
      eventKind: 'session.execution_completed'
    })
    expect(seenEventIds).toEqual([1, 2, 3])
  })

  test('reports the execute input as delivered only once a turn succeeded in a ready sandbox', async () => {
    type Frame = [event: string, data: unknown]
    const sandboxReady: Frame = [
      'session.sandbox_ready',
      { execution_id: 'exec-1', sandbox_id: 'sbx-1' }
    ]
    const turnEnded = (status?: string): Frame => [
      'session.output.line',
      { method: 'turn/completed', params: { turn: { id: 'turn-1', ...(status ? { status } : {}) } } }
    ]
    const turnCompleted = turnEnded('completed')
    const run = async (frames: Frame[]) => {
      const encoded = new TextEncoder().encode(
        frames
          .flatMap(([event, data], index) => [
            `id: ${index + 1}`,
            `event: ${event}`,
            `data: ${JSON.stringify(data)}`,
            ''
          ])
          .join('\n') + '\n'
      )
      const fetchFn: SlackbotV2Options['fetch'] = async () =>
        new Response(
          new ReadableStream({
            start(controller) {
              controller.enqueue(encoded)
              controller.close()
            }
          }),
          { headers: { 'content-type': 'text/event-stream' } }
        )
      // What the caller saw, in order: each delivery report and each event.
      const seen: string[] = []
      const stream = await openSessionEventStream(options(fetchFn), {
        afterEventId: 0,
        executionId: 'exec-1',
        onEventId: () => undefined,
        onInputDelivered: async receipt => {
          if ('sandboxId' in receipt) seen.push(`delivered to ${receipt.sandboxId}`)
        },
        threadId: 'slack:C1:1700000000.000100'
      })
      for await (const event of stream) {
        seen.push(String((event as { event?: unknown }).event))
      }
      return seen
    }

    // The harness completed a turn on the input.
    expect(await run([sandboxReady, turnCompleted])).toEqual([
      'delivered to sbx-1',
      'session.output.line'
    ])
    expect(
      await run([
        sandboxReady,
        ['session.output.line', { type: 'turn.completed', turn: { id: 'turn-1', status: 'succeeded' } }]
      ])
    ).toEqual(['delivered to sbx-1', 'session.output.line'])
    expect(
      await run([
        ['session.user_message', { execution_id: 'exec-1', text: 'hi', steered: false }],
        sandboxReady,
        ['session.execution_completed', { result_text: 'done' }]
      ])
    ).toEqual(['delivered to sbx-1', 'session.execution_completed'])
    // The sandbox named is the one this execution ran in.
    expect(
      await run([
        sandboxReady,
        ['session.sandbox_ready', { execution_id: 'exec-1', sandbox_id: 'sbx-2' }],
        turnCompleted
      ])
    ).toEqual(['delivered to sbx-2', 'session.output.line'])

    // A ready sandbox was not yet given the input, and an accepted execution
    // can still fail or be cancelled before the harness reads it. A turn the
    // harness ended as failed or interrupted is one api-rs records as a
    // failed or cancelled execution, and a line that does not say how the
    // turn ended shows no success either.
    const endings: Frame[] = [
      ['session.execution_failed', { error: 'sandbox input dispatch failed' }],
      ['session.execution_cancelled', { status: 'cancelled' }],
      ['session.output.line', { method: 'error', params: { turnId: 'input', willRetry: false } }],
      turnEnded('failed'),
      turnEnded('interrupted'),
      turnEnded(),
      ['session.output.line', { type: 'turn.completed', turn: { id: 'turn-1', status: 'failed' } }]
    ]
    for (const ending of endings) {
      expect(await run([sandboxReady, ending])).toEqual([ending[0]])
    }
    // Without the sandbox's name nothing says where the input went.
    expect(await run([turnCompleted])).toEqual(['session.output.line'])
    expect(
      await run([['session.sandbox_ready', { execution_id: 'exec-1' }], turnCompleted])
    ).toEqual(['session.output.line'])
  })

  test('passes cancelled executions through without interruption wording', async () => {
    const encoded = new TextEncoder().encode(
      [
        'id: 1',
        'event: session.execution_cancelled',
        'data: {"status":"cancelled","reason":"turn_interrupted"}',
        '',
      ].join('\n') + '\n'
    )
    const fetchFn: SlackbotV2Options['fetch'] = async () =>
      new Response(
        new ReadableStream({
          start(controller) {
            controller.enqueue(encoded)
            controller.close()
          }
        }),
        { headers: { 'content-type': 'text/event-stream' } }
      )
    const seenEventIds: number[] = []

    const stream = await openSessionEventStream(options(fetchFn), {
      afterEventId: 0,
      executionId: 'exec-1',
      onEventId: eventId => seenEventIds.push(eventId),
      threadId: 'slack:C1:1700000000.000100'
    })
    const events = []
    for await (const event of stream) events.push(event)

    expect(events).toEqual([
      {
        data: { status: 'cancelled', reason: 'turn_interrupted' },
        event: 'session.execution_cancelled',
        eventId: 1,
        eventKind: 'session.execution_cancelled'
      }
    ])
    expect(seenEventIds).toEqual([1])
  })
})

describe('session interruption', () => {
  test('posts interruption reason to the thread interrupt endpoint', async () => {
    const { fetchFn, requests } = fakeApi()

    const response = await interruptSessionExecution(
      options(fetchFn),
      'slack:C1:1700000000.000100',
      'Interrupted from Slack by U1'
    )

    expect(response.interrupted).toBe(true)
    const interrupt = requests.find(request => request.url.endsWith('/interrupt'))
    expect(interrupt?.url).toBe(
      'http://api.test/api/session/slack%3AC1%3A1700000000.000100/interrupt'
    )
    expect(interrupt?.body).toEqual({ reason: 'Interrupted from Slack by U1' })
  })

  test('names the execution to stop when given one', async () => {
    const { fetchFn, requests } = fakeApi()

    await interruptSessionExecution(
      options(fetchFn),
      'slack:C1:1700000000.000100',
      'Interrupted from Slack',
      undefined,
      'exe-1'
    )

    expect(requests.at(-1)?.body).toEqual({
      execution_id: 'exe-1',
      reason: 'Interrupted from Slack'
    })
  })
})

describe('Slack display text fallback', () => {
  test('serializeMessage extracts raw Slack blocks when adapter text is empty', async () => {
    const raw = {
      blocks: [
        {
          text: { text: '*Alert:* <https://example.test/incident|prod down>', type: 'mrkdwn' },
          type: 'section'
        },
        {
          elements: [{ text: 'prd-centaur-na', type: 'mrkdwn' }],
          type: 'context'
        }
      ],
      team_id: 'T1'
    }
    const message = await serializeMessage({
      attachments: [],
      author: {
        fullName: 'Test User',
        isBot: false,
        isMe: false,
        userId: 'U1',
        userName: 'test'
      },
      id: '1700000000.000100',
      isMention: true,
      metadata: { dateSent: new Date('2026-06-10T00:00:00.000Z') },
      raw,
      text: '',
      threadId: 'slack:C1:1700000000.000100'
    } as unknown as Parameters<typeof serializeMessage>[0])

    expect(message.displayTextSource).toBe('raw_blocks')
    expect(message.displayText).toBe(
      '*Alert:* prod down (https://example.test/incident)\nprd-centaur-na'
    )
    expect(message.rawSlackBlockCount).toBe(2)
  })

  test('forwards raw Slack block text to session parts and Codex input', async () => {
    const { fetchFn, requests } = fakeApi()
    const message = apiMessage('', {
      raw: {
        blocks: [
          {
            text: { text: '*Alert:* API errors above threshold', type: 'mrkdwn' },
            type: 'section'
          },
          {
            fields: [
              { text: '*service*\ncodex-app-server', type: 'mrkdwn' },
              { text: '*sandbox*\nprd-centaur-na', type: 'mrkdwn' }
            ],
            type: 'section'
          }
        ]
      }
    })

    await forwardToSessionApi(options(fetchFn), forwardInput(message))

    const expected = '*Alert:* API errors above threshold\n*service*\ncodex-app-server\n*sandbox*\nprd-centaur-na'
    expect(appendedTextParts(requests)).toContain(expected)

    const line = executeLine(requests)
    expect(line.trace_metadata).toEqual(
      expect.objectContaining({
        slack_display_text_chars: expected.length,
        slack_raw_block_count: 2,
        slack_text_source: 'raw_blocks'
      })
    )
    expect(lineContent(line).at(-1)).toEqual({ type: 'text', text: expected })
  })

  test('includes thread IDs, and the upload tool only for agents that cannot attach', async () => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi(options(fetchFn), forwardInput(apiMessage('make an image')))

    const context = lineContent(executeLine(requests)).find(part =>
      typeof part.text === 'string' && part.text.includes('# Slack Session Context')
    )
    expect(context?.text).toContain('session_context.slack.channel_id: C1')
    expect(context?.text).toContain('session_context.slack.thread_ts: 1700000000.000100')
    expect(context?.text).toContain('thread_key: slack:C1:1700000000.000100')
    expect(context?.text).toContain('Only if centaur_execute has no attach argument')
    expect(context?.text).toContain('tools.slack.upload_file({ channel: "C1", thread_ts: "1700000000.000100"')
    expect(context?.text).toContain('Do not recover this destination with Slack search.')
  })

  test('names the Slack message that started the turn in the session context', async () => {
    const reply = fakeApi()
    await forwardToSessionApi(
      options(reply.fetchFn),
      forwardInput(apiMessage('file this', { id: '1700000123.000200' }))
    )
    const replyContext = lineContent(executeLine(reply.requests)).find(part =>
      typeof part.text === 'string' && part.text.includes('# Slack Session Context')
    )
    expect(replyContext?.text).toContain('session_context.slack.thread_ts: 1700000000.000100')
    expect(replyContext?.text).toContain('session_context.slack.message_ts: 1700000123.000200')

    // An id that is not a Slack timestamp is not offered as one.
    const other = fakeApi()
    await forwardToSessionApi(
      options(other.fetchFn),
      forwardInput(apiMessage('file this', { id: 'not-a-slack-ts' }))
    )
    const otherContext = lineContent(executeLine(other.requests)).find(part =>
      typeof part.text === 'string' && part.text.includes('# Slack Session Context')
    )
    expect(otherContext?.text).toContain('session_context.slack.thread_ts: 1700000000.000100')
    expect(otherContext?.text).not.toContain('session_context.slack.message_ts')
  })

  test('a large steering attachment keeps the file reference and marks the missing bytes', async () => {
    const { fetchFn, requests } = fakeApi()
    const message = apiMessage('check this chart', {
      attachments: [{
        dataBase64: 'A'.repeat(8 * 1024 * 1024),
        fileId: 'F123456789',
        mimeType: 'image/png',
        name: 'chart.png',
        type: 'image'
      }]
    })
    await forwardToSessionApi(options(fetchFn), forwardInput(message, { executeMessage: undefined }))
    const append = requests.find(request => request.url.endsWith('/messages'))?.body as {
      messages: Array<{ parts: JsonObject[] }>
    }
    const part = append.messages[0]?.parts.find(item => item.type === 'attachment')
    expect(part?.fileId).toBe('F123456789')
    expect(part?.dataBase64).toBeUndefined()
    expect(part?.dataBase64Omitted).toBeTruthy()
    expect(requests.some(request => request.url.endsWith('/execute'))).toBe(false)
  })

  test('a thread attachment the session already has is named in context and not sent', async () => {
    const { fetchFn, requests } = fakeApi()
    const provided = attachmentAlreadyProvided({
      mimeType: 'application/pdf',
      name: 'statement.pdf',
      size: 45 * 1024 * 1024,
      type: 'file',
      url: 'https://files.slack.com/files/statement.pdf'
    })
    const earlier = apiMessage('The statement is attached.', {
      attachments: [provided],
      id: '1700000000.000001',
      isMention: false
    })
    const current = apiMessage('what is the closing balance?', { id: '1700000000.000300' })

    await forwardToSessionApi(
      options(fetchFn),
      forwardInput(current, { executeContextMessages: [earlier, current] })
    )

    const lines = (executeBody(requests) as { input_lines: string[] }).input_lines
    expect(lines).toHaveLength(1)
    const content = lineContent(executeLine(requests))
    expect(content.some(part => part.type === 'attachment')).toBe(false)
    expect(JSON.stringify(content)).not.toContain('Earlier Slack thread attachment')
    const context = content.find(part =>
      typeof part.text === 'string' && part.text.includes('# Slack Thread Context')
    )
    expect(context?.text).toContain('The statement is attached.')
    expect(context?.text).toContain('name=statement.pdf')
    expect(context?.text).toContain(`content=${ATTACHMENT_ALREADY_PROVIDED}`)
  })

  test('only messages whose attachments the execute request carries in full count as given', async () => {
    const attachment = (fields: Partial<SlackbotV2ApiMessage['attachments'][number]>) => ({
      name: 'file.bin',
      type: 'file' as const,
      ...fields
    })
    const current = apiMessage('current', {
      attachments: [attachment({ fetchError: 'failed to fetch Slack file: 500' })],
      id: '1.9'
    })
    const context = [
      apiMessage('no attachments', { id: '1.1' }),
      apiMessage('sent', { attachments: [attachment({ dataBase64: 'AAAA' })], id: '1.2' }),
      apiMessage('named', {
        attachments: [attachmentAlreadyProvided({ name: 'old.bin', type: 'file' })],
        id: '1.3'
      }),
      apiMessage('failed', {
        attachments: [
          attachment({ dataBase64: 'AAAA' }),
          attachment({ fetchError: 'failed to fetch Slack file: 500' })
        ],
        id: '1.4'
      }),
      apiMessage('no bytes', { attachments: [attachment({})], id: '1.5' }),
      // The thread context's own copy of the current message, whose fetch
      // worked. The request sends `current` and leaves this copy out.
      { ...current, attachments: [attachment({ dataBase64: 'AAAA' })] }
    ]

    expect(messageIdsWithAttachmentsInExecuteInput(current, context)).toEqual(['1.2'])
    expect(messageIdsWithAttachmentsInExecuteInput(current)).toEqual([])
    const fetched = { ...current, attachments: [attachment({ dataBase64: 'BBBB' })] }
    expect(messageIdsWithAttachmentsInExecuteInput(fetched, context)).toEqual(['1.2', '1.9'])

    // A started execution is reported with the ids of the request it was
    // sent, when api-rs says that request is the one it runs.
    const { fetchFn, requests } = fakeApi({ executeCreated: true })
    const started: string[][] = []
    const callbacks = {
      onExecutionStarted: async (_execution: unknown, attachmentMessageIds: string[]) => {
        started.push(attachmentMessageIds)
      }
    }
    await forwardToSessionApi(
      options(fetchFn),
      forwardInput(current, { executeContextMessages: context }),
      callbacks
    )
    expect(started).toEqual([['1.2']])
    // An execution api-rs already had for the message runs the request it
    // persisted then, and an api-rs that does not say may have had one.
    for (const executeCreated of [false, undefined]) {
      await forwardToSessionApi(
        options(fakeApi({ executeCreated }).fetchFn),
        forwardInput(current, { executeContextMessages: context }),
        callbacks
      )
    }
    expect(started).toEqual([['1.2'], [], []])
    const carried = lineContent(executeLine(requests)).filter(part => part.type === 'attachment')
    expect(carried.map(part => part.dataBase64)).toEqual(['AAAA', 'AAAA'])
    expect(JSON.stringify(lineContent(executeLine(requests)))).toContain(
      'fetch_error=failed to fetch Slack file: 500'
    )
  })

  test('an attachment a new sandbox was not given is not described as saved there', () => {
    const sent = { dataBase64: 'AAAA', name: 'new.bin', type: 'file' as const }
    const messages = [
      apiMessage('named', {
        attachments: [attachmentAlreadyProvided({ name: 'old.bin', type: 'file' })],
        id: '1.1'
      }),
      apiMessage('sent', { attachments: [sent], id: '1.2' })
    ]
    expect(namesProvidedAttachments(messages)).toBe(true)
    // The name says where the file was saved without saying it is still there.
    expect(ATTACHMENT_ALREADY_PROVIDED).toContain('If it is not there')

    const notGiven = withoutProvidedAttachments(messages)
    expect(namesProvidedAttachments(notGiven)).toBe(false)
    expect(notGiven[0]!.attachments).toEqual([
      expect.objectContaining({
        dataBase64Omitted: ATTACHMENT_NOT_FETCHED_FOR_SANDBOX,
        name: 'old.bin'
      })
    ])
    expect(notGiven[1]!.attachments).toEqual([sent])
    expect(messageIdsWithAttachmentsInExecuteInput(apiMessage('now', { id: '1.3' }), notGiven))
      .toEqual(['1.2'])
  })

  test('reports only a sandbox api-rs found still there as the session\'s', async () => {
    const sandboxIds: Array<string | undefined> = []
    for (const body of [
      { harness_type: 'codex', reusable_sandbox_id: 'sbx-1', sandbox_id: 'sbx-1' },
      // The session's last assignment alone may be a sandbox that is gone,
      // which the next execution replaces.
      { harness_type: 'codex', sandbox_id: 'sbx-1' },
      { harness_type: 'codex', sandbox_id: null },
      { harness_type: 'codex' }
    ]) {
      const { fetchFn } = fakeApi({ createSession: [{ body, status: 200 }] })
      await forwardToSessionApi(options(fetchFn), forwardInput(apiMessage('hello')), {
        onSessionCreated: async outcome => {
          sandboxIds.push(outcome.sandboxId)
        }
      })
    }
    expect(sandboxIds).toEqual(['sbx-1', undefined, undefined, undefined])
  })

  test('asks api-rs about the sandbox only for a turn that leaves attachments out for it', async () => {
    const createBody = (requests: RecordedRequest[]) =>
      requests.find(request => /\/api\/session\/[^/]+$/.test(request.url))?.body as Record<
        string,
        unknown
      >
    const current = apiMessage('what is the closing balance?', { id: '1700000000.000300' })
    const earlier = (attachment: SlackbotV2ApiMessage['attachments'][number]) =>
      apiMessage('The statement is attached.', {
        attachments: [attachment],
        id: '1700000000.000001',
        isMention: false
      })

    const named = fakeApi()
    await forwardToSessionApi(
      options(named.fetchFn),
      forwardInput(current, {
        executeContextMessages: [
          earlier(attachmentAlreadyProvided({ name: 'statement.pdf', type: 'file' })),
          current
        ]
      })
    )
    expect(createBody(named.requests).check_sandbox).toBe(true)

    // A turn that sends every attachment it names depends on no sandbox.
    const sent = fakeApi()
    await forwardToSessionApi(
      options(sent.fetchFn),
      forwardInput(current, {
        executeContextMessages: [
          earlier({ dataBase64: 'AAAA', name: 'statement.pdf', type: 'file' }),
          current
        ]
      })
    )
    expect(createBody(sent.requests)).not.toHaveProperty('check_sandbox')
  })

  test('uses SLACKBOTV2_CODE_MODE_UPLOAD_TOOL when configured and falls back on invalid values', async () => {
    const previous = process.env.SLACKBOTV2_CODE_MODE_UPLOAD_TOOL
    try {
      process.env.SLACKBOTV2_CODE_MODE_UPLOAD_TOOL = 'tools.fineas_slack.upload'
      const custom = fakeApi()
      await forwardToSessionApi(options(custom.fetchFn), forwardInput(apiMessage('make an image')))
      const customContext = lineContent(executeLine(custom.requests)).find(part =>
        typeof part.text === 'string' && part.text.includes('# Slack Session Context')
      )
      expect(customContext?.text).toContain(
        'upload files with Code Mode: tools.fineas_slack.upload({ channel: "C1", thread_ts: "1700000000.000100"'
      )
      expect(customContext?.text).not.toContain('tools.slack.upload_file(')

      process.env.SLACKBOTV2_CODE_MODE_UPLOAD_TOOL = 'tools.bad;injection()'
      const invalid = fakeApi()
      await forwardToSessionApi(options(invalid.fetchFn), forwardInput(apiMessage('make an image')))
      const invalidContext = lineContent(executeLine(invalid.requests)).find(part =>
        typeof part.text === 'string' && part.text.includes('# Slack Session Context')
      )
      expect(invalidContext?.text).toContain(
        'upload files with Code Mode: tools.slack.upload_file({ channel: "C1", thread_ts: "1700000000.000100"'
      )
    } finally {
      if (previous === undefined) {
        delete process.env.SLACKBOTV2_CODE_MODE_UPLOAD_TOOL
      } else {
        process.env.SLACKBOTV2_CODE_MODE_UPLOAD_TOOL = previous
      }
    }
  })

  test('includes team id for team-qualified Slack thread keys', async () => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi(
      options(fetchFn),
      forwardInput(apiMessage('make an image', { threadId: 'slack:T1:C1:1700000000.000100' }))
    )

    const context = lineContent(executeLine(requests)).find(part =>
      typeof part.text === 'string' && part.text.includes('# Slack Session Context')
    )
    expect(context?.text).toContain('session_context.slack.team_id: T1')
    expect(context?.text).toContain('session_context.slack.channel_id: C1')
    expect(context?.text).toContain('session_context.slack.thread_ts: 1700000000.000100')
    expect(context?.text).toContain('thread_key: slack:T1:C1:1700000000.000100')
  })

  test('uses raw Slack block text in prior thread context instead of no text', async () => {
    const { fetchFn, requests } = fakeApi()
    const root = apiMessage('', {
      id: '1700000000.000001',
      isMention: false,
      raw: {
        blocks: [
          {
            text: { text: 'Incident: queue stalled in prd-centaur-na', type: 'mrkdwn' },
            type: 'section'
          }
        ]
      }
    })
    const current = apiMessage('investigate', { id: '1700000000.000002' })

    await forwardToSessionApi(
      options(fetchFn),
      forwardInput(current, {
        executeContextMessages: [root, current],
        messages: [root, current]
      })
    )

    const context = lineContent(executeLine(requests)).find(part =>
      typeof part.text === 'string' && part.text.includes('# Slack Thread Context')
    )
    expect(context?.text).toContain('Incident: queue stalled in prd-centaur-na')
    expect(context?.text).not.toContain('[no text]')
  })

  test('falls back to raw Slack attachment text when blocks are absent', async () => {
    const { fetchFn, requests } = fakeApi()
    const message = apiMessage('', {
      raw: {
        attachments: [
          {
            fallback: 'Monitor alert fired',
            fields: [
              { title: 'Service', value: 'centaur-api-rs' },
              { title: 'Cluster', value: 'prd-centaur-na' }
            ],
            title: 'High error rate'
          }
        ]
      }
    })

    await forwardToSessionApi(options(fetchFn), forwardInput(message))

    const expected = 'Monitor alert fired\nHigh error rate\nService\ncentaur-api-rs\nCluster\nprd-centaur-na'
    expect(appendedTextParts(requests)).toContain(expected)
    const line = executeLine(requests)
    expect(line.trace_metadata).toEqual(
      expect.objectContaining({
        slack_raw_attachment_count: 1,
        slack_text_source: 'raw_attachments'
      })
    )
    expect(lineContent(line).at(-1)).toEqual({ type: 'text', text: expected })
  })

  test('forwards hidden Slack message links with non-empty adapter text', async () => {
    const { fetchFn, requests } = fakeApi()
    const slackUrl = 'https://acme.slack.com/archives/C1234567890/p1700000000000100'
    const serialized = await serializeMessage({
      attachments: [],
      author: {
        fullName: 'Test User',
        isBot: false,
        isMe: false,
        userId: 'U1',
        userName: 'test'
      },
      id: '1700000000.000100',
      isMention: true,
      links: [],
      metadata: { dateSent: new Date('2026-06-10T00:00:00.000Z') },
      raw: {
        blocks: [
          {
            elements: [
              {
                elements: [
                  { text: 'continue', type: 'text' },
                  { text: 'source thread', type: 'link', url: slackUrl }
                ],
                type: 'rich_text_section'
              }
            ],
            type: 'rich_text'
          }
        ],
        team_id: 'T1'
      },
      text: 'continue',
      threadId: 'slack:C1:1700000000.000100'
    } as unknown as Parameters<typeof serializeMessage>[0])

    await forwardToSessionApi(options(fetchFn), forwardInput(serialized))

    expect(serialized.links).toEqual([{ isSlackMessage: true, url: slackUrl }])
    const expected = [
      'continue',
      '',
      'Links included in the Slack message:',
      'If the request is context-dependent, inspect linked Slack message/thread links before responding.',
      `- Slack message/thread: ${slackUrl}`
    ].join('\n')
    expect(appendedTextParts(requests)).toContain(expected)

    const line = executeLine(requests)
    expect(line.trace_metadata).toEqual(
      expect.objectContaining({
        slack_link_count: 1,
        slack_text_source: 'text'
      })
    )
    expect(lineContent(line).at(-1)).toEqual({ type: 'text', text: expected })
  })

  test('does not duplicate links already visible in Slack text', async () => {
    const { fetchFn, requests } = fakeApi()
    const slackUrl = 'https://acme.slack.com/archives/C1234567890/p1700000000000100'
    const message = apiMessage(`continue (${slackUrl})`, {
      links: [{ isSlackMessage: true, url: slackUrl }]
    })

    await forwardToSessionApi(options(fetchFn), forwardInput(message))

    expect(appendedTextParts(requests)).toContain(`continue (${slackUrl})`)
    expect(appendedTextParts(requests).join('\n')).not.toContain('Links included in the Slack message')
  })
})

describe('Slack attachment serialization', () => {
  test('records timeout errors when attachment fetchData hangs', async () => {
    const fetchFn = (async () => Response.json({ ok: true })) as SlackbotV2Options['fetch']
    const startedAt = Date.now()
    const attachment = await serializeAttachment(
      {
        fetchData: () => new Promise<Buffer>(() => undefined),
        name: 'hung.txt',
        type: 'file'
      } as Parameters<typeof serializeAttachment>[0],
      { ...options(fetchFn), slackApiTimeoutMs: 25 }
    )

    expect(Date.now() - startedAt).toBeLessThan(500)
    expect(attachment.fetchError).toBe('fetch Slack attachment timed out after 25ms')
  })

  test('trusts only Slack file origins', () => {
    for (const url of [
      'https://files.slack.com/files-pri/T1-F1/download/a.png',
      'https://files.slack-gov.com/files-pri/T1-F1/a.png'
    ]) {
      expect(isSlackFileUrl(url), url).toBe(true)
    }
    for (const url of [
      'https://slack.com/api/auth.test',
      'https://slack.com/files/a.png',
      'http://slack.test/files/a.png',
      'https://files.example/a.png',
      'https://files.slack.com.example/a.png',
      'https://files.slack.com@files.example/a.png',
      'http://files.slack.com/a.png',
      'not a url'
    ]) {
      expect(isSlackFileUrl(url), url).toBe(false)
    }
  })

  test('sends the bot token only to Slack-hosted raw event files', async () => {
    const requests: { authorization: string | null; url: string }[] = []
    const fetchFn = (async (input, init) => {
      requests.push({
        authorization: new Headers(init?.headers).get('authorization'),
        url: String(input)
      })
      return new Response('file-bytes')
    }) as SlackbotV2Options['fetch']
    const slackFileUrl = 'https://files.slack.com/files-pri/T1-F1/download/slack.png'

    const message = await serializeMessage(
      {
        attachments: [],
        author: {
          fullName: 'Test User',
          isBot: false,
          isMe: false,
          userId: 'U1',
          userName: 'test'
        },
        id: '1700000000.000100',
        isMention: true,
        links: [],
        metadata: { dateSent: new Date('2026-06-10T00:00:00.000Z') },
        raw: {
          files: [
            { id: 'F1', mimetype: 'image/png', name: 'slack.png', url_private_download: slackFileUrl },
            {
              id: 'F2',
              mimetype: 'image/png',
              name: 'elsewhere.png',
              url_private_download: 'https://files.example/elsewhere.png'
            }
          ],
          team_id: 'T1',
          text: 'see attached'
        },
        text: 'see attached',
        threadId: 'slack:C1:1700000000.000100'
      } as unknown as Parameters<typeof serializeMessage>[0],
      options(fetchFn)
    )

    expect(requests).toEqual([{ authorization: 'Bearer xoxb-test', url: slackFileUrl }])
    expect(message.attachments).toEqual([
      expect.objectContaining({
        dataBase64: Buffer.from('file-bytes').toString('base64'),
        name: 'slack.png'
      }),
      expect.objectContaining({ fetchError: NON_SLACK_FILE_URL_ERROR, name: 'elsewhere.png' })
    ])
    expect(message.attachments[1]).not.toHaveProperty('dataBase64')
  })
})

describe('forwardToSessionApi generative UI note', () => {
  const cardNotes = (requests: RecordedRequest[]) =>
    lineContent(executeLine(requests)).filter(part =>
      textPartIncludes(part, '# Slack card (generative UI)')
    )

  test('puts the note right before the user text when the turn carries one', async () => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi(
      { ...options(fetchFn), generativeUi: { enabled: true, limits: { tables: 1, charts: 2 } } },
      forwardInput(apiMessage('summarize the close'), {
        generativeUiNote: generativeUiTurnNote({ tables: 1, charts: 2 })
      })
    )
    const notes = cardNotes(requests)
    expect(notes).toHaveLength(1)
    const text = String(notes[0]!.text)
    expect(text).toContain('tagged json-render')
    expect(text).toContain('- Table:')
    expect(text).toContain('tables: 1, charts: 2')
    const content = lineContent(executeLine(requests))
    const noteIndex = content.findIndex(part => textPartIncludes(part, '# Slack card (generative UI)'))
    expect(noteIndex).toBe(content.length - 2)
    expect(textPartIncludes(content[content.length - 1]!, 'summarize the close')).toBe(true)
  })

  test('sends no note when the turn does not carry one, even with the flag on', async () => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi(
      { ...options(fetchFn), generativeUi: { enabled: true } },
      forwardInput(apiMessage('summarize the close'))
    )
    expect(cardNotes(requests)).toHaveLength(0)
  })
})

describe('forwardToSessionApi overrides', () => {
  test('includes provider override on the execute input line', async () => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi(
      options(fetchFn),
      forwardInput(apiMessage('review this'), {
        model: 'custom-model',
        provider: 'responses'
      })
    )
    const execute = requests.find(request => request.url.endsWith('/execute'))
    const line = JSON.parse((execute?.body as { input_lines: string[] }).input_lines[0]!)
    expect(line.model).toBe('custom-model')
    expect(line.provider).toBe('responses')
  })

  test('omits provider field when no override is set', async () => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi(options(fetchFn), forwardInput(apiMessage('hi')))
    const execute = requests.find(request => request.url.endsWith('/execute'))
    const line = JSON.parse((execute?.body as { input_lines: string[] }).input_lines[0]!)
    expect('provider' in line).toBe(false)
  })

  test('includes default idle timeout on execute requests', async () => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi(options(fetchFn), forwardInput(apiMessage('hi')))
    expect(executeBody(requests).idle_timeout_ms).toBe(DEFAULT_SESSION_IDLE_TIMEOUT_MS)
  })

  test('caps default idle timeout to max duration on execute requests', async () => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi(
      { ...options(fetchFn), maxDurationMs: 60_000 },
      forwardInput(apiMessage('hi'))
    )
    expect(executeBody(requests).idle_timeout_ms).toBe(60_000)
    expect(executeBody(requests).max_duration_ms).toBe(60_000)
  })

  test('allows idle timeout override on execute requests', async () => {
    const { fetchFn, requests } = fakeApi()
    await forwardToSessionApi(
      { ...options(fetchFn), idleTimeoutMs: 12_345 },
      forwardInput(apiMessage('hi'))
    )
    expect(executeBody(requests).idle_timeout_ms).toBe(12_345)
  })

  test('retries session creation with existing harness on 409 conflict', async () => {
    const { fetchFn, requests } = fakeApi({
      createSession: [
        {
          body: {
            code: 'harness_conflict',
            error:
              'session slack:C1:1700000000.000100 already exists with harness_type codex, requested claudecode',
            existing_harness: 'codex',
            ok: false,
            requested_harness: 'claudecode'
          },
          status: 409
        },
        { status: 200 }
      ]
    })
    await forwardToSessionApi(
      options(fetchFn),
      forwardInput(apiMessage('review this'), { harnessType: 'claudecode' })
    )
    const creates = requests.filter(request => request.url.endsWith('.000100'))
    expect(creates.map(request => (request.body as { harness_type: string }).harness_type)).toEqual(
      ['claudecode', 'codex']
    )
    expect(requests.some(request => request.url.endsWith('/execute'))).toBe(true)
  })

  test('recovers existing harness from the error message when fields are absent', async () => {
    const { fetchFn, requests } = fakeApi({
      createSession: [
        {
          body: {
            error:
              'session slack:C1:1700000000.000100 already exists with harness_type amp, requested codex',
            ok: false
          },
          status: 409
        },
        { status: 200 }
      ]
    })
    await forwardToSessionApi(options(fetchFn), forwardInput(apiMessage('hi')))
    const creates = requests.filter(request => request.url.endsWith('.000100'))
    expect(creates.map(request => request.body)).toEqual([
      expect.objectContaining({ default_harness_type: 'codex' }),
      expect.objectContaining({ harness_type: 'amp' })
    ])
  })

  for (const harness of [undefined, 'claudecode', 'codex']) {
    test(`requires the API to confirm Nanocode before appending or executing (received ${harness})`, async () => {
      const { fetchFn, requests } = fakeApi({
        createSession: [{ status: 200, body: { harness_type: harness } }]
      })
      await expect(forwardToSessionApi(
        { ...options(fetchFn), defaultHarnessType: 'nanocode', enabledHarnesses: ['nanocode'] },
        forwardInput(apiMessage('hi'))
      )).rejects.toThrow(/harness/i)
      expect(requests).toHaveLength(1)
      expect(requests[0]!.body).toMatchObject({ default_harness_type: 'nanocode' })
    })
  }

  for (const harnessType of [undefined, 'nanocode']) {
    test(`never restarts a retired thread on a single harness (${harnessType ?? 'implicit'})`, async () => {
      const { fetchFn, requests } = fakeApi({
        createSession: [{
          body: { error: 'session slack:C1:1700000000.000100 already exists with harness_type claudecode, requested nanocode' },
          status: 409
        }]
      })
      await expect(forwardToSessionApi(
        { ...options(fetchFn), defaultHarnessType: 'nanocode', enabledHarnesses: ['nanocode'] },
        forwardInput(apiMessage('hi'), { harnessType })
      )).rejects.toMatchObject({ status: 409, retryable: false })
      expect(requests).toHaveLength(1)
      expect(requests[0]!.body).toMatchObject(harnessType
        ? { harness_type: 'nanocode', on_harness_conflict: 'reject' }
        : { default_harness_type: 'nanocode' })
      expect(requests[0]!.body).not.toHaveProperty('on_harness_conflict', 'restart')
    })
  }

  test('restarts an existing disabled harness instead of routing back to it on conflict', async () => {
    const { fetchFn, requests } = fakeApi({
      createSession: [
        {
          body: {
            error: 'session slack:C1:1700000000.000100 already exists with harness_type amp, requested codex',
            ok: false
          },
          status: 409
        },
        { status: 200 }
      ]
    })
    await forwardToSessionApi(
      { ...options(fetchFn), enabledHarnesses: ['codex', 'claudecode'] },
      forwardInput(apiMessage('hi'))
    )
    const creates = requests.filter(request => request.url.endsWith('.000100'))
    expect(creates.map(request => request.body)).toEqual([
      expect.objectContaining({ default_harness_type: 'codex' }),
      expect.objectContaining({ harness_type: 'codex', on_harness_conflict: 'restart' })
    ])
    expect(requests.some(request => request.url.endsWith('/execute'))).toBe(true)
  })

  test('rejects disabled harnesses before making any session API requests', async () => {
    const { fetchFn, requests } = fakeApi()
    await expect(forwardToSessionApi(
      { ...options(fetchFn), enabledHarnesses: ['codex'] },
      forwardInput(apiMessage('hi'), { harnessType: 'amp' })
    )).rejects.toThrow('Harness amp is not enabled for this deployment')
    expect(requests).toEqual([])
  })

  test('does not execute when the API resolves a disabled harness', async () => {
    const { fetchFn, requests } = fakeApi({
      createSession: [{ status: 200, body: { harness_type: 'amp' } }]
    })
    await expect(forwardToSessionApi(
      { ...options(fetchFn), enabledHarnesses: ['codex'] },
      forwardInput(apiMessage('hi'))
    )).rejects.toThrow('Harness amp is not enabled for this deployment')
    expect(requests.some(request => request.url.endsWith('/execute'))).toBe(false)
  })

  test('surfaces non-conflict create failures', async () => {
    const { fetchFn } = fakeApi({
      createSession: [{ body: { error: 'boom', ok: false }, status: 500 }]
    })
    await expect(
      forwardToSessionApi(options(fetchFn), forwardInput(apiMessage('hi')))
    ).rejects.toThrow('create session failed: 500')
  })

  test('times out when session creation never settles', async () => {
    const fetchFn = (() => new Promise<Response>(() => undefined)) as SlackbotV2Options['fetch']
    await expect(
      forwardToSessionApi(
        { ...options(fetchFn), sessionApiTimeoutMs: 25 },
        forwardInput(apiMessage('hi'))
      )
    ).rejects.toThrow('create session timed out after 25ms')
  })
})

describe('forwardToSessionApi harness restart', () => {
  test('harness_switched response fires onSessionRestarted and prepends the preamble', async () => {
    const { fetchFn, requests } = fakeApi({
      createSession: [{ body: { ok: true, harness_switched: true }, status: 200 }]
    })
    const message = apiMessage('continue with codex')
    const input = forwardInput(message, { harnessType: 'codex' })
    let restarted = false
    await forwardToSessionApi(options(fetchFn), input, {
      onSessionRestarted: async () => {
        restarted = true
        input.contextPreamble = harnessRestartPreamble(
          [
            { ...message, id: '1700000000.000001', text: 'earlier question' },
            {
              ...message,
              author: { ...message.author, isMe: true, userName: 'centaur' },
              id: '1700000000.000002',
              text: 'earlier answer'
            },
            message
          ],
          message.id
        )
      }
    })
    expect(restarted).toBe(true)
    const execute = requests.find(request => request.url.endsWith('/execute'))
    const line = JSON.parse((execute?.body as { input_lines: string[] }).input_lines[0]!)
    const content = lineContent(line)
    const requesterContext = content.find(part => textPartIncludes(part, '# Requester Context'))
    const preamble = content.find(part =>
      textPartIncludes(part, 'restarted on a different agent harness')
    )
    const current = content.at(-1)
    expect(requesterContext?.type).toBe('text')
    expect(requesterContext?.text).toContain('# Requester Context')
    expect(requesterContext?.text).not.toContain('restarted on a different agent harness')
    expect(preamble?.type).toBe('text')
    expect(preamble?.text).toContain('restarted on a different agent harness')
    expect(preamble?.text).toContain('[test]: earlier question')
    expect(preamble?.text).toContain('[assistant]: earlier answer')
    expect(preamble?.text).not.toContain('continue with codex')
    expect(current).toEqual({ type: 'text', text: 'continue with codex' })
  })

  test('no restart leaves the execute line without a preamble', async () => {
    const { fetchFn, requests } = fakeApi()
    const input = forwardInput(apiMessage('plain message'), { harnessType: 'codex' })
    let restarted = false
    await forwardToSessionApi(options(fetchFn), input, {
      onSessionRestarted: async () => {
        restarted = true
      }
    })
    expect(restarted).toBe(false)
    const execute = requests.find(request => request.url.endsWith('/execute'))
    const line = JSON.parse((execute?.body as { input_lines: string[] }).input_lines[0]!)
    const requesterContext = lineContent(line).find(part =>
      textPartIncludes(part, '# Requester Context')
    )
    expect(requesterContext?.text).toContain('# Requester Context')
    expect(requesterContext?.text).not.toContain('restarted on a different agent harness')
    expect(line.message.content.at(-1)).toEqual({ type: 'text', text: 'plain message' })
  })
})

test('fingerprints Slack edits independently of webhook text normalization', () => {
  const raw = { text: '<@U1> hello', blocks: [{ type: 'section', text: 'hello' }] }
  const original = slackTextVersion(apiMessage('hello', { raw }))
  expect(slackTextVersion(apiMessage('@test hello', { raw }))).toBe(original)
  expect(slackTextVersion(apiMessage('hello', { raw: { ...raw, edited: { ts: '1700000001.000001' } } })))
    .not.toBe(original)
  expect(slackTextVersion(apiMessage('hello', { raw: { ...raw, blocks: [] } }))).not.toBe(original)
})

describe('harnessRestartPreamble', () => {
  const base = apiMessage('current')

  test('returns undefined when there is no prior history', () => {
    expect(harnessRestartPreamble([base], base.id)).toBeUndefined()
  })

  test('truncates very long transcripts from the front', () => {
    const history = [
      { ...base, id: 'old.1', text: 'x'.repeat(30_000) },
      { ...base, id: 'old.2', text: 'most recent line' },
      base
    ]
    const versions = {}
    const preamble = harnessRestartPreamble(history, base.id, versions)!
    expect(versions).toEqual({})
    expect(preamble).toContain('…(earlier messages truncated)')
    expect(preamble).toContain('most recent line')
    expect(preamble.length).toBeLessThan(26_000)
  })
})

describe('session principal display name', () => {
  function slackOptions(fetchFn: SlackbotV2Options['fetch']): SlackbotV2Options {
    return {
      apiUrl: 'http://api.test',
      botToken: 'xoxb-test',
      fetch: fetchFn,
      signingSecret: 'secret',
      // A slackApiUrl is required for the bot to make real Slack API calls
      // (channel/profile lookups); without it those lookups are skipped.
      slackApiUrl: 'http://slack.test/api/'
    }
  }

	  function createBody(requests: RecordedRequest[]): {
	    metadata?: {
	      slack_channel_id?: string
	      slack_conversation_name?: string
	      slack_team_id?: string
	      slack_user_email?: string
      slack_user_id?: string
    }
	  } {
	    return (requests.find(request => request.url.endsWith('.000100'))?.body ?? {}) as {
	      metadata?: {
	        slack_channel_id?: string
	        slack_conversation_name?: string
	        slack_team_id?: string
	        slack_user_email?: string
        slack_user_id?: string
      }
    }
  }

  // slackApiGet uses the global fetch (not options.fetch), so Slack lookups are
  // stubbed by swapping globalThis.fetch for the duration of the run; the
  // session API itself still goes through the injected options.fetch.
  async function withSlackStub(
    stub: (url: string) => Promise<Response> | Response,
    run: () => Promise<void>
  ): Promise<void> {
    const realFetch = globalThis.fetch
    globalThis.fetch = (async (input: RequestInfo | URL) =>
      stub(String(input))) as typeof fetch
    clearConversationNameCacheForTests()
    clearRequesterIdentityCacheForTests()
    try {
      await run()
    } finally {
      globalThis.fetch = realFetch
    }
  }

  test.each([
    ['T_HOME', { slack_team_id: 'T_HOME' }],
    ['T_PARTNER', { slack_team_id: 'T_PARTNER' }],
    [undefined, {}]
  ])('names who asked to stop with their verified team %s', async (team, verified) => {
    const { fetchFn, requests } = fakeApi()
    await withSlackStub(
      () => Response.json(team ? { ok: true, user: { team_id: team } } : { ok: false }),
      async () => {
        await interruptSessionExecution(
          { ...slackOptions(fetchFn), slackHomeTeamId: 'T_HOME' },
          'slack:C1:1700000000.000100',
          'Interrupted from Slack by U1',
          'U1'
        )
      }
    )
    expect(requests.at(-1)?.body).toEqual({
      metadata: { slack_home_team_id: 'T_HOME', slack_user_id: 'U1', ...verified },
      reason: 'Interrupted from Slack by U1'
    })
  })

  test('continues creating the session when the channel lookup never settles', async () => {
    const { fetchFn, requests } = fakeApi()
    let slackCalls = 0
    await withSlackStub(
      url => {
        if (url.includes('conversations.info')) {
          slackCalls += 1
          return new Promise<Response>(() => undefined)
        }
        return Response.json({ ok: true })
      },
      async () => {
        await forwardToSessionApi(
          { ...slackOptions(fetchFn), slackApiTimeoutMs: 25 },
          forwardInput(apiMessage('hi'))
        )
      }
    )
    expect(slackCalls).toBe(1)
    expect('slack_conversation_name' in (createBody(requests).metadata ?? {})).toBe(false)
    expect(requests.some(request => request.url.endsWith('/execute'))).toBe(true)
  })

  test('DM metadata falls back to the event team when the profile lookup fails', async () => {
    const { fetchFn, requests } = fakeApi()
    const dm = apiMessage('hi')
    dm.threadId = 'slack:D9:1700000000.000100'
    dm.raw = { channel: 'D9', team: 'THOST' }
    dm.teamId = 'THOST'
    await withSlackStub(
      () => Response.json({ error: 'user_not_found', ok: false }),
      async () => {
        await forwardToSessionApi(
          { ...slackOptions(fetchFn), slackHomeTeamId: 'THOST' },
          forwardInput(dm)
        )
      }
    )
    expect(createBody(requests).metadata?.slack_team_id).toBe('THOST')
  })

  test('DM metadata drops an unverified foreign event team when the profile lookup fails', async () => {
    const { fetchFn, requests } = fakeApi()
    const dm = apiMessage('hi')
    dm.threadId = 'slack:D9:1700000000.000100'
    dm.raw = { channel: 'D9', team: 'TEXTERNAL' }
    dm.teamId = 'TEXTERNAL'
    await withSlackStub(
      () => Response.json({ error: 'user_not_found', ok: false }),
      async () => {
        await forwardToSessionApi(
          { ...slackOptions(fetchFn), slackHomeTeamId: 'THOST' },
          forwardInput(dm)
        )
      }
    )
    expect(createBody(requests).metadata?.slack_team_id).toBeUndefined()
    expect(createBody(requests).metadata?.slack_user_id).toBe('U1')
  })

  test('DM metadata prefers the users.info home team over the event team', async () => {
    const { fetchFn, requests } = fakeApi()
    const dm = apiMessage('hi')
    dm.threadId = 'slack:D9:1700000000.000100'
    dm.raw = { channel: 'D9', team: 'THOST' }
    dm.teamId = 'THOST'
    await withSlackStub(
      url => {
        if (url.includes('users.info')) {
          return Response.json({
            ok: true,
            user: {
              is_stranger: true,
              profile: { display_name: 'Grace Hopper' },
              team_id: 'TEXTERNAL'
            }
          })
        }
        return Response.json({ ok: true, profile: { display_name: 'Grace Hopper' } })
      },
      async () => {
        await forwardToSessionApi(
          { ...slackOptions(fetchFn), slackHomeTeamId: 'THOST' },
          forwardInput(dm)
        )
      }
    )
    expect(createBody(requests).metadata?.slack_team_id).toBe('TEXTERNAL')
  })

  test('channel execute metadata omits slack_team_id when users.info fails', async () => {
    const { fetchFn, requests } = fakeApi()
    const dm = apiMessage('hi')
    dm.threadId = 'slack:D9:1700000000.000100'
    dm.raw = { channel: 'D9', team: 'THOST' }
    dm.teamId = 'THOST'
    const channelMessage = apiMessage('hi in channel')
    channelMessage.threadId = 'slack:C1:1700000000.000100'
    channelMessage.raw = { channel: 'C1', team: 'THOST' }
    channelMessage.teamId = 'THOST'
    await withSlackStub(
      () => Response.json({ error: 'user_not_found', ok: false }),
      async () => {
        // Warm the negative cache from a DM first to prove an unverified DM
        // fallback team cannot leak into a subsequent channel turn.
        await forwardToSessionApi(
          { ...slackOptions(fetchFn), slackHomeTeamId: 'THOST' },
          forwardInput(dm)
        )
        await forwardToSessionApi(
          { ...slackOptions(fetchFn), slackHomeTeamId: 'THOST' },
          forwardInput(channelMessage)
        )
      }
    )
    const channelExecute = requests.find(
      request =>
        request.url.includes('C1')
        && request.url.endsWith('/execute')
    )?.body as { metadata?: { slack_team_id?: string } } | undefined
    expect(channelExecute?.metadata?.slack_team_id).toBeUndefined()
  })

  test('a fresh Slack mention can join a Magnify turn without steering as the thread parent', async () => {
    const { fetchFn, requests } = fakeApi()
    const parent = apiMessage('An earlier mention')
    const current = apiMessage('Include costs', { id: '1700000000.000200' })
    await withSlackStub(
      () => Response.json({ ok: true, user: { id: 'U1', team_id: 'T_HOME' } }),
      () => forwardToSessionApi({ ...slackOptions(fetchFn), slackHomeTeamId: 'T_HOME' },
        forwardInput(current, { messages: [parent, current] })).then(() => undefined)
    )
    const append = requests.find(request => request.url.endsWith('/messages'))!.body as {
      messages: [{ metadata: JsonObject }, { metadata: JsonObject }]
    }
    expect(append.messages[0].metadata.action).toBe('history')
    expect(append.messages[0].metadata.slack_user_id).toBeUndefined()
    expect(append.messages[1].metadata).toMatchObject({ slack_user_id: 'U1', slack_team_id: 'T_HOME' })
    expect(append.messages[1].metadata.action).toBeUndefined()
    expect(executeLine(requests).client_user_message_id).toBe(current.id)
  })

  test('channel bots keep their author but cannot act as a human requester', async () => {
    for (const source of ['sdk', 'bot_id', 'bot_profile', 'subtype', 'profile'] as const) {
      const { fetchFn, requests } = fakeApi()
      const message = apiMessage('check the alert')
      message.author.isBot = source === 'sdk' ? true : 'unknown'
      if (source === 'bot_id') message.raw = { bot_id: 'B1' }
      if (source === 'bot_profile') message.raw = { bot_profile: { user_id: 'U1' } }
      if (source === 'subtype') message.raw = { subtype: 'bot_message' }
      await withSlackStub(
        url => Response.json(url.includes('users.info')
          ? { ok: true, user: { id: 'U1', team_id: 'T1', is_bot: source === 'profile' } }
          : { ok: true, profile: { is_bot: false } }),
        async () => {
          const config = { ...slackOptions(fetchFn), slackHomeTeamId: 'T1' }
          // Exercise a cached member and a bot profile first seen in a DM.
          if (source === 'bot_id' || source === 'profile') {
            const threadId = source === 'profile' ? 'slack:D1:1700000000.000100' : message.threadId
            await forwardToSessionApi(config, forwardInput(apiMessage('prior', { threadId })))
            requests.length = 0
          }
          await forwardToSessionApi(config, forwardInput(message))
          await forwardToSessionApi(config, forwardInput(message, { executeMessage: undefined }))
        }
      )
      const line = executeLine(requests)
      const appends = requests.filter(r => r.url.endsWith('/messages')).map(r =>
        (r.body as { messages: [{ metadata: JsonObject }] }).messages[0].metadata
      )
      expect(appends).toHaveLength(2)
      const executed = [executeBody(requests).metadata, line.trace_metadata] as JsonObject[]
      for (const metadata of executed) expect(metadata.supports_user_input).toBe(false)
      for (const metadata of [...appends, ...executed]) expect(metadata.user_id).toBe('U1')
      for (const metadata of [createBody(requests).metadata, ...appends, ...executed]) {
        expect(metadata?.slack_channel_id).toBe('C1')
        expect(metadata?.slack_team_id).toBeUndefined()
        expect(metadata?.slack_user_id).toBeUndefined()
      }
      expect(JSON.stringify(line.message)).not.toContain('# Requester Context')
    }
  })

  test('named channel bots keep room admission separate from member roles', async () => {
    for (const sender of ['bot', 'foreign', 'unknown', 'human'] as const) {
      const { fetchFn, requests } = fakeApi()
      const message = apiMessage('check this notice')
      const human = sender === 'human'
      message.author.isBot = !human
      const team = sender === 'foreign' ? 'T2' : 'T1'
      await withSlackStub(
        url => Response.json(url.includes('users.info') && sender !== 'unknown'
          ? { ok: true, user: { id: 'U1', team_id: team, is_bot: !human, profile: { email: 'user@example.test' } } }
          : { ok: false }),
        async () => {
          await forwardToSessionApi(
            { ...slackOptions(fetchFn), slackHomeTeamId: 'T1', botSlug: 'demo' },
            forwardInput(message)
          )
        }
      )
      const created = createBody(requests).metadata
      const executed = executeBody(requests).metadata as JsonObject
      expect(created?.slack_user_email).toBeUndefined()
      for (const metadata of [created, executed, executeLine(requests).trace_metadata] as JsonObject[]) {
        expect(metadata.slack_channel_id).toBe('C1')
        expect(metadata.slack_user_id).toBe(human ? 'U1' : undefined)
        expect(metadata.slack_team_id).toBe(human || sender === 'bot' ? 'T1' : undefined)
      }
      expect(executed.supports_user_input).toBe(human)
    }
  })

  test('channel execute metadata uses authoritative users.info team_id when lookup succeeds', async () => {
    const { fetchFn, requests } = fakeApi()
    const channelMessage = apiMessage('hi in channel')
    channelMessage.threadId = 'slack:C1:1700000000.000100'
    channelMessage.raw = { channel: 'C1', team: 'THOST', app_id: 'ASOURCE' }
    channelMessage.teamId = 'THOST'
    await withSlackStub(
      url => {
        if (url.includes('users.info')) {
          return Response.json({
            ok: true,
            user: {
              is_bot: false,
              is_app_user: true,
              profile: { display_name: 'Ada Lovelace', api_app_id: 'AOTHER' },
              team_id: 'THOST'
            }
          })
        }
        return Response.json({ ok: true, profile: { display_name: 'Ada Lovelace' } })
      },
      async () => {
        await forwardToSessionApi(
          { ...slackOptions(fetchFn), slackHomeTeamId: 'THOST' },
          forwardInput(channelMessage)
        )
      }
    )
    const channelExecute = requests.find(
      request =>
        request.url.includes('C1')
        && request.url.endsWith('/execute')
    )?.body as { metadata?: { slack_team_id?: string } } | undefined
    expect(channelExecute?.metadata).toMatchObject({
      slack_team_id: 'THOST', slack_user_id: 'U1', supports_user_input: true
    })
  })

  test('falls back to no name when the channel lookup fails', async () => {
    const { fetchFn, requests } = fakeApi()
    await withSlackStub(
      url =>
        url.includes('conversations.info')
          ? Response.json({ error: 'channel_not_found', ok: false })
          : Response.json({ ok: true }),
      async () => {
        await forwardToSessionApi(slackOptions(fetchFn), forwardInput(apiMessage('hi')))
      }
    )
    expect('slack_conversation_name' in (createBody(requests).metadata ?? {})).toBe(false)
  })
})

test('a stream fault reopens the scoped GET at the last good cursor only while authorized', async () => {
  for (const mode of ['resume','denied','lost-render','failed','done'] as const) {
    const cursors: string[] = []
    const events: string[] = []
    const ids: number[] = []
    const stream = await openSessionEventStream(options(async input => {
      const u = new URL(String(input))
      expect(u.searchParams.get('execution_id')).toEqual('exe-1')
      cursors.push(u.searchParams.get('after_event_id')!)
      const cut = 'id: 9\nevent: session.stream_error\ndata: {"error":"stream closed"}\n\n'
      const done = 'id: 5\nevent: session.execution_completed\ndata: {"result_text":"done"}\n\n'
      if (cursors.length === 1) {
        if (mode === 'failed') return new Response('id: 4\nevent: session.execution_failed\ndata: {"error":"failed"}\n\n')
        if (mode === 'done') return new Response(done + cut)
        return new Response('id: 4\nevent: session.sandbox_ready\ndata: {"sandbox_id":"sbx-1"}\n\n' + cut)
      }
      return mode === 'denied' ? new Response('denied', {status:403}) : new Response(done)
    }), {
      afterEventId: 3, executionId: 'exe-1', threadId: 'slack:C1:100.1',
      onEventId: id => ids.push(id), ownsRender: async () => mode !== 'lost-render'
    })
    let errorStatus: unknown
    try {
      for await (const event of stream) events.push(String(event.event))
    } catch (error) {
      if (mode !== 'denied') throw error
      errorStatus = (error as { status?: unknown }).status
    }
    expect(errorStatus).toEqual(mode === 'denied' ? 403 : undefined)
    expect(cursors).toEqual(mode === 'resume' || mode === 'denied' ? ['3','4'] : ['3'])
    expect(ids.includes(9)).toBe(false)
    expect(events).toEqual(mode === 'resume' || mode === 'done' ? ['session.execution_completed'] :
      mode === 'failed' ? ['session.execution_failed'] : [])
  }
})
