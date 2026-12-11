import { describe, expect, test } from 'bun:test'
import { Message, parseMarkdown } from 'chat'
import {
  collectInitialContext,
  isSlackHuddleCanvasFile,
  isSlackLoginRedirectUrl,
  serializeMessage,
  shouldSkipSlackHuddleAttachment,
  SLACK_FILE_LOGIN_REDIRECT_ERROR
} from '../src/session-api'
import type { SlackbotV2Fetch, SlackbotV2Options } from '../src/types'

function testOptions(fetchImpl: SlackbotV2Fetch): SlackbotV2Options {
  return {
    apiUrl: 'http://127.0.0.1:9999',
    botToken: 'xoxb-test',
    fetch: fetchImpl,
    signingSecret: 'test-secret'
  }
}

function makeMessage(input: {
  id: string
  threadId: string
  raw: Record<string, unknown>
  attachments?: Message['attachments']
}): Message {
  return new Message({
    attachments: input.attachments ?? [],
    author: {
      fullName: 'Test User',
      isBot: false,
      isMe: false,
      userId: 'U123456789',
      userName: 'test'
    },
    formatted: parseMarkdown('see notes'),
    id: input.id,
    metadata: { dateSent: new Date('2026-06-10T00:00:00.000Z'), edited: false },
    raw: input.raw,
    text: 'see notes',
    threadId: input.threadId
  })
}

const PUBLIC_HUDDLE_FILE = {
  canvas_creator_id: 'USLACKBOT',
  channels: ['C123456789'],
  dm_mpdm_users_with_file_access: [{ access: 'write', user_id: 'U123456789' }],
  filetype: 'quip',
  groups: [],
  id: 'F100000001',
  ims: [],
  is_huddle_canvas: true,
  is_public: true,
  mimetype: 'application/vnd.slack-docs',
  mode: 'quip',
  name: 'huddle-notes.html',
  shares: {
    public: {
      C123456789: [{ share_user_id: 'USLACKBOT', ts: '1700000000.000100' }]
    }
  },
  url_private_download: 'https://files.slack.com/files-pri/T1-F100000001/download/huddle-notes.html'
}

const PRIVATE_HUDDLE_FILE = {
  canvas_creator_id: 'USLACKBOT',
  channels: [],
  filetype: 'quip',
  groups: ['G123456789'],
  id: 'F100000002',
  ims: [],
  is_huddle_canvas: true,
  is_public: false,
  mimetype: 'application/vnd.slack-docs',
  mode: 'quip',
  name: 'private-huddle.html',
  shares: {
    private: {
      G123456789: [{ share_user_id: 'USLACKBOT', ts: '1700000000.000200' }]
    }
  },
  url_private_download: 'https://files.slack.com/files-pri/T1-F100000002/download/private-huddle.html'
}

const NORMAL_PDF_FILE = {
  filetype: 'pdf',
  groups: ['G123456789'],
  id: 'F100000003',
  is_public: false,
  mimetype: 'application/pdf',
  name: 'report.pdf',
  url_private_download: 'https://files.slack.com/files-pri/T1-F100000003/download/report.pdf'
}

describe('huddle canvas attachment filtering', () => {
  test('identifies huddle canvas metadata fields', () => {
    expect(isSlackHuddleCanvasFile({ is_huddle_canvas: true })).toBe(true)
    expect(isSlackHuddleCanvasFile({ huddle_summary_id: 'SUM1' })).toBe(true)
    expect(isSlackHuddleCanvasFile({ huddle_transcript_file_id: 'F999999999' })).toBe(true)
    expect(isSlackHuddleCanvasFile({ huddle_date_start: 1700000000 })).toBe(true)
    expect(
      isSlackHuddleCanvasFile({
        filetype: 'quip',
        is_huddle_canvas: false,
        mimetype: 'application/vnd.slack-docs'
      })
    ).toBe(false)
    expect(isSlackHuddleCanvasFile(NORMAL_PDF_FILE)).toBe(false)
  })

  test('skips private/DM/MPDM and private-origin huddles while allowing public huddles and normal files', () => {
    // Public AI huddle in a public channel is allowed (including when later forwarded to a private channel by a user).
    expect(
      shouldSkipSlackHuddleAttachment(PUBLIC_HUDDLE_FILE, {
        channelId: 'C123456789',
        channelType: 'channel'
      })
    ).toBe(false)
    expect(
      shouldSkipSlackHuddleAttachment(
        {
          ...PUBLIC_HUDDLE_FILE,
          groups: ['G999999999'],
          shares: {
            private: { G999999999: [{ share_user_id: 'U222222222', ts: '1.0' }] },
            public: PUBLIC_HUDDLE_FILE.shares.public
          }
        },
        { channelId: 'C123456789', channelType: 'channel' }
      )
    ).toBe(false)

    // Private channel / DM / MPDM context always skips huddles.
    for (const ctx of [
      { channelId: 'C999999999', channelType: 'group' },
      { channelId: 'D123456789', channelType: 'im' },
      { channelId: 'G123456789', channelType: 'mpim' },
      { channelId: 'G123456789' },
      { channelId: 'D123456789' }
    ]) {
      expect(shouldSkipSlackHuddleAttachment(PUBLIC_HUDDLE_FILE, ctx)).toBe(true)
      // Normal files in private channels / DMs / MPDMs are preserved.
      expect(shouldSkipSlackHuddleAttachment(NORMAL_PDF_FILE, ctx)).toBe(false)
    }

    // Forwarded private/DM huddles inside a public channel are skipped.
    expect(
      shouldSkipSlackHuddleAttachment(
        {
          ...PUBLIC_HUDDLE_FILE,
          shares: {
            public: { C123456789: [{ share_user_id: 'U222222222', ts: '1.0' }] }
          }
        },
        { channelId: 'C123456789', channelType: 'channel' }
      )
    ).toBe(true)
    expect(
      shouldSkipSlackHuddleAttachment(
        { ...PUBLIC_HUDDLE_FILE, ims: ['D123456789'] },
        { channelId: 'C123456789', channelType: 'channel' }
      )
    ).toBe(true)
    expect(
      shouldSkipSlackHuddleAttachment(
        {
          ...PUBLIC_HUDDLE_FILE,
          shares: {
            private: { G123456789: [{ share_user_id: 'USLACKBOT', ts: '1.0' }] },
            public: PUBLIC_HUDDLE_FILE.shares.public
          }
        },
        { channelId: 'C123456789', channelType: 'channel' }
      )
    ).toBe(true)

    // skipped_shares: true fails closed unless channel_type is 'channel', an extracted origin
    // channel matches context.channelId, and groups/ims/private access are empty.
    const skippedSharesWithoutOrigin = {
      canvas_creator_id: 'USLACKBOT',
      filetype: 'quip',
      groups: [],
      id: 'F100000010',
      ims: [],
      is_huddle_canvas: true,
      is_public: true,
      mimetype: 'application/vnd.slack-docs',
      skipped_shares: true,
      title: 'Q4 Sync Notes'
    }
    expect(
      shouldSkipSlackHuddleAttachment(skippedSharesWithoutOrigin, {
        channelId: 'C123456789',
        channelType: 'channel'
      })
    ).toBe(true)

    const skippedSharesSameChannel = {
      ...skippedSharesWithoutOrigin,
      title: 'Huddle notes: <#C123456789|engineering>',
      title_blocks: [
        {
          elements: [
            {
              elements: [
                { text: 'Huddle notes: ', type: 'text' },
                { channel_id: 'C123456789', type: 'channel' }
              ],
              type: 'rich_text_section'
            }
          ],
          type: 'rich_text'
        }
      ]
    }
    expect(
      shouldSkipSlackHuddleAttachment(skippedSharesSameChannel, {
        channelId: 'C123456789',
        channelType: 'channel'
      })
    ).toBe(false)
    expect(
      shouldSkipSlackHuddleAttachment(skippedSharesSameChannel, {
        channelId: 'C123456789'
      })
    ).toBe(true)
    expect(
      shouldSkipSlackHuddleAttachment(
        { ...skippedSharesSameChannel, groups: ['G123456789'] },
        { channelId: 'C123456789', channelType: 'channel' }
      )
    ).toBe(true)
    expect(
      shouldSkipSlackHuddleAttachment(
        {
          ...skippedSharesWithoutOrigin,
          title: 'Huddle notes: <#C999999999|secret>',
          title_blocks: [
            {
              elements: [{ channel_id: 'C999999999', type: 'channel' }],
              type: 'rich_text'
            }
          ]
        },
        { channelId: 'C123456789', channelType: 'channel' }
      )
    ).toBe(true)

    // Private-origin manual huddle canvas (F720000006-style: human creator, shares.public,
    // empty groups, origin channel in title_blocks or HTML-escaped title) shared in a public
    // channel must be skipped because slackbotv2 cannot verify another channel without API calls.
    const manualPrivateOriginViaTitleBlocks = {
      canvas_creator_id: 'U222222222',
      channels: ['C123456789'],
      filetype: 'quip',
      groups: [],
      id: 'F720000006',
      ims: [],
      is_huddle_canvas: true,
      is_public: true,
      mimetype: 'application/vnd.slack-docs',
      shares: {
        public: {
          C123456789: [{ share_user_id: 'U222222222', ts: '1700000006.000100' }]
        }
      },
      title: 'Huddle notes: <#C999999999|hidden>',
      title_blocks: [
        {
          elements: [
            {
              elements: [
                { text: 'Huddle notes: ', type: 'text' },
                { channel_id: 'C999999999', type: 'channel' }
              ],
              type: 'rich_text_section'
            }
          ],
          type: 'rich_text'
        }
      ]
    }
    expect(
      shouldSkipSlackHuddleAttachment(manualPrivateOriginViaTitleBlocks, {
        channelId: 'C123456789',
        channelType: 'channel'
      })
    ).toBe(true)
    expect(
      shouldSkipSlackHuddleAttachment(
        {
          ...manualPrivateOriginViaTitleBlocks,
          title: 'Huddle notes: &lt;#C999999999|hidden&gt;',
          title_blocks: undefined
        },
        { channelId: 'C123456789', channelType: 'channel' }
      )
    ).toBe(true)
    expect(
      shouldSkipSlackHuddleAttachment(
        {
          ...manualPrivateOriginViaTitleBlocks,
          title: 'Huddle notes: &lt;#G710000002|hidden&gt;',
          title_blocks: undefined
        },
        { channelId: 'C123456789', channelType: 'channel' }
      )
    ).toBe(true)
    expect(
      shouldSkipSlackHuddleAttachment(
        {
          ...manualPrivateOriginViaTitleBlocks,
          title: 'Huddle notes',
          title_blocks: [{ elements: [{ channel_id: 'D123456789', type: 'channel' }], type: 'rich_text' }]
        },
        { channelId: 'C123456789', channelType: 'channel' }
      )
    ).toBe(true)
    expect(
      shouldSkipSlackHuddleAttachment(manualPrivateOriginViaTitleBlocks, {
        channelType: 'channel'
      })
    ).toBe(true)
    // Same-channel manual public huddle canvas remains allowed.
    expect(
      shouldSkipSlackHuddleAttachment(
        {
          ...manualPrivateOriginViaTitleBlocks,
          title: 'Huddle notes: <#C123456789|engineering>',
          title_blocks: [
            { elements: [{ channel_id: 'C123456789', type: 'channel' }], type: 'rich_text' }
          ]
        },
        { channelId: 'C123456789', channelType: 'channel' }
      )
    ).toBe(false)
  })

  test('serializeMessage never fetches private huddle canvases while preserving normal private files', async () => {
    const fetchedUrls: string[] = []
    let huddleFetchCalls = 0
    const fetchMock: SlackbotV2Fetch = async (input) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      fetchedUrls.push(url)
      return new Response('pdf-bytes', { status: 200 })
    }

    // 1. SDK-populated message.attachments in a modern C-prefixed private channel (channel_type: 'group').
    const privateSdkMessage = makeMessage({
      attachments: [
        {
          fetchData: async () => {
            huddleFetchCalls += 1
            return Buffer.from('should-never-be-fetched')
          },
          fetchMetadata: { fileId: PRIVATE_HUDDLE_FILE.id, url: PRIVATE_HUDDLE_FILE.url_private_download },
          mimeType: 'application/vnd.slack-docs',
          name: 'private-huddle.html',
          type: 'file',
          url: PRIVATE_HUDDLE_FILE.url_private_download
        },
        {
          fetchData: async () => Buffer.from('pdf-bytes'),
          fetchMetadata: { fileId: NORMAL_PDF_FILE.id, url: NORMAL_PDF_FILE.url_private_download },
          mimeType: 'application/pdf',
          name: 'report.pdf',
          type: 'file',
          url: NORMAL_PDF_FILE.url_private_download
        }
      ],
      id: '1700000000.000100',
      raw: {
        channel: 'C999999999',
        channel_type: 'group',
        files: [PRIVATE_HUDDLE_FILE, NORMAL_PDF_FILE]
      },
      threadId: 'slack:C999999999:1700000000.000100'
    })

    const serializedPrivateSdk = await serializeMessage(privateSdkMessage, testOptions(fetchMock))
    expect(huddleFetchCalls).toBe(0)
    expect(serializedPrivateSdk.attachments.map(a => a.name)).toEqual(['report.pdf'])
    expect(serializedPrivateSdk.attachments[0]?.dataBase64).toBe(
      Buffer.from('pdf-bytes').toString('base64')
    )

    // 2. Raw-files fallback in a private channel: skips huddle canvas, fetches normal PDF.
    const privateRawMessage = makeMessage({
      id: '1700000000.000200',
      raw: {
        channel: 'G123456789',
        channel_type: 'group',
        files: [PRIVATE_HUDDLE_FILE, NORMAL_PDF_FILE]
      },
      threadId: 'slack:G123456789:1700000000.000200'
    })
    const serializedPrivateRaw = await serializeMessage(privateRawMessage, testOptions(fetchMock))
    expect(fetchedUrls).toEqual([NORMAL_PDF_FILE.url_private_download])
    expect(serializedPrivateRaw.attachments.map(a => a.name)).toEqual(['report.pdf'])

    // 3. Public-channel huddle canvas is fetched and serialized.
    const publicFetched: string[] = []
    const publicFetchMock: SlackbotV2Fetch = async (input) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      publicFetched.push(url)
      return new Response('<html><body>Public notes</body></html>', {
        headers: { 'content-type': 'text/html; charset=utf-8' },
        status: 200
      })
    }
    const publicMessage = makeMessage({
      id: '1700000000.000300',
      raw: {
        channel: 'C123456789',
        channel_type: 'channel',
        files: [PUBLIC_HUDDLE_FILE]
      },
      threadId: 'slack:C123456789:1700000000.000300'
    })
    const serializedPublic = await serializeMessage(publicMessage, testOptions(publicFetchMock))
    expect(publicFetched).toEqual([PUBLIC_HUDDLE_FILE.url_private_download])
    expect(serializedPublic.attachments.map(a => a.name)).toEqual(['huddle-notes.html'])
    expect(serializedPublic.attachments[0]?.dataBase64).toBe(
      Buffer.from('<html><body>Public notes</body></html>').toString('base64')
    )
  })

  test('collectInitialContext inherits channel_type from currentMessage to block earlier private huddles', async () => {
    let fetched = 0
    const fetchMock: SlackbotV2Fetch = async () => {
      fetched += 1
      return new Response('nope', { status: 200 })
    }

    const earlierReply = makeMessage({
      id: '1700000000.000100',
      raw: {
        // conversations.replies items omit channel_type; channel is C-prefixed private channel.
        files: [{ ...PUBLIC_HUDDLE_FILE, id: 'F100000099' }]
      },
      threadId: 'slack:C888888888:1700000000.000100'
    })
    const currentMessage = makeMessage({
      id: '1700000000.000200',
      raw: {
        channel: 'C888888888',
        channel_type: 'group'
      },
      threadId: 'slack:C888888888:1700000000.000100'
    })
    const thread = {
      allMessages: (async function* () {
        yield earlierReply
        yield currentMessage
      })()
    }

    const context = await collectInitialContext(thread, currentMessage, testOptions(fetchMock))
    expect(fetched).toBe(0)
    expect(context[0]?.attachments).toEqual([])
  })

  test('guards against redirected Slack web login pages during raw file fetches', async () => {
    expect(isSlackLoginRedirectUrl('https://workspace.slack.com/signin?redir=%2Ffiles')).toBe(true)
    expect(isSlackLoginRedirectUrl('https://slack.com/files/T1/F1')).toBe(true)
    expect(isSlackLoginRedirectUrl('https://workspace.slack-gov.com/signin')).toBe(true)
    expect(isSlackLoginRedirectUrl('https://files.slack.com/signin')).toBe(true)
    expect(isSlackLoginRedirectUrl('https://files.slack.com/files-pri/T1-F1/doc?redir=%2F')).toBe(
      true
    )
    expect(
      isSlackLoginRedirectUrl('https://files.slack.com/files-pri/T1-F1/download/notes.html')
    ).toBe(false)
    expect(
      isSlackLoginRedirectUrl('https://files.slack-gov.com/files-pri/T1-F1/download/notes.html')
    ).toBe(false)

    const redirectedFetch: SlackbotV2Fetch = async () => {
      const response = new Response('<html><title>Sign in</title></html>', {
        headers: { 'content-type': 'text/html' },
        status: 200
      })
      Object.defineProperty(response, 'url', {
        value: 'https://myworkspace.slack.com/signin?redir=%2Ffiles'
      })
      return response
    }

    const publicMessage = makeMessage({
      id: '1700000000.000400',
      raw: {
        channel: 'C123456789',
        channel_type: 'channel',
        files: [PUBLIC_HUDDLE_FILE]
      },
      threadId: 'slack:C123456789:1700000000.000400'
    })
    const serialized = await serializeMessage(publicMessage, testOptions(redirectedFetch))
    expect(serialized.attachments).toHaveLength(1)
    expect(serialized.attachments[0]?.dataBase64).toBeUndefined()
    expect(serialized.attachments[0]?.fetchError).toBe(SLACK_FILE_LOGIN_REDIRECT_ERROR)
  })
})
