import { expect, test } from 'bun:test'
import { createMemoryState } from '@chat-adapter/state-memory'
import type { Thread } from 'chat'
import { postMagnifyNote } from '../src/magnify-note'
import type { SlackbotV2Options } from '../src/types'

const THREAD = 'slack:C1:1700000000.000001'
const url = 'https://magnify.example.test/share#/threads/slack%3AC1%3A1700000000.000001'
const event = (note: object, steer_id = 'exe_b') => ({
  event: 'session.steering_delivered', eventKind: 'session.steering_delivered', eventId: 1,
  data: { execution_id: 'exe_a', steer_id, magnify_note: { name: 'Alpha', text: 'Only these.', url, ...note } }
})

async function harness(change: Partial<SlackbotV2Options> = {}) {
  const state = createMemoryState()
  await state.connect()
  const posts: Record<string, string>[] = []
  let ok = true
  const options = {
    apiUrl: 'http://session.test', slackApiUrl: 'http://slack.test/api/', botToken: 'xoxb-test-only', state,
    fetch: async (_: unknown, init?: RequestInit) => {
      posts.push(Object.fromEntries(new URLSearchParams(String(init?.body))))
      return Response.json(ok ? { ok, ts: '1' } : { ok, error: 'ratelimited' })
    },
    ...change
  } as SlackbotV2Options
  return { posts, fail: () => { ok = false },
    post: (data: ReturnType<typeof event>, id = THREAD) => postMagnifyNote({ id } as Thread, data, options) }
}

test('shows the exact words as plain text, with one link and no mention', async () => {
  const { posts, post } = await harness()
  await post(event({ text: '<!channel> *5* & <@U1>' }))
  expect(posts).toHaveLength(1)
  expect(posts[0]).toMatchObject({ channel: 'C1', thread_ts: '1700000000.000001', unfurl_links: 'false',
    text: `Alpha added from Magnify: “&lt;!channel&gt; *5* &amp; &lt;@U1&gt;” <${url}|Open in Magnify>` })
  expect(JSON.parse(posts[0]!.blocks!)).toEqual([{ type: 'context', elements: [
    { type: 'plain_text', text: 'Alpha added from Magnify: “<!channel> *5* & <@U1>”', emoji: false },
    { type: 'mrkdwn', text: `<${url}|Open in Magnify>` }
  ] }])
})

test('names an image without text', async () => {
  const { posts, post } = await harness()
  await post(event({ text: '' }))
  expect(posts[0]!.text).toBe(`Alpha added an image from Magnify. <${url}|Open in Magnify>`)
})

test('posts once per message, even after Slack refused', async () => {
  const { posts, post, fail } = await harness()
  expect(await post(event({}))).toBe(true)
  expect(await post(event({}))).toBe(false)
  expect(posts).toHaveLength(1)
  fail()
  expect(await post(event({}, 'exe_c'))).toBe(false)
  await post(event({}, 'exe_c'))
  expect(posts).toHaveLength(2)
})

test('says nothing for an event without a note, in a DM or in Compliance', async () => {
  const { posts, post } = await harness()
  await post({ ...event({}), data: { execution_id: 'exe_a' } } as never)
  await post(event({ url: 'javascript:alert(1)' }))
  await post(event({}), 'slack:D1:1700000000.000001')
  expect(posts).toHaveLength(0)
  const enclave = await harness({ complianceZdrEnclave: true })
  await enclave.post(event({}))
  expect(enclave.posts).toHaveLength(0)
})
