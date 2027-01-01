import { assertSlackOk } from '@chat-adapter/slack/api'
import type { Thread } from 'chat'
import { z } from 'zod'
import { escapeSlackMrkdwn } from './response-context'
import type { SlackbotV2Options, SlackbotV2RendererSource } from './types'
import { slackCall } from './user-input'
import { traceWarn } from './utils'

const joined = z.object({
  steer_id: z.string().min(1),
  magnify_note: z.object({ name: z.string().min(1), text: z.string(), url: z.url({ protocol: /^https$/ }) })
})
const RECEIPT_TTL_MS = 24 * 60 * 60 * 1000

/** Tells the thread about a message that joined the running turn from Magnify. Slack does not show that message. */
export async function postMagnifyNote(
  thread: Thread, event: SlackbotV2RendererSource, options: SlackbotV2Options
): Promise<void> {
  const note = joined.safeParse('data' in event ? event.data : undefined)
  const place = /^slack:(C[^:]+):([^:]+)$/.exec(thread.id)
  if (!note.success || !place || !options.state || options.complianceZdrEnclave) return
  const { steer_id, magnify_note: { name, text, url } } = note.data
  try {
    // A replayed stream must never repeat it, even after a Slack timeout.
    if (!await options.state.setIfNotExists(`slackbotv2:magnify-note:${steer_id}`, true, RECEIPT_TTL_MS)) return
    const said = text ? `${name} added from Magnify: “${text}”` : `${name} added an image from Magnify.`
    const link = `<${url}|Open in Magnify>`
    assertSlackOk('chat.postMessage', await slackCall(options, 'chat.postMessage', {
      channel: place[1]!, thread_ts: place[2]!, unfurl_links: false, unfurl_media: false,
      text: `${escapeSlackMrkdwn(said)} ${link}`,
      // Plain text, so nothing in it can mention, format or link.
      blocks: [{ type: 'context', elements: [
        { type: 'plain_text', text: said, emoji: false }, { type: 'mrkdwn', text: link }
      ] }]
    }))
  } catch {
    // The answer matters more than the note.
    traceWarn(options, 'slackbotv2_magnify_note_failed', undefined, { steer_id })
  }
}
