import { assertSlackOk } from '@chat-adapter/slack/api'
import type { Thread } from 'chat'
import { z } from 'zod'
import { escapeSlackMrkdwn } from './response-context'
import type { JsonObject, SlackbotV2Options, SlackbotV2RendererSource } from './types'
import { slackCall } from './user-input'
import { traceWarn } from './utils'

const joined = z.object({
  steer_id: z.string().min(1),
  magnify_note: z.object({ name: z.string().min(1), text: z.string(), url: z.url({ protocol: /^https$/ }) })
})

/** Tells the thread about a message that joined the running turn from Magnify, which Slack does not show.
 * Resolves to whether it did. */
export function postMagnifyNote(
  thread: Thread, event: SlackbotV2RendererSource, options: SlackbotV2Options
): Promise<boolean> | undefined {
  const note = joined.safeParse('data' in event ? event.data : undefined)
  const place = /^slack:(C[^:]+):([^:]+)$/.exec(thread.id)
  if (!note.success || !place || !options.state || options.complianceZdrEnclave) return
  return post(note.data, { channel: place[1]!, thread_ts: place[2]! }, options)
}

async function post(
  { steer_id, magnify_note: { name, text, url } }: z.infer<typeof joined>, place: JsonObject, options: SlackbotV2Options
): Promise<boolean> {
  try {
    // A replayed stream must never repeat it, however late and even after a Slack timeout.
    if (!await options.state!.setIfNotExists(`slackbotv2:magnify-note:${steer_id}`, true)) return false
    const said = text ? `${name} added from Magnify: “${text}”` : `${name} added an image from Magnify.`
    const link = `<${url}|Open in Magnify>`
    assertSlackOk('chat.postMessage', await slackCall(options, 'chat.postMessage', {
      ...place, unfurl_links: false, unfurl_media: false,
      text: `${escapeSlackMrkdwn(said)} ${link}`,
      // Plain text, so nothing in it can mention, format or link.
      blocks: [{ type: 'context', elements: [
        { type: 'plain_text', text: said, emoji: false }, { type: 'mrkdwn', text: link }
      ] }]
    }))
    return true
  } catch {
    // The answer matters more than the note.
    traceWarn(options, 'slackbotv2_magnify_note_failed', undefined, { steer_id })
    return false
  }
}
