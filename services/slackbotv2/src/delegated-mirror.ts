import { timingSafeEqual } from 'node:crypto'
import { assertSlackOk, callSlackApi } from '@chat-adapter/slack/api'
import type { StateAdapter } from 'chat'
import { z } from 'zod'
import { channelUserAllowed, complianceActorAllowed } from './channel-user-policy'
import { escapeSlackMrkdwn } from './response-context'
import { withSlackApiTimeout } from './session-api'
import { isSystemSlackUserId } from './slack-events'
import type { SlackbotV2Options, SlackbotV2RenderObligation } from './types'
import { traceWarn } from './utils'

const notification = z.object({
  thread_key: z.string(),
  execution_id: z.string().regex(/^exe_[a-f0-9]{32}$/),
  requester_principal_foreign_id: z.string().regex(/^prn_[A-Za-z0-9]{8,}$/),
  requester_slack_user_id: z.string().regex(/^[UW][A-Z0-9]+$/).nullable(),
  requester_display_name: z.string().nullable(),
  prompt_preview: z.string()
})

const RECEIPT_TTL_MS = 24 * 60 * 60 * 1000

// api-rs verifies the person and channel grant. Recheck local admission on
// both ingress and restart. Only the default bot's public threads qualify, and
// a mirror has no signed Slack event to prove who owns a fixed-owner thread.
export function mirrorAllowed(threadId: string, user: string, options: SlackbotV2Options): boolean {
  const channel = /^slack:(C[A-Z0-9]+):\d+\.\d+$/.exec(threadId)?.[1]
  const team = options.slackHomeTeamId
  return !!options.mirrorDelegatedTurns && !options.complianceZdrEnclave && !options.botSlug
    && !!team && !!channel && !isSystemSlackUserId(user) && user !== options.botUserId
    && channelUserAllowed(options.channelUserPolicy, channel, team, user)
    && complianceActorAllowed(options, { channel, team, user })
    && !(options.threadAdmissionUrl && Object.hasOwn(options.channelUserPolicy ?? {}, channel))
}

export async function delegatedMirror(
  request: Request, options: SlackbotV2Options
): Promise<Response | SlackbotV2RenderObligation> {
  const supplied = Buffer.from(request.headers.get('authorization') ?? '')
  const expected = Buffer.from(`Bearer ${options.apiKey}`)
  if (!options.apiKey || supplied.length !== expected.length || !timingSafeEqual(supplied, expected)) {
    return new Response(null, { status: 401 })
  }
  const parsed = notification.safeParse(await request.json().catch(() => null))
  if (!parsed.success) return new Response(null, { status: 400 })
  const data = parsed.data
  const userId = data.requester_slack_user_id ?? ''
  if (!mirrorAllowed(data.thread_key, userId, options)) return new Response(null, { status: 403 })
  const name = data.requester_display_name?.trim() || userId || data.requester_principal_foreign_id
  return {
    executionId: data.execution_id, afterEventId: 0, mirrored: true,
    message: {
      threadId: data.thread_key, teamId: options.slackHomeTeamId!, timestamp: new Date().toISOString(),
      id: data.execution_id, raw: {}, isMention: false, attachments: [], text: data.prompt_preview,
      author: { userId, userName: name, fullName: name, isBot: false, isMe: false }
    }
  }
}

export function mirrorReceipt(executionId: string): string {
  return `slackbotv2:mirror:${executionId}`
}

export async function postMirrorHeader(
  { executionId, message }: SlackbotV2RenderObligation, state: StateAdapter, options: SlackbotV2Options
): Promise<void> {
  // Recovery and duplicate notifications must never repost the attribution,
  // even after a Slack timeout.
  if (!await state.setIfNotExists(mirrorReceipt(executionId), true, RECEIPT_TTL_MS)) return
  const [, channel, thread_ts] = message.threadId.split(':')
  // Escaping keeps `<!channel>` and `<@U…>` literal. `parse: none` does the same for `@here`.
  const text = escapeSlackMrkdwn(`${message.author.fullName} via Magnify: ${message.text}`)
    .replace(/\s+/g, ' ').trim()
  try {
    assertSlackOk('chat.postMessage', await withSlackApiTimeout(options, 'mirror attribution', () =>
      callSlackApi('chat.postMessage', {
        channel, thread_ts, text, mrkdwn: false, parse: 'none', unfurl_links: false, unfurl_media: false
      }, { token: options.botToken, apiUrl: options.slackApiUrl, fetch: options.fetch as typeof fetch | undefined })
    ))
  } catch {
    traceWarn(options, 'slackbotv2_mirror_header_failed', undefined, { execution_id: executionId })
  }
}
