import type { SlackbotV2Options } from './types'
import { parseSlackWebhookPayload } from './slack-events'
import { slackWebhookChannels } from './channel-user-policy'

/** Forward signed bytes to a trusted ownership service before any SDK effects. */
export async function admitSlackThread(request: Request, body: string, options: SlackbotV2Options): Promise<boolean> {
  const admissionUrl = options.threadAdmissionUrl
  // A named bot shares the default bot's channels but not its sessions.
  const named = Boolean(options.botSlug?.trim())
  if (!admissionUrl && !named) return true
  const payload = parseSlackWebhookPayload(body)
  const channels = payload ? slackWebhookChannels(payload) : []
  if (!channels.some(id => typeof id === 'string' && Object.hasOwn(options.channelUserPolicy ?? {}, id))) return true
  // The user policy and thread ownership of a protected channel belong to the
  // default bot. A named bot never acts there, whatever the caller or service.
  if (named || !admissionUrl) return false
  // Channel-level controls/buttons cannot establish or switch a thread owner.
  if (payload?.type !== 'event_callback') return false
  const response = await (options.fetch ?? fetch)(admissionUrl, {
    method: 'POST', redirect: 'error', signal: AbortSignal.timeout(2000),
    headers: {
      'content-type': request.headers.get('content-type') ?? 'application/json',
      'x-slack-signature': request.headers.get('x-slack-signature') ?? '',
      'x-slack-request-timestamp': request.headers.get('x-slack-request-timestamp') ?? '',
      // Preserve the explicit Socket Mode rejection at the trusted service.
      ...(request.headers.has('x-slack-socket-token') ? { 'x-slack-socket-token': 'reject' } : {})
    }, body
  })
  if (!response.ok) throw new Error('Thread ownership unavailable')
  const result: unknown = await response.json()
  if (!result || typeof result !== 'object' || !('allowed' in result) || typeof result.allowed !== 'boolean') {
    throw new Error('Invalid thread ownership response')
  }
  return result.allowed
}
