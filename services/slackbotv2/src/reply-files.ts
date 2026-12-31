import type { ReplyAttachment } from '@centaur/rendering'
import {
  apiHeaders, fetchWithTimeout, isSlackFileUrl, sessionApiTimeoutMs,
  sessionThreadKey, slackApiTimeoutMs, slackThreadDestination
} from './session-api'
import type { SlackbotV2Options } from './types'
import { slackCall } from './user-input'
import { traceWarn } from './utils'

// The destination is always the rendering thread. Never send a session token
// to Slack, or a bot token to the signed upload URL.
export async function deliverReplyFiles(
  options: SlackbotV2Options, threadId: string, files: ReplyAttachment[]
): Promise<void> {
  if (options.disableFiles || options.complianceZdrEnclave) return
  const destination = slackThreadDestination(threadId)
  if (!destination) return
  const key = encodeURIComponent(sessionThreadKey(options, threadId))
  const request = options.fetch ?? globalThis.fetch
  for (const file of files) {
    if (!/^att_[0-9a-f]{32}$/.test(file.id)) continue
    const path = `/session/${key}/files/${file.id}`
    try {
      const response = await fetchWithTimeout(request, new URL(`/api${path}`, options.apiUrl),
        { headers: apiHeaders(options, false), redirect: 'error' }, sessionApiTimeoutMs(options), 'fetch reply file')
      if (response.status !== 200) throw new Error('File unavailable')
      if (response.headers.has('x-slack-file-id')) {
        await response.body?.cancel()
        continue
      }
      const data = await response.arrayBuffer()
      if (data.byteLength !== file.size) throw new Error('Incomplete reply file')
      const form = new URLSearchParams({ filename: file.name, length: String(data.byteLength) })
      // Slack's files.getUploadURLExternal accepts alt_txt only for image uploads.
      if (file.alt && file.mimetype.startsWith('image/')) form.set('alt_txt', file.alt)
      const slackBase = (options.slackApiUrl ?? 'https://slack.com/api/').replace(/\/?$/, '/')
      const ticket = await fetchWithTimeout(request,
        new URL('files.getUploadURLExternal', slackBase),
        { method: 'POST', headers: { authorization: `Bearer ${options.botToken}` }, body: form, redirect: 'error' },
        slackApiTimeoutMs(options), 'request Slack upload')
      const upload = await ticket.json()
      if (!ticket.ok || upload.ok !== true || typeof upload.file_id !== 'string'
        || typeof upload.upload_url !== 'string' || !/^F[A-Z0-9]{8,}$/.test(upload.file_id)
        || !isSlackFileUrl(upload.upload_url)) {
        const code = typeof upload?.error === 'string' && /^[a-z0-9_]{1,64}$/.test(upload.error)
          ? upload.error : `http_${ticket.status}`
        throw new Error(`Invalid Slack upload ticket (${code})`)
      }
      const bytes = await fetchWithTimeout(request, upload.upload_url,
        { method: 'POST', body: data, headers: { 'content-type': file.mimetype }, redirect: 'error' },
        sessionApiTimeoutMs(options), 'upload reply bytes')
      if (bytes.status !== 200) throw new Error(`Slack rejected upload (http_${bytes.status})`)
      // Completion can succeed even if its response is lost. Never retry or
      // infer success from a ticket, a byte upload or an unrelated file ID.
      const receipt = await slackCall(options, 'files.completeUploadExternal', {
        files: [{ id: upload.file_id, title: file.name }],
        channel_id: destination.channelId, thread_ts: destination.threadTs
      })
      if (receipt.ok !== true || !Array.isArray(receipt.files) || receipt.files.length !== 1
        || receipt.files[0]?.id !== upload.file_id) {
        const code = typeof receipt?.error === 'string' && /^[a-z0-9_]{1,64}$/.test(receipt.error)
          ? receipt.error : 'mismatch'
        throw new Error(`Unconfirmed Slack upload (${code})`)
      }
      const confirmed = await fetchWithTimeout(request, new URL(`/api/internal${path}/slack`, options.apiUrl),
        { method: 'POST', headers: apiHeaders(options), redirect: 'error',
          body: JSON.stringify({ slack_file_id: upload.file_id }) }, sessionApiTimeoutMs(options), 'confirm Slack file')
      if (!confirmed.ok) throw new Error(`Could not record Slack file (http_${confirmed.status})`)
    } catch (error) {
      // Do not replay the whole turn on an ambiguous upload outcome.
      const reason = error instanceof Error ? error.message.slice(0, 120) : 'unknown'
      traceWarn(options, 'slackbotv2_reply_file_unconfirmed', undefined, { file_id: file.id, reason })
      // The turn is over, so the agent cannot say it. The name must not mention or link anything.
      const name = file.name.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
      await slackCall(options, 'chat.postMessage', {
        channel: destination.channelId, thread_ts: destination.threadTs, mrkdwn: false,
        text: `I could not confirm the upload of ${name}. If it is missing here, ask me to send it again.`
      }).catch(() => undefined)
    }
  }
}
