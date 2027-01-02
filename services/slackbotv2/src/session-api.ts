import { createHash } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import type { RustSessionStreamEvent } from '@centaur/harness-events'
import { supportsNativeUserInput } from './channel-user-policy'
import { isRetryableCodexErrorNotification } from '@centaur/rendering'
import type { Attachment, LinkPreview, Message } from 'chat'
import { isHarnessEnabled } from './overrides'
import { renderSlackDisplayText, slackMessagePromptText } from './slack-display-text'
import type {
  ForwardSessionInput,
  JsonObject,
  SlackbotV2BlockActionPayload,
  JsonValue,
  SlackbotV2ApiAttachment,
  SlackbotV2ApiMessageLink,
  SlackbotV2ApiMessage,
  SlackbotV2AppendMessagesRequest,
  SlackbotV2AppendSteering,
  SlackbotV2CreateSessionRequest,
  SlackbotV2ExecuteSessionRequest,
  SlackbotV2ExecuteSessionResponse,
  SlackbotV2Fetch,
  SlackbotV2InterruptSessionResponse,
  SlackbotV2Options,
  SlackbotV2RendererSource,
  SlackbotV2SessionMessage
} from './types'
import { observeSeconds, slackbotMetrics } from './metrics'
import { isBotAuthoredSlackEvent, rawSlackUserId } from './slack-user'
import {
  elapsedMs,
  errorMessage,
  isJsonObject,
  nowMs,
  stringValue,
  traceLog
} from './utils'

export class SessionApiError extends Error {
  readonly action: string
  readonly body: string
  readonly retryable: boolean
  readonly status: number
  readonly statusText: string

  constructor(input: {
    action: string
    body: string
    retryable: boolean
    status: number
    statusText: string
  }) {
    const suffix = input.body ? `: ${input.body}` : ''
    super(
      `Centaur session ${input.action} failed: ${input.status} ${input.statusText}${suffix}`
    )
    this.name = 'SessionApiError'
    this.action = input.action
    this.body = input.body
    this.retryable = input.retryable
    this.status = input.status
    this.statusText = input.statusText
  }
}

const TRANSPORT_ERRORS = new Set([
  'ECONNRESET', 'EPIPE', 'ETIMEDOUT', 'ECONNREFUSED', 'UND_ERR_SOCKET',
  'UND_ERR_CONNECT_TIMEOUT', 'UND_ERR_HEADERS_TIMEOUT', 'UND_ERR_BODY_TIMEOUT',
  'ERR_STREAM_PREMATURE_CLOSE', 'ConnectionClosed', 'SocketError'
])

const TRANSPORT_MESSAGE = /\b(?:premature (?:eof|close)|unexpected (?:eof|end of (?:file|stream))|connection reset|socket hang up|ECONNRESET)\b/i

export function isRetryableSessionApiError(error: unknown): boolean {
  if (error instanceof SessionApiError) return error.retryable
  return error instanceof Error && (error.name === 'AbortError' || error.name === 'TypeError')
}

// A stream can resume from its cursor. For an append, keep the original
// message id and let Core resolve its placement before starting any work.
export function isRetryableEventStreamError(error: unknown): boolean {
  const seen = new Set<object>()
  while (typeof error === 'object' && error !== null && !seen.has(error)) {
    if (error instanceof SessionApiError) return error.retryable
    seen.add(error)
    const { name, code, message, cause } = error as NodeJS.ErrnoException
    if (name === 'AbortError' || name === 'TypeError' || TRANSPORT_ERRORS.has(name)
      || (code && TRANSPORT_ERRORS.has(code)) || TRANSPORT_MESSAGE.test(message ?? '')) {
      return true
    }
    error = cause
  }
  return false
}

export function renderRetryDelayMs(attempt: number): number {
  return Math.min(250 * 2 ** attempt, 5_000)
}

function sessionErrorBody(error: unknown, status: number) {
  if (!(error instanceof SessionApiError) || error.status !== status) return
  try {
    const body: unknown = JSON.parse(error.body)
    return isJsonObject(body) ? body : undefined
  } catch {
    return
  }
}

export function conflictingExecution(
  error: unknown
): { executionId: string; startedByApiClient: boolean } | undefined {
  if (!(error instanceof SessionApiError) || error.action !== 'execute session') return
  const body = sessionErrorBody(error, 409)
  if (body?.code !== 'execution_active') return
  const executionId = stringValue(body.execution_id)
  return executionId
    ? { executionId, startedByApiClient: body.started_by_api_client === true }
    : undefined
}

export function isRetiredSession(error: unknown): boolean {
  return sessionErrorBody(error, 409)?.code === 'session_retired'
}

export function isSessionPrincipalAdmissionDenied(error: unknown): boolean {
  const code = sessionErrorBody(error, 403)?.code
  return code === 'session_principal_not_preapproved' || code === 'bot_access_denied'
}

export const DEFAULT_SESSION_IDLE_TIMEOUT_MS = 3 * 60 * 60 * 1000
const DEFAULT_SESSION_API_TIMEOUT_MS = 30_000
const DEFAULT_SLACK_API_TIMEOUT_MS = 5_000
const SLACK_EXTERNAL_TEAM_IDS_TIMEOUT_MS = 2_000

function sessionIdleTimeoutMs(options: SlackbotV2Options): number {
  if (options.idleTimeoutMs !== undefined) return options.idleTimeoutMs
  if (options.maxDurationMs !== undefined) {
    return Math.min(DEFAULT_SESSION_IDLE_TIMEOUT_MS, options.maxDurationMs)
  }
  return DEFAULT_SESSION_IDLE_TIMEOUT_MS
}

class FetchTimeoutError extends Error {
  constructor(action: string, timeoutMs: number) {
    super(`${action} timed out after ${timeoutMs}ms`)
    this.name = 'AbortError'
  }
}

async function recordSessionApiOperation<T>(
  operation: string,
  fn: () => Promise<T>,
  timeoutMs?: number,
  timeoutAction = operation
): Promise<T> {
  const startedAtMs = nowMs()
  let outcome = 'success'
  try {
    return await withTimeout(timeoutAction, timeoutMs, fn)
  } catch (error) {
    const retryable = operation === 'open_event_stream'
      ? isRetryableEventStreamError(error)
      : isRetryableSessionApiError(error)
    outcome = retryable ? 'retryable_error' : 'error'
    throw error
  } finally {
    slackbotMetrics.sessionApiOperations.inc({ operation, outcome })
    slackbotMetrics.sessionApiOperationDuration.observe(
      { operation, outcome },
      observeSeconds(startedAtMs)
    )
  }
}

async function withTimeout<T>(
  action: string,
  timeoutMs: number | undefined,
  fn: () => Promise<T>
): Promise<T> {
  if (!timeoutMs) return fn()

  let timer: ReturnType<typeof globalThis.setTimeout> | undefined
  const timeout = new Promise<never>((_, reject) => {
    timer = globalThis.setTimeout(() => {
      reject(new FetchTimeoutError(action, timeoutMs))
    }, timeoutMs)
    const unref = (timer as { unref?: () => void }).unref
    if (unref) unref.call(timer)
  })

  try {
    return await Promise.race([fn(), timeout])
  } finally {
    if (timer !== undefined) globalThis.clearTimeout(timer)
  }
}

export async function fetchWithTimeout(
  fetchFn: SlackbotV2Fetch,
  input: RequestInfo | URL,
  init: RequestInit,
  timeoutMs: number,
  timeoutAction: string
): Promise<Response> {
  const controller = new AbortController()
  return withTimeout(timeoutAction, timeoutMs, () =>
    fetchFn(input, {
      ...init,
      signal: controller.signal
    })
  ).catch(error => {
    controller.abort()
    throw error
  })
}

export function sessionApiTimeoutMs(options: SlackbotV2Options): number {
  return options.sessionApiTimeoutMs ?? DEFAULT_SESSION_API_TIMEOUT_MS
}

export function slackApiTimeoutMs(options: SlackbotV2Options): number {
  return options.slackApiTimeoutMs ?? DEFAULT_SLACK_API_TIMEOUT_MS
}

export async function withSlackApiTimeout<T>(
  options: SlackbotV2Options | undefined,
  action: string,
  fn: () => Promise<T>
): Promise<T> {
  return options ? withTimeout(action, slackApiTimeoutMs(options), fn) : fn()
}

type ForwardSessionApiCallbacks = {
  /** Runs after append; returning false skips execute. */
  shouldExecute?(): Promise<boolean>
  /**
   * Sandbox keys identify fully supplied messages. Brain keys identify
   * individual images to match against its receipt. Empty unless api-rs
   * says the execution runs this very request (`created`): it
   * answers a repeated idempotency key with the execution of the first
   * request it persisted, which then runs that request's input, not this
   * one's.
   */
  onExecutionStarted?(
    execution: SlackbotV2ExecuteSessionResponse,
    attachmentKeys: string[]
  ): Promise<void>
  onMessagesAppended?(result: { steering?: SlackbotV2AppendSteering }): Promise<void>
  onSessionCreated?(outcome: CreateSessionOutcome): Promise<void>
  /**
   * Fires when session creation restarted the thread onto a new harness
   * (sticky --claude/--amp/--codex state on a thread pinned to
   * another harness).
   * Runs before append/execute, so the callback may set
   * `input.contextPreamble` to re-feed thread history to the fresh harness.
   */
  onSessionRestarted?(): Promise<void>
}

export async function collectInitialContext(
  thread: { allMessages: AsyncIterable<Message> },
  currentMessage: Message,
  options?: SlackbotV2Options
): Promise<SlackbotV2ApiMessage[]> {
  const messages: Message[] = []
  try {
    for await (const message of thread.allMessages) {
      messages.push(message)
    }
  } catch (error) {
    if (!isSlackThreadNotFoundError(error)) throw error
    return [await serializeMessage(currentMessage, options)]
  }

  const currentIndex = messages.findIndex(message => message.id === currentMessage.id)
  if (currentIndex >= 0) {
    messages[currentIndex] = currentMessage
  } else {
    messages.push(currentMessage)
  }

  const serialized: SlackbotV2ApiMessage[] = []
  for (const message of messages) {
    serialized.push(await serializeMessage(message, options, currentMessage.raw))
  }
  return serialized
}

function isSlackThreadNotFoundError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false

  const directError = (error as { error?: unknown }).error
  if (directError === 'thread_not_found') return true

  const data = (error as { data?: unknown }).data
  if (isJsonObject(data) && data.error === 'thread_not_found') return true

  return error instanceof Error && error.message.includes('thread_not_found')
}

export async function serializeMessage(
  message: Message,
  options?: SlackbotV2Options,
  channelContextRaw?: unknown
): Promise<SlackbotV2ApiMessage> {
  const attachments: SlackbotV2ApiAttachment[] = []
  const rawFiles = slackRawFiles(message.raw)
  const channelContext = slackAttachmentChannelContext(
    message.raw,
    channelContextRaw,
    message.threadId
  )
  // Disabled files are neither fetched nor described to the model.
  const filesEnabled = options?.disableFiles !== true
  if (filesEnabled && message.attachments.length > 0) {
    for (const attachment of message.attachments) {
      const matchedRawFile = matchSlackRawFile(attachment, rawFiles)
      if (matchedRawFile && shouldSkipSlackHuddleAttachment(matchedRawFile, channelContext)) {
        continue
      }
      const serialized = await serializeAttachment(attachment, options)
      if (!serialized.fileId && matchedRawFile) {
        serialized.fileId = stringValue(matchedRawFile.id)
      }
      attachments.push(serialized)
    }
  } else if (filesEnabled) {
    for (const attachment of slackRawFileAttachments(message.raw, options, channelContext)) {
      attachments.push(await serializeAttachment(attachment, options))
    }
  }
  const displayText = renderSlackDisplayText({ raw: message.raw, text: message.text })

  return {
    attachments,
    author: {
      fullName: message.author.fullName,
      isBot: message.author.isBot,
      isMe: message.author.isMe,
      userId: message.author.userId,
      userName: message.author.userName
    },
    displayText: displayText.text,
    displayTextSource: displayText.source,
    id: message.id,
    isMention: message.isMention === true,
    links: serializeMessageLinks(message.links, message.raw),
    raw: message.raw,
    rawSlackAttachmentCount: displayText.rawAttachmentCount,
    rawSlackBlockCount: displayText.rawBlockCount,
    teamId: slackTeamId(message.raw) as string,
    text: message.text,
    threadId: message.threadId,
    timestamp: message.metadata.dateSent.toISOString()
  }
}

function slackRawFileAttachments(
  raw: unknown,
  options?: SlackbotV2Options,
  channelContext?: SlackAttachmentChannelContext
): Attachment[] {
  const context = channelContext ?? slackAttachmentChannelContext(raw)
  const files = slackRawFiles(raw).filter(file => !shouldSkipSlackHuddleAttachment(file, context))
  if (files.length === 0) return []
  return files.map(file => slackRawFileAttachment(file, raw, options))
}

function slackRawFiles(raw: unknown): JsonObject[] {
  const records = slackRawRecords(raw)
  const files: JsonObject[] = []
  for (const record of records) {
    const rawFiles = record.files
    if (!Array.isArray(rawFiles)) continue
    for (const file of rawFiles) {
      if (isJsonObject(file)) files.push(file)
    }
  }
  return files
}

function matchSlackRawFile(
  attachment: Pick<Attachment, 'fetchMetadata' | 'url'>,
  rawFiles: readonly JsonObject[]
): JsonObject | undefined {
  if (rawFiles.length === 0) return undefined
  const fileId = attachment.fetchMetadata?.fileId
  const fetchUrl = attachment.fetchMetadata?.url
  const url = attachment.url
  for (const file of rawFiles) {
    if (fileId && stringValue(file.id) === fileId) return file
    const dl = stringValue(file.url_private_download)
    const priv = stringValue(file.url_private)
    if (
      (fetchUrl && (dl === fetchUrl || priv === fetchUrl))
      || (url && (dl === url || priv === url))
    ) {
      return file
    }
  }
  return undefined
}

export type SlackAttachmentChannelContext = {
  channelId?: string
  channelType?: string
}

export function slackAttachmentChannelContext(
  raw: unknown,
  extraRaw?: unknown,
  threadId?: string
): SlackAttachmentChannelContext {
  const channelId =
    rawSlackRecordString(raw, 'channel')
    ?? rawSlackRecordString(extraRaw, 'channel')
    ?? slackChannelIdFromThreadId(threadId)
  const channelType =
    rawSlackRecordString(raw, 'channel_type')
    ?? rawSlackRecordString(extraRaw, 'channel_type')
  return { channelId, channelType }
}

function rawSlackRecordString(raw: unknown, key: string): string | undefined {
  for (const record of slackRawRecords(raw)) {
    const value = stringValue(record[key])
    if (value) return value
  }
  return undefined
}

function slackChannelIdFromThreadId(threadId: string | undefined): string | undefined {
  if (!threadId) return undefined
  for (const segment of threadId.split(':').slice(1)) {
    const first = segment.charAt(0)
    if (first === 'C' || first === 'D' || first === 'G') return segment
  }
  return undefined
}

export function isSlackHuddleCanvasFile(file: Record<string, unknown>): boolean {
  if (file.is_huddle_canvas === true) return true
  if (typeof file.huddle_summary_id === 'string' && file.huddle_summary_id.trim().length > 0) {
    return true
  }
  if (
    typeof file.huddle_transcript_file_id === 'string'
    && file.huddle_transcript_file_id.trim().length > 0
  ) {
    return true
  }
  const start = file.huddle_date_start
  if (start !== undefined && start !== null && start !== false) {
    if (typeof start !== 'string' || start.trim().length > 0) return true
  }
  return false
}

function isPrivateSlackChannelContext(context: SlackAttachmentChannelContext): boolean {
  const channelType = context.channelType?.toLowerCase()
  if (channelType === 'group' || channelType === 'im' || channelType === 'mpim') return true
  const channelId = context.channelId
  if (channelId && (channelId.startsWith('G') || channelId.startsWith('D'))) return true
  return false
}

function sharesBucketHasUser(
  shares: Record<string, unknown>,
  bucket: string,
  userId: string
): boolean {
  const bucketValue = shares[bucket]
  if (!isJsonObject(bucketValue)) return false
  for (const entries of Object.values(bucketValue)) {
    if (!Array.isArray(entries)) continue
    for (const entry of entries) {
      if (isJsonObject(entry) && entry.share_user_id === userId) return true
    }
  }
  return false
}

function sharesBucketNonEmpty(shares: Record<string, unknown>, bucket: string): boolean {
  const bucketValue = shares[bucket]
  return isJsonObject(bucketValue) && Object.keys(bucketValue).length > 0
}

const SLACK_HUDDLE_TITLE_CHANNEL_PATTERN = /(?:<|&lt;)#([CDG][A-Z0-9]{8,})(?:[|>]|&gt;)/g

export function extractSlackHuddleOriginChannelIds(file: Record<string, unknown>): Set<string> {
  const channelIds = new Set<string>()
  const titleBlocks = file.title_blocks
  if (titleBlocks !== undefined && titleBlocks !== null) {
    const stack: unknown[] = [titleBlocks]
    const seen = new Set<unknown>()
    while (stack.length > 0) {
      const node = stack.pop()
      if (node === null || typeof node !== 'object' || seen.has(node)) continue
      seen.add(node)
      if (Array.isArray(node)) {
        for (const item of node) stack.push(item)
        continue
      }
      if (isJsonObject(node)) {
        if (node.type === 'channel' && typeof node.channel_id === 'string') {
          const channelId = node.channel_id.trim()
          if (channelId.length > 0) channelIds.add(channelId)
        }
        for (const value of Object.values(node)) stack.push(value)
      }
    }
  }
  if (typeof file.title === 'string') {
    for (const match of file.title.matchAll(SLACK_HUDDLE_TITLE_CHANNEL_PATTERN)) {
      if (match[1]) channelIds.add(match[1])
    }
  }
  return channelIds
}

export function shouldSkipSlackHuddleAttachment(
  file: Record<string, unknown>,
  context: SlackAttachmentChannelContext
): boolean {
  if (!isSlackHuddleCanvasFile(file)) return false
  if (isPrivateSlackChannelContext(context)) return true
  if (file.is_public !== true) return true
  if (Array.isArray(file.ims) && file.ims.length > 0) return true

  const originChannelIds = extractSlackHuddleOriginChannelIds(file)
  for (const originChannelId of originChannelIds) {
    if (
      originChannelId.startsWith('G')
      || originChannelId.startsWith('D')
      || !context.channelId
      || originChannelId !== context.channelId
    ) {
      return true
    }
  }

  if (isJsonObject(file.shares) && file.skipped_shares !== true) {
    if (sharesBucketHasUser(file.shares, 'private', 'USLACKBOT')) return true
    const hasPublicSlackbotShare = sharesBucketHasUser(file.shares, 'public', 'USLACKBOT')
    if (!hasPublicSlackbotShare) {
      if (file.canvas_creator_id === 'USLACKBOT') return true
      if (
        (Array.isArray(file.groups) && file.groups.length > 0)
        || sharesBucketNonEmpty(file.shares, 'private')
        || (typeof file.private_channels_with_file_access_count === 'number'
          && file.private_channels_with_file_access_count > 0)
      ) {
        return true
      }
    }
    return false
  }

  if (file.skipped_shares === true) {
    if (context.channelType?.toLowerCase() !== 'channel') return true
    if (!context.channelId || !originChannelIds.has(context.channelId)) return true
    if (Array.isArray(file.groups) && file.groups.length > 0) return true
    if (isJsonObject(file.shares) && sharesBucketNonEmpty(file.shares, 'private')) return true
    if (
      typeof file.private_channels_with_file_access_count === 'number'
      && file.private_channels_with_file_access_count > 0
    ) {
      return true
    }
    return false
  }

  if (context.channelType && context.channelType.toLowerCase() !== 'channel') return true
  if (Array.isArray(file.groups) && file.groups.length > 0) return true
  if (
    typeof file.private_channels_with_file_access_count === 'number'
    && file.private_channels_with_file_access_count > 0
  ) {
    return true
  }
  return false
}

function slackRawFileAttachment(
  file: JsonObject,
  raw: unknown,
  options?: SlackbotV2Options
): Attachment {
  const url = stringValue(file.url_private_download) ?? stringValue(file.url_private)
  const fileId = stringValue(file.id)
  const mimeType = stringValue(file.mimetype)
  const fetchMetadata: Record<string, string> = {}
  const teamId = slackTeamId(raw)
  if (url) fetchMetadata.url = url
  if (teamId) fetchMetadata.teamId = teamId
  if (fileId) fetchMetadata.fileId = fileId
  return {
    fetchData: url && options ? () => fetchSlackRawFile(options, url) : undefined,
    fetchMetadata: Object.keys(fetchMetadata).length > 0 ? fetchMetadata : undefined,
    height: numberValue(file.original_h),
    mimeType,
    name: stringValue(file.name) ?? stringValue(file.title) ?? stringValue(file.id),
    size: numberValue(file.size),
    type: slackRawFileAttachmentType(mimeType),
    url,
    width: numberValue(file.original_w)
  }
}

// Where Slack serves private file downloads (url_private and
// url_private_download). A file's URL comes from event or API payload data, so
// it must not decide where the bot token goes, nor make the bot call a Web API
// method with it. Any other URL is refused rather than fetched without the
// token, so file metadata cannot point the bot at arbitrary hosts either. Only
// the first URL needs checking: fetch drops Authorization when a redirect
// leaves the origin.
const SLACK_FILE_ORIGINS = new Set(['https://files.slack.com', 'https://files.slack-gov.com'])

export const NON_SLACK_FILE_URL_ERROR = 'refusing to fetch a file outside Slack with the bot token'
export const SLACK_FILE_LOGIN_REDIRECT_ERROR =
  'Slack file download redirected to a Slack web/login page'
export const SLACK_FILES_DISABLED_ERROR = 'Slack file ingestion is disabled'

export function isSlackFileUrl(url: string): boolean {
  try {
    return SLACK_FILE_ORIGINS.has(new URL(url).origin)
  } catch {
    return false
  }
}

export function isSlackLoginRedirectUrl(rawUrl: string | undefined): boolean {
  if (!rawUrl) return false
  let parsed: URL
  try {
    parsed = new URL(rawUrl)
  } catch {
    return false
  }
  const host = parsed.hostname.toLowerCase().replace(/\.$/, '')
  const isSlackHost =
    host === 'slack.com'
    || host === 'slack-gov.com'
    || host.endsWith('.slack.com')
    || host.endsWith('.slack-gov.com')
  if (isSlackHost && host !== 'files.slack.com' && host !== 'files.slack-gov.com') {
    return true
  }
  const path = parsed.pathname.toLowerCase()
  if (path === '/signin' || path.startsWith('/signin/') || path.endsWith('/signin')) {
    return true
  }
  for (const key of parsed.searchParams.keys()) {
    if (key.toLowerCase() === 'redir') return true
  }
  return false
}

async function fetchSlackRawFile(options: SlackbotV2Options, url: string): Promise<Buffer> {
  if (options.disableFiles) throw new Error(SLACK_FILES_DISABLED_ERROR)
  if (!isSlackFileUrl(url)) throw new Error(NON_SLACK_FILE_URL_ERROR)
  const fetchFn = options.fetch ?? fetch
  const response = await fetchFn(url, {
    headers: { authorization: `Bearer ${options.botToken}` }
  })
  if (!response.ok) {
    throw new Error(`failed to fetch Slack file: ${response.status} ${response.statusText}`)
  }
  if (isSlackLoginRedirectUrl(response.url)) {
    throw new Error(SLACK_FILE_LOGIN_REDIRECT_ERROR)
  }
  return Buffer.from(await response.arrayBuffer())
}

function slackRawFileAttachmentType(mimeType: string | undefined): Attachment['type'] {
  if (mimeType?.startsWith('image/')) return 'image'
  if (mimeType?.startsWith('video/')) return 'video'
  if (mimeType?.startsWith('audio/')) return 'audio'
  return 'file'
}

function numberValue(value: JsonValue | undefined): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined
}

const SLACK_MESSAGE_URL_PATTERN = /^https:\/\/[^/\s]+\.slack\.com\/archives\/[A-Z0-9]+\/p\d+/i

export function serializeMessageLinks(
  links: readonly LinkPreview[] | undefined,
  raw: unknown
): SlackbotV2ApiMessageLink[] | undefined {
  return normalizeApiLinks([
    ...(links ?? []).map(serializeLinkPreview),
    ...extractRawSlackLinks(raw)
  ])
}

function serializeLinkPreview(link: LinkPreview): SlackbotV2ApiMessageLink {
  return {
    description: link.description,
    imageUrl: link.imageUrl,
    isSlackMessage: Boolean(link.fetchMessage) || isSlackMessageUrl(link.url),
    siteName: link.siteName,
    title: link.title,
    url: link.url
  }
}

function extractRawSlackLinks(raw: unknown): SlackbotV2ApiMessageLink[] {
  const links: SlackbotV2ApiMessageLink[] = []
  for (const record of slackRawRecords(raw)) {
    extractRawSlackBlockLinks(record.blocks, links)
    extractRawSlackTextLinks(record.text, links)
    extractRawSlackAttachmentLinks(record.attachments, links)
  }
  return links
}

function slackRawRecords(raw: unknown): JsonObject[] {
  const records: JsonObject[] = []
  const seen = new Set<JsonObject>()
  const add = (value: unknown): void => {
    if (!isJsonObject(value) || seen.has(value)) return
    records.push(value)
    seen.add(value)
  }

  add(raw)
  if (isJsonObject(raw)) {
    add(raw.event)
    add(raw.message)
    if (isJsonObject(raw.event)) add(raw.event.message)
  }
  return records
}

function extractRawSlackBlockLinks(
  value: JsonValue | undefined,
  links: SlackbotV2ApiMessageLink[]
): void {
  if (!Array.isArray(value)) return
  for (const block of value) extractRawSlackElementLinks(block, links)
}

function extractRawSlackElementLinks(
  value: JsonValue | undefined,
  links: SlackbotV2ApiMessageLink[]
): void {
  if (!isJsonObject(value)) return
  if (value.type === 'link') {
    const url = stringValue(value.url)
    if (url) links.push({ isSlackMessage: isSlackMessageUrl(url), url })
  }
  for (const key of ['elements', 'fields']) {
    const children = value[key]
    if (Array.isArray(children)) {
      for (const child of children) extractRawSlackElementLinks(child, links)
    }
  }
  extractRawSlackElementLinks(value.text, links)
  extractRawSlackElementLinks(value.accessory, links)
}

function extractRawSlackTextLinks(
  value: JsonValue | undefined,
  links: SlackbotV2ApiMessageLink[]
): void {
  const text = stringValue(value)
  if (!text) return
  for (const match of text.matchAll(/<([a-z]+:\/\/[^>|]+)(?:\|[^>]+)?>/gi)) {
    const url = match[1]
    if (url) links.push({ isSlackMessage: isSlackMessageUrl(url), url })
  }
}

function extractRawSlackAttachmentLinks(
  value: JsonValue | undefined,
  links: SlackbotV2ApiMessageLink[]
): void {
  if (!Array.isArray(value)) return
  for (const attachment of value) {
    if (!isJsonObject(attachment)) continue
    const url = stringValue(attachment.from_url) ?? stringValue(attachment.original_url)
    if (!url) continue
    links.push({
      description: stringValue(attachment.text),
      isSlackMessage: isSlackMessageUrl(url),
      siteName: stringValue(attachment.service_name),
      title: stringValue(attachment.title),
      url
    })
  }
}

function normalizeApiLinks(
  links: SlackbotV2ApiMessageLink[]
): SlackbotV2ApiMessageLink[] | undefined {
  const seen = new Set<string>()
  const normalized: SlackbotV2ApiMessageLink[] = []
  for (const link of links) {
    const url = link.url.trim()
    if (!url || seen.has(url)) continue
    seen.add(url)
    normalized.push({ ...link, url })
  }
  return normalized.length > 0 ? normalized : undefined
}

function isSlackMessageUrl(url: string): boolean {
  return SLACK_MESSAGE_URL_PATTERN.test(url)
}

function slackTeamId(raw: unknown): string | undefined {
  if (!isJsonObject(raw)) return undefined
  const team = raw.team
  if (typeof raw.team_id === 'string' && raw.team_id) return raw.team_id
  if (typeof team === 'string' && team) return team
  if (isJsonObject(team) && typeof team.id === 'string' && team.id) return team.id
  const user = raw.user
  if (isJsonObject(user) && typeof user.team_id === 'string' && user.team_id) {
    return user.team_id
  }
  return undefined
}

function rawSlackString(raw: unknown, key: string): string | undefined {
  if (!isJsonObject(raw)) return undefined
  return stringValue(raw[key])
}

export async function forwardToSessionApi(
  options: SlackbotV2Options,
  input: ForwardSessionInput,
  callbacks: ForwardSessionApiCallbacks = {}
): Promise<AsyncIterable<SlackbotV2RendererSource> | null> {
  const createStartedAtMs = nowMs()
  const created = await recordSessionApiOperation('create_session', () =>
    createSession(
      options,
      input.threadId,
      input.harnessType,
      input.defaultHarnessType,
      input.personaId,
      sessionRequesterMessage(input),
      // Only a turn that leaves attachments out for the sandbox to already
      // hold needs to know that the sandbox is still there.
      input.executeContextMessages?.some(item =>
        item.attachments.some(file => file.dataBase64Omitted === ATTACHMENT_ALREADY_PROVIDED)
      )
    ),
    sessionApiTimeoutMs(options),
    'create session'
  )
  if (!created.harnessType && options.enabledHarnesses?.length === 1) {
    throw new Error('The session API did not confirm its harness')
  }
  if (created.harnessType && !isHarnessEnabled(created.harnessType, options.enabledHarnesses)) {
    throw new Error(`Harness ${created.harnessType} is not enabled for this deployment`)
  }
  if (created.harnessType) input.metadataHarnessType = created.harnessType
  traceLog(options, 'slackbotv2_session_create_complete', input.trace, {
    harness_type: created.harnessType,
    harness_switched: created.harnessSwitched,
    persona_id: created.personaId,
    unavailable_requested_persona_id: created.unavailableRequestedPersonaId,
    phase_ms: elapsedMs(createStartedAtMs)
  })
  await callbacks.onSessionCreated?.(created)
  if (created.harnessSwitched) {
    await callbacks.onSessionRestarted?.()
  }
  // For a live Nanocode input Core alone decides whether to start or steer.
  // Slack's busy state chooses how to render the result, never where to send it.
  const message = input.executeMessage ?? input.followUp
  const command = input.metadataHarnessType === 'nanocode' ? message : undefined
  let execution: SlackbotV2ExecuteSessionResponse | undefined
  const executeStartedAtMs = nowMs()
  if (command && callbacks.shouldExecute && !(await callbacks.shouldExecute())) return null
  if (input.messages.length > 0 || command) {
    const appendStartedAtMs = nowMs()
    const messages = command && !input.messages.some(m => m.id === command.id)
      ? [...input.messages, command] : input.messages
    const result = await recordSessionApiOperation(
      'append_messages',
      () => appendSessionMessages(options, input, messages, command),
      sessionApiTimeoutMs(options),
      'append session messages'
    )
    execution = result.execution
    // A renderer already owns the thread. Queue only this new execution ID,
    // exactly as for a follow-up that missed its original target.
    const steering: SlackbotV2AppendSteering | undefined = execution && input.followUp
      ? { status: 'delivered', reason: 'missed_turn', execution_id: execution.execution_id }
      : execution ? undefined : result.steering
    traceLog(options, 'slackbotv2_session_append_complete', input.trace, {
      message_count: messages.length,
      phase_ms: elapsedMs(appendStartedAtMs),
      steering_execution_id: steering?.execution_id,
      steering_status: steering?.status
    })
    await callbacks.onMessagesAppended?.({ steering })
  } else {
    traceLog(options, 'slackbotv2_session_append_skipped', input.trace, {
      message_count: 0
    })
  }
  const executeMessage = input.executeMessage
  if (!executeMessage) return null
  if (!execution) {
    if (command || (callbacks.shouldExecute && !(await callbacks.shouldExecute()))) return null
    // Non-Nanocode harnesses still have the original execute API.
    execution = await recordSessionApiOperation('execute_session', async () =>
      executeSession(options, input.threadId, await executionRequest(options, input, executeMessage)),
      sessionApiTimeoutMs(options),
      'execute session'
    )
  }
  traceLog(options, 'slackbotv2_session_execute_complete', input.trace, {
    execution_id: execution.execution_id,
    phase_ms: elapsedMs(executeStartedAtMs)
  })
  let attachmentKeys: string[] = []
  if (execution.created === true) {
    attachmentKeys = input.metadataHarnessType === 'nanocode'
      ? executableAttachments(executeMessage, input.executeContextMessages).flatMap(file =>
          file.type === 'image' && file.fileId && file.dataBase64 && !file.fetchError ? [file.fileId] : []
        )
      : messageIdsWithAttachmentsInExecuteInput(executeMessage, input.executeContextMessages)
  }
  await callbacks.onExecutionStarted?.(execution, attachmentKeys)
  if (!input.openStream) return null

  return openSessionEventStream(options, input)
}

export const WORKFLOW_ACTION_PREFIX = 'centaur.workflow.action:'
export const SCHEDULE_CANCEL_ACTION = 'centaur.schedule.cancel'
/** Emitted by api-rs once a follow-up message reaches an active execution. */
export const SESSION_STEERING_DELIVERED_EVENT = 'session.steering_delivered'
/** Emitted by api-rs when a follow-up could not reach the still-running execution. */
export const SESSION_STEERING_FAILED_EVENT = 'session.steering_failed'
/**
 * Emitted by api-rs when the sandbox an execution runs in is ready, before
 * the execution's input is sent to it. Names the sandbox as `sandbox_id`.
 */
export const SESSION_SANDBOX_READY_EVENT = 'session.sandbox_ready'

export const SESSION_USER_INPUT_REQUESTED_EVENT = 'session.user_input.requested'
export const SESSION_USER_INPUT_RESOLVED_EVENT = 'session.user_input.resolved'

export const SESSION_ACCOUNT_APPROVAL_EVENT = 'session.account_approval'

/**
 * Account calls waiting in a thread. Without a person this lists only that they
 * exist. With one, api-rs records their decision, if any, and returns their view.
 */
export async function sessionAccountApprovals(
  options: SlackbotV2Options,
  threadId: string,
  person?: JsonObject
): Promise<{ viewer: string; approvals: import('./types').SessionAccountApproval[] }> {
  const action = person ? 'decide account approval' : 'list account approvals'
  const response = await fetchWithTimeout(
    options.fetch ?? globalThis.fetch,
    `${apiSessionUrl(options, threadId)}/account-approvals`,
    person
      ? { method: 'POST', headers: apiHeaders(options), body: JSON.stringify(person) }
      : { headers: apiHeaders(options, false) },
    sessionApiTimeoutMs(options),
    action
  )
  await ensureApiOk(response, action)
  return response.json()
}

export async function getSessionUserInput(
  options: SlackbotV2Options,
  threadId: string,
  requestId: string
): Promise<import('./types').SessionUserInputRequest> {
  const response = await fetchWithTimeout(
    options.fetch ?? globalThis.fetch,
    apiSessionUserInputUrl(options, threadId, requestId),
    { headers: apiHeaders(options, false) },
    sessionApiTimeoutMs(options),
    'get pending user input'
  )
  await ensureApiOk(response, 'get pending user input')
  return response.json()
}

export async function submitSessionUserInput(
  options: SlackbotV2Options,
  threadId: string,
  request: import('./types').SessionUserInputRequest,
  answers: import('./types').SessionUserInputAnswers,
  responderUserId: string
): Promise<void> {
  const response = await fetchWithTimeout(
    options.fetch ?? globalThis.fetch,
    apiSessionUserInputUrl(options, threadId, request.request_id),
    {
      method: 'POST',
      headers: apiHeaders(options),
      body: JSON.stringify({ execution_id: request.execution_id, answers, responder_user_id: responderUserId })
    },
    sessionApiTimeoutMs(options),
    'answer pending user input'
  )
  await ensureApiOk(response, 'answer pending user input')
  await response.body?.cancel()
}

const approvalDecisionMessages: Record<string, string> = {
  not_approver: 'You are not an approver for this action. Ask a designated approver to review it.',
  self_approval_not_allowed: 'You requested this action, and self-approval is disabled. Ask another designated approver to decide, or have someone else submit a new request.',
  policy_changed: 'The approval settings changed after this request was created. Start a new request using the current settings.',
  expired: 'This approval request expired. The action did not run. Start a new request to try again.',
  already_approved: 'This request has already been approved. No additional execution was started.',
  already_declined: 'This request was already declined, so the action did not run. Start a new request if you want to approve it.',
  cancelled: 'This request was cancelled. The action did not run. Start a new request if it is still needed.',
  executing: 'This action is already running. Its result will appear in this thread; do not submit it again.',
  succeeded: 'This action has already completed. Check its result in this thread. It will not run again from this request.',
  unknown: 'The action may have run, but its outcome could not be confirmed. Inspect the provider outcome before submitting another request.'
}

export function workflowActionFeedback(result: JsonObject | undefined): string | undefined {
  if (result?.outcome === 'unavailable') {
    // Never display arbitrary API error text or unknown reason codes in Slack.
    if (typeof result.reason === 'string' && Object.hasOwn(approvalDecisionMessages, result.reason)) {
      return approvalDecisionMessages[result.reason]
    }
    return 'This button could not be verified for the original request. Open the original approval card or check the request status.'
  }
  if (result?.outcome === 'accepted' || result?.outcome === 'duplicate') {
    if (result.status === 'approved') {
      return result.outcome === 'duplicate'
        ? 'Your approval is already recorded. No additional execution was started.'
        : 'Approved. The result will appear in this thread.'
    }
    if (result.status === 'declined') {
      return result.outcome === 'duplicate'
        ? 'You already declined this request. Start a new request if you want to approve it.'
        : 'Declined. The action will not run. Start a new request if you want to approve it.'
    }
  }
}

export async function dispatchSlackBlockAction(
  options: SlackbotV2Options,
  payload: SlackbotV2BlockActionPayload
): Promise<JsonObject | undefined> {
  if (payload.action_id === SCHEDULE_CANCEL_ACTION) return cancelScheduledTask(options, payload)
  const action = `dispatch Slack block action ${payload.action_id}`
  const workflowAction = payload.action_id.startsWith(WORKFLOW_ACTION_PREFIX)
  let body: JsonObject = { event_name: `slack.block_action.${payload.action_id}`, payload }
  if (workflowAction) {
    const match = payload.action_id.slice(WORKFLOW_ACTION_PREFIX.length)
      .match(/^([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}):([a-zA-Z0-9_-]{1,64})$/)
    if (!match || !payload.value
      || !payload.user_id || !payload.team_id || !payload.channel_id
      || !payload.message_ts || !payload.action_ts) {
      throw new Error('Invalid workflow button or click identity')
    }
    body = {
      button: payload.value,
      ...(payload.workflow_message ? { message: payload.workflow_message } : {}),
      idempotency_key: 'slack.button:' + createHash('sha256').update(JSON.stringify([
        payload.team_id, payload.channel_id, payload.user_id,
        payload.message_ts, payload.action_ts, payload.action_id
      ])).digest('hex'),
      click: {
        id: match[1]!, action: match[2]!, action_ts: payload.action_ts,
        channel_id: payload.channel_id, message_ts: payload.message_ts,
        team_id: payload.team_id, user_id: payload.user_id
      }
    }
  }
  const response = await recordSessionApiOperation(
    workflowAction ? 'start_workflow_from_button' : 'emit_workflow_event',
    () =>
      fetchWithTimeout(
        options.fetch ?? globalThis.fetch,
        new URL(
          workflowAction ? '/api/workflows/actions/invoke' : '/api/workflows/events',
          ensureTrailingSlash(options.apiUrl)
        ),
        {
          body: JSON.stringify(body),
          headers: apiHeaders(options),
          method: 'POST'
        },
        sessionApiTimeoutMs(options),
        action
      ),
    sessionApiTimeoutMs(options),
    action
  )
  if (workflowAction && response.status === 403) {
    const rejection: unknown = await response.json().catch(() => undefined)
    const reason = isJsonObject(rejection)
      && rejection.code === 'approval_decision_rejected'
      && typeof rejection.reason === 'string'
      && Object.hasOwn(approvalDecisionMessages, rejection.reason)
      ? rejection.reason : undefined
    return { outcome: 'unavailable', ...(reason ? { reason } : {}) }
  }
  await ensureApiOk(response, action)
  if (workflowAction) {
    const result: unknown = await response.json()
    if (!isJsonObject(result) || typeof result.created !== 'boolean' || typeof result.run_id !== 'string') {
      throw new Error('Workflow start API returned an invalid result')
    }
    return { ...result, outcome: result.created ? 'accepted' : 'duplicate' }
  }
}

async function cancelScheduledTask(
  options: SlackbotV2Options,
  payload: SlackbotV2BlockActionPayload
): Promise<JsonObject> {
  if (!/^tsk_[A-Za-z0-9]{1,64}$/.test(payload.value ?? '')
    || !payload.team_id || !payload.user_id || !payload.channel_id) {
    return { outcome: 'unavailable' }
  }
  const action = 'cancel scheduled task'
  return recordSessionApiOperation('cancel_scheduled_task', async () => {
    const response = await fetchWithTimeout(
      options.fetch ?? globalThis.fetch,
      new URL(`/api/slack/scheduled-tasks/${encodeURIComponent(payload.value!)}/cancel`, options.apiUrl),
      {
        method: 'POST', headers: apiHeaders(options),
        body: JSON.stringify({ team_id: payload.team_id, user_id: payload.user_id, channel_id: payload.channel_id })
      },
      sessionApiTimeoutMs(options), action
    )
    if (response.status === 403 || response.status === 404) {
      await response.body?.cancel()
      return { outcome: response.status === 403 ? 'forbidden' : 'unavailable' }
    }
    await ensureApiOk(response, action)
    const result: unknown = await response.json()
    if (!isJsonObject(result) || !isJsonObject(result.data)
      || result.data.id !== payload.value || result.data.enabled !== false) {
      throw new Error('Schedule cancellation API returned an invalid result')
    }
    return { outcome: 'cancelled' }
  }, sessionApiTimeoutMs(options), action)
}

export async function openSessionEventStream(
  options: SlackbotV2Options,
  input: Pick<
    ForwardSessionInput,
    'afterEventId' | 'executionId' | 'onEventId' | 'onInputDelivered' | 'ownsRender' | 'threadId' | 'trace'
  >
): Promise<AsyncIterable<SlackbotV2RendererSource>> {
  const open = (afterEventId: number) => recordSessionApiOperation('open_event_stream', () =>
    openSessionEventBody(options, input.threadId, afterEventId, input.executionId),
    sessionApiTimeoutMs(options),
    'stream events'
  )
  const started = nowMs()
  let reader = (await open(input.afterEventId))?.getReader()
  let closed = false
  traceLog(options, 'slackbotv2_session_events_opened', input.trace, {
    after_event_id: input.afterEventId,
    execution_id: input.executionId,
    phase_ms: elapsedMs(started)
  })

  // Resume the transport inside the same parser and Slack renderer. The input
  // cursor stays at the obligation's start for a fresh render or durable fallback.
  async function* events(): AsyncIterable<ParsedSessionEvent> {
    let cursor = input.afterEventId
    for (let attempt = 0; !closed; attempt++) {
      try {
        if (attempt > 0) {
          reader = (await open(cursor))?.getReader()
          if (closed) {
            await reader?.cancel()
            return
          }
        }
        if (reader) {
          for await (const event of parseSseEvents(reader)) {
            // Transport ended. Re-open the scoped GET from the last good frame.
            // The existing loop checks ownership and stops on a refused GET.
            if (input.executionId && event.event === 'session.stream_error') break
            if (event.id !== undefined) cursor = Math.max(cursor, event.id)
            yield event
          }
        }
        if (closed || !input.executionId) return
        // A scoped response ends at a terminal event. The parser stops there
        // itself, so reaching EOF here means the response was cut short.
      } catch (error) {
        if (closed) return
        if (!input.executionId || !isRetryableEventStreamError(error)) throw error
      }
      const delayMs = renderRetryDelayMs(attempt)
      traceLog(options, 'slackbotv2_session_events_reconnecting', input.trace, {
        after_event_id: cursor, execution_id: input.executionId, retry_delay_ms: delayMs
      })
      await sleep(delayMs)
      if (closed || (input.ownsRender && !(await input.ownsRender()))) return
    }
  }
  const parsed = parseSessionEventStream(events(), input)
  return {
    [Symbol.asyncIterator]: () => ({
      next: () => parsed.next(),
      async return() {
        // A generator queues return() behind a pending next(). Notify the
        // reconnect loop immediately and unblock any read already in progress.
        closed = true
        await reader?.cancel().catch(() => {})
        return parsed.return(undefined)
      }
    })
  }
}

/** Who acted, for api-rs to resolve. Their home team comes from users.info, never from the event. */
export async function slackActorMetadata(
  options: SlackbotV2Options, slackUserId: string
): Promise<JsonObject | undefined> {
  if (!options.slackHomeTeamId) return undefined
  const team = stringValue((await fetchSlackUserProfile(options, slackUserId))?.team_id)
  return {
    ...slackHomeTeamMetadata(options),
    slack_user_id: slackUserId,
    ...(team ? { slack_team_id: team } : {})
  }
}

/**
 * `slackUserId` names who asked to stop. An API client's verified turn accepts
 * a stop only from its own person. `executionId` limits the stop to that
 * execution; without it, the stop means whichever one is running.
 */
export async function interruptSessionExecution(
  options: SlackbotV2Options,
  threadId: string,
  reason: string,
  slackUserId?: string,
  executionId?: string
): Promise<SlackbotV2InterruptSessionResponse> {
  const metadata = slackUserId ? await slackActorMetadata(options, slackUserId) : undefined
  return recordSessionApiOperation(
    'interrupt_session',
    () => postInterruptSessionExecution(options, threadId, reason, metadata, executionId),
    sessionApiTimeoutMs(options),
    'interrupt session'
  )
}

const RESTART_CONTEXT_MAX_CHARS = 24_000

/**
 * Transcript of the Slack thread, fed to a freshly restarted harness as a
 * context preamble (the old harness's conversation state dies with its
 * sandbox). The current message is excluded — it rides in the same input line
 * as the actual user turn.
 */
export function harnessRestartPreamble(
  history: SlackbotV2ApiMessage[],
  currentMessageId: string,
  includedVersions?: Record<string, string>
): string | undefined {
  const lines: string[] = []
  for (const item of history) {
    if (item.id === currentMessageId) continue
    const text = slackMessagePromptText(item).trim()
    if (!text) continue
    const author = item.author.isMe
      ? 'assistant'
      : item.author.userName || item.author.fullName || 'user'
    lines.push(`[${author}]: ${text}`)
  }
  if (lines.length === 0) return undefined
  let transcript = lines.join('\n')
  if (transcript.length > RESTART_CONTEXT_MAX_CHARS) {
    transcript = `…(earlier messages truncated)\n${transcript.slice(-RESTART_CONTEXT_MAX_CHARS)}`
  } else if (includedVersions) {
    for (const item of history) {
      if (item.id !== currentMessageId && slackMessagePromptText(item).trim()) {
        includedVersions[item.id] = slackTextVersion(item)
      }
    }
  }
  return (
    'This Slack thread was just restarted on a different agent harness, so the previous '
    + 'agent\'s working state is gone. Transcript of the thread so far, for context:\n'
    + transcript
  )
}

export function sessionStreamError(error: unknown): RustSessionStreamEvent {
  return {
    data: { error: error instanceof Error ? error.message : String(error) },
    event: 'session.stream_error',
    eventKind: 'session.stream_error'
  }
}

/** Largest attachment we are willing to buffer in memory and inline as base64. */
export const MAX_INLINE_ATTACHMENT_BYTES = 100 * 1024 * 1024
const MAX_CODEX_INPUT_LINE_CHARS = 900 * 1024
const STAGED_ATTACHMENT_CHUNK_CHARS = 700 * 1024

/**
 * Stands in for the bytes of a thread attachment that an earlier turn gave
 * the session's sandbox. The harness saved that copy under its uploads
 * directory, which lasts as long as the sandbox does. Used only while the
 * session is still assigned to that sandbox, but the turn can find it gone
 * and run in a new one, so the text does not say the file is there.
 */
export const ATTACHMENT_ALREADY_PROVIDED =
  'not sent again: an earlier turn sent it to this session\'s sandbox, which saved it under the uploads '
  + 'directory. If it is not there, the sandbox was replaced; download it from the URL'

/** Stands in for the bytes of an attachment a new sandbox was not given. */
export const ATTACHMENT_NOT_FETCHED_FOR_SANDBOX =
  'not sent: it could not be fetched again after the session changed'

const IMAGE_ALREADY_PROVIDED =
  'image sent in an earlier turn of this conversation; use the file ID if needed'

/** Leave the file reference in Slack context without fetching its bytes again. */
export function attachmentAlreadyProvided(
  attachment: Attachment,
  destination: 'sandbox' | 'brain' = 'sandbox'
): SlackbotV2ApiAttachment {
  return {
    dataBase64Omitted: destination === 'brain' ? IMAGE_ALREADY_PROVIDED : ATTACHMENT_ALREADY_PROVIDED,
    fetchMetadata: attachment.fetchMetadata,
    fileId: attachment.fetchMetadata?.fileId,
    height: attachment.height,
    mimeType: attachment.mimeType,
    name: attachment.name,
    size: attachment.size,
    type: attachment.type,
    url: attachment.url,
    width: attachment.width
  }
}

function isAttachmentAlreadyProvided(attachment: SlackbotV2ApiAttachment): boolean {
  return !attachment.dataBase64 && (
    attachment.dataBase64Omitted === ATTACHMENT_ALREADY_PROVIDED ||
    attachment.dataBase64Omitted === IMAGE_ALREADY_PROVIDED
  )
}

/** Whether any attachment of `messages` is named as already provided. */
export function namesProvidedAttachments(messages: SlackbotV2ApiMessage[]): boolean {
  return messages.some(message => message.attachments.some(isAttachmentAlreadyProvided))
}

/**
 * `messages` with every attachment named as already provided marked as not
 * sent instead: for a sandbox that was never given those files, when they
 * could not be fetched for it either.
 */
export function withoutProvidedAttachments(
  messages: SlackbotV2ApiMessage[]
): SlackbotV2ApiMessage[] {
  return messages.map(message => ({
    ...message,
    attachments: message.attachments.map(attachment =>
      isAttachmentAlreadyProvided(attachment)
        ? { ...attachment, dataBase64Omitted: ATTACHMENT_NOT_FETCHED_FOR_SANDBOX }
        : attachment
    )
  }))
}

/**
 * The messages whose attachments the execute request for `message` gives the
 * harness in full: each one fetched, and carried with its bytes. A later turn
 * in the same sandbox need not fetch and send those again.
 *
 * Read from the attachments the request carries and nothing else. The thread
 * context holds a second copy of the current message, fetched separately,
 * which the request leaves out; counting it would hide a failed fetch of the
 * copy that was sent. An attachment named as already provided is not carried
 * either. A message with any attachment not carried is left out, so the next
 * turn tries it again.
 */
export function messageIdsWithAttachmentsInExecuteInput(
  message: SlackbotV2ApiMessage,
  contextMessages?: SlackbotV2ApiMessage[]
): string[] {
  return executeInputMessages(message, contextMessages)
    .filter(item =>
      item.attachments.length > 0
      && item.attachments.every(attachment =>
        Boolean(attachment.dataBase64) && !attachment.fetchError
      )
    )
    .map(item => item.id)
}

/**
 * The messages whose attachments an execute request for `message` carries:
 * the earlier ones from the thread context, then `message` itself.
 */
function executeInputMessages(
  message: SlackbotV2ApiMessage,
  contextMessages?: SlackbotV2ApiMessage[]
): SlackbotV2ApiMessage[] {
  return [...(contextMessages ?? []).filter(item => item.id !== message.id), message]
}

export async function serializeAttachment(
  attachment: Attachment,
  options?: SlackbotV2Options
): Promise<SlackbotV2ApiAttachment> {
  const serialized: SlackbotV2ApiAttachment = {
    fetchMetadata: attachment.fetchMetadata,
    fileId: attachment.fetchMetadata?.fileId,
    height: attachment.height,
    mimeType: attachment.mimeType,
    name: attachment.name,
    size: attachment.size,
    type: attachment.type,
    url: attachment.url,
    width: attachment.width
  }

  if (typeof attachment.size === 'number' && attachment.size > MAX_INLINE_ATTACHMENT_BYTES) {
    serialized.fetchError = attachmentTooLargeError(attachment.size)
    return serialized
  }

  try {
    const data = attachment.data ?? (await fetchAttachmentData(attachment, options))
    if (data) {
      // Re-check the actual byte count: Slack size metadata can be absent.
      const byteLength = data instanceof Blob ? data.size : data.byteLength
      if (byteLength > MAX_INLINE_ATTACHMENT_BYTES) {
        serialized.fetchError = attachmentTooLargeError(byteLength)
        return serialized
      }
      serialized.dataBase64 = await bytesToBase64(data)
    }
  } catch (error) {
    serialized.fetchError = error instanceof Error ? error.message : String(error)
  }

  return serialized
}

async function fetchAttachmentData(
  attachment: Attachment,
  options?: SlackbotV2Options
): Promise<Buffer | Blob | ArrayBuffer | undefined> {
  if (!attachment.fetchData) return undefined
  if (options?.disableFiles) throw new Error(SLACK_FILES_DISABLED_ERROR)
  if (!options) return attachment.fetchData()
  return withSlackApiTimeout(options, 'fetch Slack attachment', () =>
    attachment.fetchData?.() ?? Promise.resolve(undefined)
  )
}

function attachmentTooLargeError(bytes: number): string {
  return `attachment too large to inline (${bytes} bytes > ${MAX_INLINE_ATTACHMENT_BYTES} byte limit)`
}

async function bytesToBase64(data: Buffer | Blob | ArrayBuffer): Promise<string> {
  if (Buffer.isBuffer(data)) return data.toString('base64')
  const bytes = data instanceof ArrayBuffer ? data : await data.arrayBuffer()
  return Buffer.from(bytes).toString('base64')
}

const DEFAULT_HARNESS_TYPE = 'codex'

type RequesterIdentity = {
  githubHandle?: string
  githubHandleSource?: string
  githubUnavailableReason?: string
  slackDisplayName?: string
  slackEmail?: string
  slackMention?: string
  slackTeamId?: string
  slackUserId?: string
  slackUserName?: string
}

type RequesterIdentityCacheEntry = {
  expiresAtMs: number
  identity: RequesterIdentity
}

const REQUESTER_IDENTITY_CACHE_SUCCESS_TTL_MS = 6 * 60 * 60 * 1000
const REQUESTER_IDENTITY_CACHE_MISS_TTL_MS = 10 * 60 * 1000
const requesterIdentityCache = new Map<string, RequesterIdentityCacheEntry>()

export function clearRequesterIdentityCacheForTests(): void {
  requesterIdentityCache.clear()
}

type ConversationNameCacheEntry = {
  expiresAtMs: number
  name: string | null
}

const CONVERSATION_NAME_CACHE_SUCCESS_TTL_MS = 6 * 60 * 60 * 1000
const CONVERSATION_NAME_CACHE_MISS_TTL_MS = 10 * 60 * 1000
const conversationNameCache = new Map<string, ConversationNameCacheEntry>()

export function clearConversationNameCacheForTests(): void {
  conversationNameCache.clear()
}

type CreateSessionOutcome = {
  /** Stable across reuse, unlike updated_at. Thread keys can be reused. */
  sessionCreatedAt?: string
  /** The harness persisted by the API. */
  harnessType?: string
  /** The persona persisted by the API. Null means the session has no persona. */
  personaId?: string | null
  /** The unavailable persona ID replaced by the API during new-session creation. */
  unavailableRequestedPersonaId?: string
  /** Model the persona or bot pins for the session's harness; it overrides model and provider flags. */
  personaModel?: string
  /** The API restarted the thread onto the requested harness. */
  harnessSwitched: boolean
  /**
   * The sandbox the session's next execution runs in, when api-rs was asked
   * (`check_sandbox`) and found the session's sandbox still there, running or
   * paused (`reusable_sandbox_id`). A sandbox keeps its id, and its files,
   * through a pause and resume. Not the session's `sandbox_id`: that is its
   * last assignment, and api-rs replaces a sandbox that is gone only when
   * the execution starts. Still a prediction: a sandbox lost after the
   * check, or one that fails to resume, is replaced (`session.sandbox_ready`
   * names the sandbox the execution ran in).
   */
  sandboxId?: string
}

async function createSession(
  options: SlackbotV2Options,
  threadId: string,
  harnessType?: string,
  defaultHarnessType?: string,
  personaId?: string,
  message?: SlackbotV2ApiMessage,
  checkSandbox = false
): Promise<CreateSessionOutcome> {
  const defaultHarness = defaultHarnessType ?? options.defaultHarnessType ?? DEFAULT_HARNESS_TYPE
  const requested = harnessType ?? defaultHarness
  if (!isHarnessEnabled(requested, options.enabledHarnesses)) {
    throw new Error(`Harness ${requested} is not enabled for this deployment`)
  }
  // A single-harness client has no valid switch. Even on an older API, never
  // restart a retired thread, either on the first POST or after a conflict.
  const fixed = options.enabledHarnesses?.length === 1
  const response = await postCreateSession(
    options,
    threadId,
    harnessType,
    defaultHarness,
    personaId,
    message,
    harnessType ? (fixed ? 'reject' : 'restart') : undefined,
    checkSandbox
  )
  if (response.ok) {
    return sessionOutcomeFromResponse(response)
  }

  let body = ''
  try {
    body = await response.text()
  } catch {
    body = ''
  }
  // A thread is pinned to the harness it was created with; the API rejects a
  // differing harness_type with 409. A plain message on a thread created with
  // a non-default harness lands here: keep the thread alive on its existing
  // harness instead of failing the message.
  const existing = response.status === 409 ? existingHarnessFromConflict(body) : undefined
  if (!fixed && existing && existing !== requested) {
    const existingEnabled = isHarnessEnabled(existing, options.enabledHarnesses)
    const retry = await postCreateSession(
      options,
      threadId,
      existingEnabled ? existing : requested,
      undefined,
      personaId,
      message,
      existingEnabled ? undefined : 'restart',
      checkSandbox
    )
    await ensureApiOk(retry, 'create session')
    return sessionOutcomeFromResponse(retry)
  }
  throw new SessionApiError({
    action: 'create session',
    body,
    retryable: isRetryableApiStatus(response.status),
    status: response.status,
    statusText: response.statusText
  })
}

async function postCreateSession(
  options: SlackbotV2Options,
  threadId: string,
  harnessType: string | undefined,
  defaultHarnessType: string | undefined,
  personaId?: string,
  message?: SlackbotV2ApiMessage,
  onHarnessConflict?: 'reject' | 'restart',
  checkSandbox = false
): Promise<Response> {
  const fetchFn = options.fetch ?? fetch
  // The conversation name becomes the session principal's display name in
  // iron-control; resolve it here so it rides the create-session metadata that
  // api-rs reads when it registers the principal.
  const conversationName = message ? await resolveConversationName(options, message) : undefined
  let requesterIdentity: RequesterIdentity | undefined
  if (message && slackConversationKind(slackConversationId(message)) === 'dm') {
    requesterIdentity = await resolveRequesterIdentity(options, message)
  } else if (message && options.botSlug?.trim()) {
    // Named bots also check caller roles at creation. Only forward the IDs.
    const { slackUserId, slackTeamId } = await resolveRequesterIdentity(options, message)
    requesterIdentity = { slackUserId, slackTeamId }
  }
  const body: SlackbotV2CreateSessionRequest = {
    ...(harnessType ? { harness_type: harnessType } : { default_harness_type: defaultHarnessType }),
    metadata: {
      source: 'slackbotv2',
      platform: 'slack',
      thread_id: threadId,
      ...slackHomeTeamMetadata(options),
      ...sessionRequesterMetadata(message, requesterIdentity),
      ...(conversationName ? { slack_conversation_name: conversationName } : {})
    },
    ...(personaId ? { persona_id: personaId } : {}),
    ...(onHarnessConflict ? { on_harness_conflict: onHarnessConflict } : {}),
    ...(checkSandbox ? { check_sandbox: true } : {})
  }
  return fetchWithTimeout(
    fetchFn,
    apiSessionUrl(options, threadId),
    {
      method: 'POST',
      headers: apiHeaders(options),
      body: JSON.stringify(body)
    },
    sessionApiTimeoutMs(options),
    'create session'
  )
}

async function sessionOutcomeFromResponse(response: Response): Promise<CreateSessionOutcome> {
  try {
    const payload = await response.json()
    const payloadIsObject = isJsonObject(payload)
    const harnessType = rawSlackString(payload, 'harness_type')
    const personaId = payloadIsObject
      ? typeof payload.persona_id === 'string'
        ? payload.persona_id
        : 'persona_id' in payload
          ? null
          : undefined
      : undefined
    const unavailableRequestedPersonaId = rawSlackString(
      payload,
      'unavailable_requested_persona_id'
    )
    const personaModel = rawSlackString(payload, 'persona_model')
    const createdAt = payloadIsObject ? payload.created_at : undefined
    const sandboxId = rawSlackString(payload, 'reusable_sandbox_id')
    return {
      ...(stringValue(createdAt) || (Array.isArray(createdAt) && createdAt.length)
        ? { sessionCreatedAt: JSON.stringify(createdAt) } : {}),
      harnessSwitched: payloadIsObject && payload.harness_switched === true,
      ...(sandboxId ? { sandboxId } : {}),
      ...(harnessType ? { harnessType } : {}),
      ...(personaId !== undefined ? { personaId } : {}),
      ...(unavailableRequestedPersonaId ? { unavailableRequestedPersonaId } : {}),
      ...(personaModel ? { personaModel } : {})
    }
  } catch {
    return { harnessSwitched: false }
  }
}

function existingHarnessFromConflict(body: string): string | undefined {
  try {
    const payload = JSON.parse(body)
    if (isJsonObject(payload)) {
      const existing = stringValue(payload.existing_harness)
      if (existing) return existing
    }
  } catch {
    // fall through to message parsing
  }
  return /already exists with harness_type ([A-Za-z0-9_-]+)/.exec(body)?.[1]
}

function sessionRequesterMessage(input: ForwardSessionInput): SlackbotV2ApiMessage | undefined {
  return input.executeMessage ?? input.messages.find(message => message.author.isMe !== true)
}

function sessionRequesterMetadata(
  message?: SlackbotV2ApiMessage,
  identity?: RequesterIdentity
): JsonObject {
  // A channel append can steer an active turn, even before execute. Keep raw
  // authors in user_id and supply a requester only from a resolved identity.
  const slackChannelId = message ? slackConversationId(message) : undefined
  const rawDm = !identity && slackConversationKind(slackChannelId) === 'dm'
  const slackUserId = rawDm ? messageRequesterUserId(message) : identity?.slackUserId
  const slackTeamId = rawDm ? messageSlackTeamId(message) : identity?.slackTeamId
  const slackUserName = identity?.slackUserName ?? message?.author.userName
  const slackDisplayName = identity?.slackDisplayName ?? message?.author.fullName
  const slackEmail = identity?.slackEmail
  return {
    ...(slackUserId ? { slack_user_id: slackUserId } : {}),
    ...(slackTeamId ? { slack_team_id: slackTeamId } : {}),
    ...(slackChannelId ? { slack_channel_id: slackChannelId } : {}),
    ...(slackUserName ? { slack_user_name: slackUserName } : {}),
    ...(slackDisplayName ? { slack_display_name: slackDisplayName } : {}),
    ...(slackEmail ? { slack_user_email: slackEmail } : {}),
    ...(identity?.githubHandle ? { github_handle: identity.githubHandle } : {})
  }
}

function messageSlackTeamId(message: SlackbotV2ApiMessage | undefined): string | undefined {
  if (!message) return undefined
  return message.teamId || slackTeamId(message.raw) || rawSlackString(message.raw, 'team_id')
}

// Event-derived teams are trusted only when they name the bot's own workspace:
// Slack does not document the Connect payloads' `team` as the sender's home
// workspace, and the DM principal foreign id is keyed on this value. A foreign
// team must come from the users.info override in resolveRequesterIdentity.
// Without a resolved home team there is nothing to verify against, so the
// event team passes through.
function homeGatedTeamId(
  teamId: string | undefined,
  options: SlackbotV2Options
): string | undefined {
  if (!options.slackHomeTeamId) return teamId
  return teamId === options.slackHomeTeamId ? teamId : undefined
}

function messageRequesterUserId(message: SlackbotV2ApiMessage | undefined): string | undefined {
  if (!message) return undefined
  const rawUserId = rawSlackUserId(message.raw)
  const authorUserId = stringValue(message.author.userId)
  return authorUserId ?? rawUserId
}

async function resolveRequesterIdentity(
  options: SlackbotV2Options,
  message: SlackbotV2ApiMessage
): Promise<RequesterIdentity> {
  const slackUserId = messageRequesterUserId(message)
  const isDm = slackConversationKind(slackConversationId(message)) === 'dm'
  const identity: RequesterIdentity = {
    slackDisplayName: stringValue(message.author.fullName),
    slackMention: slackUserId ? `<@${slackUserId}>` : undefined,
    // In a shared channel, Slack Connect events can carry the host workspace's
    // team id for an external guest, so never fall back to the event-derived
    // team when users.info is unavailable. DMs keep the home-gated event
    // fallback.
    slackTeamId: isDm ? homeGatedTeamId(messageSlackTeamId(message), options) : undefined,
    slackUserId,
    slackUserName: stringValue(message.author.userName)
  }
  if (!identity.slackUserId) return identity

  // An allowed bot can have a Slack member ID. Keep its message attribution
  // and stream recipient, without allowing a cached profile to act as a human.
  const channelBot = !isDm && (message.author.isBot === true || isBotAuthoredSlackEvent(message.raw))
  const named = !!options.botSlug?.trim()
  if (channelBot && !named) return {}

  const cacheKey = requesterIdentityCacheKey(message, identity.slackUserId)
  const cached = !channelBot && cacheKey ? cachedRequesterIdentity(cacheKey) : undefined
  if (cached) return mergeRequesterIdentity(identity, cached)

  const profile = await fetchSlackUserProfile(options, identity.slackUserId)
  if (!isDm && (channelBot || profile?.is_bot === true)) {
    // Named bots check channel roles on both create and execute. Only a
    // profile-verified home team can qualify, never the event's delivery team.
    const team = stringValue(profile?.team_id)
    return named && team && team === options.slackHomeTeamId ? { slackTeamId: team } : {}
  }
  if (!profile) {
    identity.githubUnavailableReason = 'Slack profile could not be fetched'
    cacheRequesterIdentity(cacheKey, { ...identity, slackTeamId: undefined })
    return identity
  }

  identity.slackDisplayName =
    stringValue(profile.display_name)
    ?? stringValue(profile.real_name)
    ?? stringValue(profile.name)
    ?? identity.slackDisplayName
  // users.info `team_id` is the user's home workspace — authoritative over
  // event-derived teams, which can name the delivery workspace for Slack
  // Connect senders. The DM principal foreign id is keyed on this value.
  const verifiedTeamId = stringValue(profile.team_id)
  identity.slackTeamId = verifiedTeamId ?? identity.slackTeamId
  if (
    options.slackHomeTeamId
    && verifiedTeamId === options.slackHomeTeamId
  ) {
    identity.slackEmail = stringValue(profile.email) ?? identity.slackEmail
  }
  identity.slackUserName = stringValue(profile.name) ?? identity.slackUserName

  const github = extractGithubHandleFromSlackProfile(profile)
  if (github.handle) {
    identity.githubHandle = github.handle
    identity.githubHandleSource = github.source ?? 'Slack profile custom field'
  } else {
    identity.githubUnavailableReason = github.reason
  }
  if (profile.is_bot !== true) cacheRequesterIdentity(cacheKey, { ...identity, slackTeamId: verifiedTeamId })
  return identity
}

function requesterIdentityCacheKey(
  message: SlackbotV2ApiMessage,
  slackUserId: string
): string | undefined {
  const teamId = messageSlackTeamId(message)
  return teamId ? `slack:${teamId}:${slackUserId}` : `slack:${slackUserId}`
}

function cachedRequesterIdentity(cacheKey: string): RequesterIdentity | undefined {
  const cached = requesterIdentityCache.get(cacheKey)
  if (!cached) return undefined
  if (cached.expiresAtMs <= Date.now()) {
    requesterIdentityCache.delete(cacheKey)
    return undefined
  }
  return cached.identity
}

function cacheRequesterIdentity(cacheKey: string | undefined, identity: RequesterIdentity): void {
  if (!cacheKey) return
  const ttlMs = identity.githubHandle
    ? REQUESTER_IDENTITY_CACHE_SUCCESS_TTL_MS
    : REQUESTER_IDENTITY_CACHE_MISS_TTL_MS
  requesterIdentityCache.set(cacheKey, {
    expiresAtMs: Date.now() + ttlMs,
    identity: { ...identity }
  })
}

function mergeRequesterIdentity(
  fallback: RequesterIdentity,
  cached: RequesterIdentity
): RequesterIdentity {
  return {
    ...fallback,
    ...cached,
    slackDisplayName: cached.slackDisplayName ?? fallback.slackDisplayName,
    slackEmail: cached.slackEmail ?? fallback.slackEmail,
    slackMention: fallback.slackMention ?? cached.slackMention,
    // Cached identities carry the profile-verified team; the fallback's team
    // is message-derived and home-gated (see homeGatedTeamId).
    slackTeamId: cached.slackTeamId ?? fallback.slackTeamId,
    slackUserId: fallback.slackUserId ?? cached.slackUserId,
    slackUserName: cached.slackUserName ?? fallback.slackUserName
  }
}

async function fetchSlackUserProfile(
  options: SlackbotV2Options,
  userId: string
): Promise<JsonObject | null> {
  const token = options.botToken
  if (!token) return null
  if (options.fetch && !options.slackApiUrl) return null
  try {
    const [userPayload, profilePayload] = await Promise.all([
      slackApiGet(options, 'users.info', { user: userId }),
      slackApiGet(options, 'users.profile.get', { include_labels: 'true', user: userId })
    ])
    const user = isJsonObject(userPayload?.user) ? userPayload.user : undefined
    const userProfile = isJsonObject(user?.profile) ? user.profile : undefined
    const profile = isJsonObject(profilePayload?.profile) ? profilePayload.profile : userProfile
    if (!user && !profile) return null
    return {
      ...(user ?? {}),
      ...(userProfile ?? {}),
      ...(profile ?? {}),
      ...(user?.is_bot === true ? { is_bot: true } : {}),
      ...(profile?.fields ? { fields: profile.fields } : {}),
      ...(profile?.custom_fields ? { custom_fields: profile.custom_fields } : {})
    }
  } catch (error) {
    traceLog(
      options,
      'slackbotv2_slack_user_profile_lookup_failed',
      undefined,
      {
        error: errorMessage(error),
        slack_user_id: userId
      },
      'warn'
    )
    return null
  }
}

// Resolve the human-readable name for the conversation a message belongs to,
// used as the session principal's display name. A 1:1 DM principal keys on the
// user, so its name is the DM partner's display name (already resolved for the
// requester); a channel/group principal keys on the channel, so its name is the
// channel name fetched from Slack. Returns undefined when no name can be
// resolved, so the principal falls back to its synthetic id-based name.
async function resolveConversationName(
  options: SlackbotV2Options,
  message: SlackbotV2ApiMessage
): Promise<string | undefined> {
  const conversationId = slackConversationId(message)
  const kind = slackConversationKind(conversationId)
  if (kind === 'dm') {
    const identity = await resolveRequesterIdentity(options, message)
    return identity.slackDisplayName ?? identity.slackUserName ?? undefined
  }
  if (kind === 'channel' && conversationId) {
    return (await fetchSlackChannelName(options, conversationId)) ?? undefined
  }
  return undefined
}

// The conversation (channel/DM) id, preferring the raw event's `channel` field
// and falling back to the conversation segment of the thread key
// (`<source>:[<team>:]<conversation>[:<ts>]`). Slack ids carry their type in the
// first letter: C/G are channels/groups, D is a direct message.
function slackConversationId(message: SlackbotV2ApiMessage): string | undefined {
  const fromRaw = rawSlackString(message.raw, 'channel')
  if (fromRaw) return fromRaw
  for (const segment of message.threadId.split(':').slice(1)) {
    const first = segment.charAt(0)
    if (first === 'C' || first === 'D' || first === 'G') return segment
  }
  return undefined
}

function slackConversationKind(
  conversationId: string | undefined
): 'channel' | 'dm' | undefined {
  const first = conversationId?.charAt(0)
  if (first === 'D') return 'dm'
  if (first === 'C' || first === 'G') return 'channel'
  return undefined
}

async function fetchSlackChannelName(
  options: SlackbotV2Options,
  channelId: string
): Promise<string | null> {
  const token = options.botToken
  if (!token) return null
  if (options.fetch && !options.slackApiUrl) return null

  const cached = conversationNameCache.get(channelId)
  if (cached && cached.expiresAtMs > Date.now()) return cached.name

  let name: string | null = null
  try {
    const payload = await slackApiGet(options, 'conversations.info', { channel: channelId })
    const channel = isJsonObject(payload?.channel) ? payload.channel : undefined
    name = stringValue(channel?.name_normalized) ?? stringValue(channel?.name) ?? null
  } catch (error) {
    traceLog(
      options,
      'slackbotv2_slack_channel_name_lookup_failed',
      undefined,
      {
        channel_id: channelId,
        error: errorMessage(error)
      },
      'warn'
    )
    name = null
  }
  conversationNameCache.set(channelId, {
    expiresAtMs:
      Date.now() +
      (name ? CONVERSATION_NAME_CACHE_SUCCESS_TTL_MS : CONVERSATION_NAME_CACHE_MISS_TTL_MS),
    name
  })
  return name
}

export async function resolveSlackHomeTeamId(
  options: SlackbotV2Options
): Promise<string> {
  const payload = await slackApiGet(options, 'auth.test', {})
  const teamId = stringValue(payload?.team_id)
  if (!teamId) {
    throw new Error('Slack auth.test failed to resolve the bot home team ID')
  }
  return teamId
}

async function slackApiGet(
  options: SlackbotV2Options,
  method: string,
  params: Record<string, string>
): Promise<JsonObject | null> {
  const url = slackApiMethodUrl(options.slackApiUrl, method)
  for (const [key, value] of Object.entries(params)) url.searchParams.set(key, value)
  return withSlackApiTimeout(options, `Slack API ${method}`, async () => {
    const response = await fetchWithTimeout(
      fetch,
      url,
      {
        method: 'GET',
        headers: { authorization: `Bearer ${options.botToken}` }
      },
      slackApiTimeoutMs(options),
      `Slack API ${method}`
    )
    const payload = await response.json()
    if (!response.ok || !isJsonObject(payload) || payload.ok === false) return null
    return payload
  })
}

function slackApiMethodUrl(slackApiUrl: string | undefined, method: string): URL {
  return new URL(method, slackApiUrl ?? 'https://slack.com/api/')
}

const GITHUB_LABEL_RE = /\bgithub\b/i
const GITHUB_URL_RE = /github\.com\/([A-Za-z0-9-]{1,39})(?:[/?#]|$)/i
const GITHUB_PREFIX_RE = /\bgithub\s*[:=]\s*@?([A-Za-z0-9-]{1,39})\b/i
const GITHUB_HANDLE_RE = /^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$/

function extractGithubHandleFromSlackProfile(
  profile: JsonObject
): { handle?: string; source?: string; reason: string } {
  const fields = slackProfileCustomFields(profile)
  if (fields.length === 0) return { reason: 'no GitHub custom field found on Slack profile' }

  let sawGithubField = false
  for (const field of fields) {
    const labelMentionsGithub = GITHUB_LABEL_RE.test(field.label)
    const valueMentionsGithub = GITHUB_LABEL_RE.test(field.value)
    if (!labelMentionsGithub && !valueMentionsGithub) continue
    sawGithubField = true

    const source = field.label
      ? `Slack profile custom field "${field.label}"`
      : 'Slack profile custom field'
    const urlMatch = GITHUB_URL_RE.exec(field.value)
    const prefixedMatch = GITHUB_PREFIX_RE.exec(field.value)
    const handle =
      validGithubHandle(urlMatch?.[1] ?? '')
      ?? validGithubHandle(prefixedMatch?.[1] ?? '')
      ?? (labelMentionsGithub ? validGithubHandle(field.value) : undefined)
    if (handle) return { handle: `@${handle}`, source, reason: '' }
  }

  return {
    reason: sawGithubField
      ? 'GitHub profile field did not contain a valid GitHub handle'
      : 'no GitHub custom field found on Slack profile'
  }
}

function slackProfileCustomFields(profile: JsonObject): Array<{ label: string; value: string }> {
  const fields: Array<{ label: string; value: string }> = []
  collectSlackCustomFields(fields, profile.custom_fields)
  collectSlackCustomFields(fields, profile.fields)
  return fields
}

function collectSlackCustomFields(
  fields: Array<{ label: string; value: string }>,
  rawFields: unknown
): void {
  if (!isJsonObject(rawFields)) return
  for (const [key, rawValue] of Object.entries(rawFields)) {
    if (isJsonObject(rawValue)) {
      const value = stringValue(rawValue.value)
      if (value) {
        fields.push({
          label: stringValue(rawValue.label) ?? stringValue(rawValue.alt) ?? key,
          value
        })
      }
    } else {
      const value = stringValue(rawValue)
      if (value) fields.push({ label: key, value })
    }
  }
}

function validGithubHandle(value: string): string | undefined {
  const candidate = value.trim().replace(/^@/, '').replace(/\/+$/, '').split('/', 1)[0] ?? ''
  return GITHUB_HANDLE_RE.test(candidate) ? candidate : undefined
}

async function appendSessionMessages(
  options: SlackbotV2Options,
  input: ForwardSessionInput,
  messages: SlackbotV2ApiMessage[],
  command?: SlackbotV2ApiMessage
): Promise<{ steering?: SlackbotV2AppendSteering; execution?: SlackbotV2ExecuteSessionResponse }> {
  const fetchFn = options.fetch ?? fetch
  const { threadId } = input
  const executeId = (command ?? input.executeMessage)?.id
  const body: SlackbotV2AppendMessagesRequest = {
    messages: await Promise.all(messages.map(message => toSessionMessage(options, message, executeId))),
    start: command && await executionRequest(options, input, command)
  }
  const response = await fetchWithTimeout(
    fetchFn,
    apiSessionUrl(options, threadId, 'messages'),
    {
      method: 'POST',
      headers: apiHeaders(options),
      body: JSON.stringify(body)
    },
    sessionApiTimeoutMs(options),
    'append session messages'
  )
  await ensureApiOk(response, 'append session messages')
  const receipt: unknown = await response.json().catch(() => undefined)
  const steering = appendSteering(receipt)
  if (!command) return { steering }
  const execution = isJsonObject(receipt) ? receipt.execution : undefined
  if (isJsonObject(execution) && execution.ok === true && stringValue(execution.execution_id) &&
      execution.thread_key === sessionThreadKey(options, threadId) && typeof execution.status === 'string' &&
      (!steering || steering.status === 'no_active_execution' || steering.status === 'not_delivered')) {
    return { execution: execution as SlackbotV2ExecuteSessionResponse }
  }
  if (execution == null && (steering?.status === 'delivery_unknown' ||
      (steering?.status === 'delivered' && steering.execution_id))) return { steering }
  if (execution == null && steering?.status === 'not_delivered') {
    throw new SessionApiError({
      action: 'execute session', status: 403, retryable: false,
      statusText: 'Forbidden', body: 'The message was saved but the task was refused.'
    })
  }
  throw new TypeError('Invalid chat command receipt')
}

const APPEND_STEERING_STATUSES = new Set([
  'delivered',
  'delivery_unknown',
  'no_active_execution',
  'not_delivered'
])

function appendSteering(body: unknown): SlackbotV2AppendSteering | undefined {
  // No steering is valid for an ordinary append. A broken receipt must
  // never become permission to call /execute.
  if (!isJsonObject(body)) throw new TypeError('Invalid append receipt')
  if (body.steering == null) return undefined
  if (!isJsonObject(body.steering)) throw new TypeError('Invalid steering receipt')
  const status = stringValue(body.steering.status)
  if (!status || !APPEND_STEERING_STATUSES.has(status)) throw new TypeError('Unknown steering status')
  const executionId = stringValue(body.steering.execution_id)
  const steerId = stringValue(body.steering.steer_id)
  const reason = body.steering.reason
  return {
    status: status as SlackbotV2AppendSteering['status'],
    ...(executionId ? { execution_id: executionId } : {}),
    ...(steerId ? { steer_id: steerId } : {}),
    ...(reason === 'missed_turn' || reason === 'private_turn' || reason === 'target_ended' ? { reason } : {}),
    ...(body.steering.started_by_api_client === true ? { started_by_api_client: true } : {})
  }
}

async function executionRequest(
  options: SlackbotV2Options,
  input: ForwardSessionInput,
  message: SlackbotV2ApiMessage
): Promise<SlackbotV2ExecuteSessionRequest> {
  const {
    threadId, model, executeContextMessages: contextMessages, contextPreamble, reasoning, provider,
    metadataModel, metadataHarnessType, proactiveContext, generativeUiNote
  } = input
  const requesterIdentity = await resolveRequesterIdentity(options, message)
  const idleTimeoutMs = sessionIdleTimeoutMs(options)
  const recordedModel = metadataModel ?? model
  const interactive = !!requesterIdentity.slackUserId
    && supportsNativeUserInput(threadId, options.channelUserPolicy, options.threadAdmissionUrl)
  const body: SlackbotV2ExecuteSessionRequest = {
    idempotency_key: message.id,
    // Record the model this execution runs on (persona pin, else explicit
    // override, else the configured/baked harness default) so downstream
    // readers can show it. Metadata only; the harness receives `model` via
    // input_lines only when explicitly overridden, and api-rs sets a persona
    // pin itself.
    metadata: sessionMetadata(
      options,
      message,
      {
        action: 'execute',
        supports_user_input: interactive,
        supports_account_approval: interactive,
        ...(options.promptSuggestionsEnabled === true
          && options.agentViewEnabled === true
          && metadataHarnessType === 'claudecode'
          && /^slack:D[^:]+:[^:]+$/.test(threadId)
          ? { supports_prompt_suggestions: true } : {}),
        ...(recordedModel ? { model: recordedModel } : {}),
        ...(metadataHarnessType ? { harness_type: metadataHarnessType } : {})
      },
      requesterIdentity
    ),
    input_lines: toCodexInputLines(
      options,
      message,
      sessionThreadKey(options, threadId),
      model,
      requesterIdentity,
      contextMessages,
      contextPreamble,
      reasoning,
      provider,
      proactiveContext,
      generativeUiNote
    ),
    idle_timeout_ms: idleTimeoutMs,
    ...(options.maxDurationMs === undefined ? {} : { max_duration_ms: options.maxDurationMs })
  }
  return body
}

async function executeSession(
  options: SlackbotV2Options,
  threadId: string,
  body: SlackbotV2ExecuteSessionRequest
): Promise<SlackbotV2ExecuteSessionResponse> {
  const response = await fetchWithTimeout(
    options.fetch ?? fetch,
    apiSessionUrl(options, threadId, 'execute'),
    {
      method: 'POST',
      headers: apiHeaders(options),
      body: JSON.stringify(body)
    },
    sessionApiTimeoutMs(options),
    'execute session'
  )
  await ensureApiOk(response, 'execute session')
  return (await response.json()) as SlackbotV2ExecuteSessionResponse
}

async function postInterruptSessionExecution(
  options: SlackbotV2Options,
  threadId: string,
  reason: string,
  metadata?: JsonObject,
  executionId?: string
): Promise<SlackbotV2InterruptSessionResponse> {
  const fetchFn = options.fetch ?? fetch
  const response = await fetchWithTimeout(
    fetchFn,
    apiSessionUrl(options, threadId, 'interrupt'),
    {
      method: 'POST',
      headers: apiHeaders(options),
      body: JSON.stringify({ execution_id: executionId, reason, metadata })
    },
    sessionApiTimeoutMs(options),
    'interrupt session'
  )
  await ensureApiOk(response, 'interrupt session')
  return (await response.json()) as SlackbotV2InterruptSessionResponse
}

/**
 * Slack Connect workspaces admitted in the console. Bounded tightly because
 * the webhook waits on it before acknowledging Slack.
 */
export async function fetchSlackExternalTeamIds(options: SlackbotV2Options): Promise<string[]> {
  const action = 'read Slack external team ids'
  const response = await fetchWithTimeout(
    options.fetch ?? fetch,
    new URL('/api/slack/external-team-ids', ensureTrailingSlash(options.apiUrl)),
    { method: 'GET', headers: apiHeaders(options, false) },
    SLACK_EXTERNAL_TEAM_IDS_TIMEOUT_MS,
    action
  )
  await ensureApiOk(response, action)
  const body: unknown = await response.json()
  const teamIds = isJsonObject(body) ? body.slack_external_team_ids : undefined
  if (!Array.isArray(teamIds) || !teamIds.every(teamId => typeof teamId === 'string')) {
    throw new Error(`${action} returned an invalid response`)
  }
  return teamIds
}

async function ensureApiOk(response: Response, action: string): Promise<void> {
  if (response.ok) return
  let body = ''
  try {
    body = await response.text()
  } catch {
    body = ''
  }
  throw new SessionApiError({
    action,
    body,
    retryable: isRetryableApiStatus(response.status),
    status: response.status,
    statusText: response.statusText
  })
}

function isRetryableApiStatus(status: number): boolean {
  return status === 408 || status === 425 || status === 429 || status >= 500
}

async function openSessionEventBody(
  options: SlackbotV2Options,
  threadId: string,
  afterEventId: number,
  executionId?: string
): Promise<ReadableStream<Uint8Array> | null> {
  const fetchFn = options.fetch ?? fetch
  const url = new URL(apiSessionUrl(options, threadId, 'events'))
  url.searchParams.set('after_event_id', String(afterEventId))
  if (executionId) url.searchParams.set('execution_id', executionId)
  const response = await fetchWithTimeout(
    fetchFn,
    url.toString(),
    {
      method: 'GET',
      headers: apiHeaders(options, false)
    },
    sessionApiTimeoutMs(options),
    'stream events'
  )
  await ensureApiOk(response, 'stream events')
  return response.body
}

export function sessionThreadKey(options: Pick<SlackbotV2Options, 'botSlug'>, threadId: string): string {
  const slug = options.botSlug?.trim()
  if (!slug) return threadId
  if (threadId.startsWith('slack:')) {
    return `slack:bot:${slug}:${threadId.slice('slack:'.length)}`
  }
  return `slack:bot:${slug}:${threadId}`
}

function apiSessionUrl(
  options: Pick<SlackbotV2Options, 'apiUrl' | 'botSlug'>,
  threadId: string,
  suffix?: 'messages' | 'execute' | 'events' | 'interrupt'
): string {
  const threadKey = sessionThreadKey(options, threadId)
  const path = `/api/session/${encodeURIComponent(threadKey)}${suffix ? `/${suffix}` : ''}`
  return new URL(path, ensureTrailingSlash(options.apiUrl)).toString()
}

/** A native question of the bot's own session, so a named bot reads and answers under its slug. */
function apiSessionUserInputUrl(
  options: Pick<SlackbotV2Options, 'apiUrl' | 'botSlug'>,
  threadId: string,
  requestId: string
): string {
  return `${apiSessionUrl(options, threadId)}/user-input/${encodeURIComponent(requestId)}`
}

function ensureTrailingSlash(value: string): string {
  return value.endsWith('/') ? value : `${value}/`
}

export function apiHeaders(options: SlackbotV2Options, jsonBody = true): HeadersInit {
  const apiKey = options.apiKey ?? process.env.SLACKBOT_API_KEY
  return {
    ...(jsonBody ? { 'content-type': 'application/json' } : {}),
    ...(apiKey ? { authorization: `Bearer ${apiKey}` } : {})
  }
}

async function toSessionMessage(
  options: SlackbotV2Options,
  message: SlackbotV2ApiMessage,
  executeId?: string
): Promise<SlackbotV2SessionMessage> {
  // Slack may look idle while Magnify is running a turn. Authenticate the
  // current message on either path and keep older context out of steering.
  const history = executeId !== undefined && message.id !== executeId
  const requester = !history && !message.author.isMe && (message.isMention || message.id === executeId)
    ? await resolveRequesterIdentity(options, message)
    : undefined
  // The command is the user's message. Slack's view of the running turn and
  // profile enrichment can both change between deliveries of the same event.
  const context = requesterIdentityContext(requester)
  return {
    client_message_id: message.id,
    role: message.author.isMe ? 'assistant' : 'user',
    parts: sessionMessageParts(message),
    metadata: sessionMetadata(options, message, {
      ...(history ? { action: 'history' } : {}),
      ...(context ? { slack_requester_context: context } : {})
    }, requester)
  }
}

function sessionMessageParts(message: SlackbotV2ApiMessage): JsonValue[] {
  const parts: JsonValue[] = []
  const promptText = slackMessagePromptText(message)
  if (promptText.trim()) {
    parts.push({ type: 'text', text: promptText })
  }
  for (const attachment of message.attachments) {
    parts.push(sessionAttachmentPart(attachment))
  }
  return parts.length > 0 ? parts : [{ type: 'text', text: '' }]
}

function sessionAttachmentPart(attachment: SlackbotV2ApiAttachment): JsonObject {
  const part: JsonObject = { ...attachment, attachment_type: attachment.type, type: 'attachment' }
  if (
    typeof attachment.dataBase64 === 'string'
    && attachment.dataBase64.length > MAX_CODEX_INPUT_LINE_CHARS
  ) {
    delete part.dataBase64
    part.dataBase64Omitted = `${attachment.dataBase64.length} base64 chars omitted from stored session message`
  }
  return part
}

function sessionMetadata(
  options: SlackbotV2Options,
  message: SlackbotV2ApiMessage,
  extra: JsonObject = {},
  requesterIdentity?: RequesterIdentity
): JsonObject {
  return {
    source: 'slackbotv2',
    platform: 'slack',
    message_id: message.id,
    thread_id: message.threadId,
    is_mention: message.isMention,
    timestamp: message.timestamp,
    user_id: message.author.userId,
    user_name: message.author.userName,
    ...sessionSlackTextMetadata(message),
    ...slackHomeTeamMetadata(options),
    ...sessionRequesterMetadata(message, requesterIdentity),
    ...extra
  }
}

function slackHomeTeamMetadata(options: SlackbotV2Options): JsonObject {
  const slackHomeTeamId = stringValue(options.slackHomeTeamId)
  return slackHomeTeamId ? { slack_home_team_id: slackHomeTeamId } : {}
}

function sessionSlackTextMetadata(message: SlackbotV2ApiMessage): JsonObject {
  const fields: JsonObject = {}
  if (message.displayTextSource) fields.slack_text_source = message.displayTextSource
  const displayText = slackMessagePromptText(message)
  if (message.displayTextSource) fields.slack_display_text_chars = displayText.length
  if (typeof message.rawSlackBlockCount === 'number') {
    fields.slack_raw_block_count = message.rawSlackBlockCount
  }
  if (typeof message.rawSlackAttachmentCount === 'number') {
    fields.slack_raw_attachment_count = message.rawSlackAttachmentCount
  }
  if (message.links?.length) fields.slack_link_count = message.links.length
  return fields
}

function toCodexInputLines(
  options: SlackbotV2Options,
  message: SlackbotV2ApiMessage,
  threadId: string,
  model?: string,
  requesterIdentity?: RequesterIdentity,
  contextMessages?: SlackbotV2ApiMessage[],
  contextPreamble?: string,
  reasoning?: string,
  provider?: string,
  proactiveContext?: string,
  generativeUiNote?: string
): string[] {
  const staged = new Map<SlackbotV2ApiAttachment, string>()
  const lines: string[] = []
  for (const attachment of executableAttachments(message, contextMessages)) {
    if (!attachment.dataBase64) continue
    const inlineLine = toCodexInputLineWithStaged(
      options,
      message,
      threadId,
      staged,
      model,
      requesterIdentity,
      contextMessages,
      contextPreamble,
      reasoning,
      provider,
      proactiveContext,
      generativeUiNote
    )
    if (
      inlineLine.length <= MAX_CODEX_INPUT_LINE_CHARS
      && attachment.dataBase64.length <= MAX_CODEX_INPUT_LINE_CHARS
    ) {
      continue
    }
    const stagedAttachmentId = `att-${message.id}-${staged.size + 1}`
    staged.set(attachment, stagedAttachmentId)
    lines.push(...stagedAttachmentInputLines(attachment, stagedAttachmentId))
  }
  lines.push(
    toCodexInputLineWithStaged(
      options,
      message,
      threadId,
      staged,
      model,
      requesterIdentity,
      contextMessages,
      contextPreamble,
      reasoning,
      provider,
      proactiveContext,
      generativeUiNote
    )
  )
  return lines
}

function executableAttachments(
  message: SlackbotV2ApiMessage,
  contextMessages?: SlackbotV2ApiMessage[]
): SlackbotV2ApiAttachment[] {
  return executeInputMessages(message, contextMessages).flatMap(item => item.attachments)
}

function toCodexInputLineWithStaged(
  options: SlackbotV2Options,
  message: SlackbotV2ApiMessage,
  threadId: string,
  staged: Map<SlackbotV2ApiAttachment, string>,
  model?: string,
  requesterIdentity?: RequesterIdentity,
  contextMessages?: SlackbotV2ApiMessage[],
  contextPreamble?: string,
  reasoning?: string,
  provider?: string,
  proactiveContext?: string,
  generativeUiNote?: string
): string {
  return JSON.stringify({
    type: 'user',
    thread_key: threadId,
    client_user_message_id: message.id,
    trace_metadata: sessionMetadata(options, message, {
      action: 'execute',
      // `threadId` is the session key, which a named bot prefixes with its
      // slug. The channel policy is keyed by the Slack thread itself.
      supports_user_input: !!requesterIdentity?.slackUserId && supportsNativeUserInput(message.threadId, options.channelUserPolicy, options.threadAdmissionUrl)
    }, requesterIdentity),
    ...(model ? { model } : {}),
    ...(provider ? { provider } : {}),
    ...(reasoning ? { reasoning } : {}),
    message: {
      role: 'user',
      content: codexInputContent(
        message,
        staged,
        requesterIdentity,
        contextMessages,
        contextPreamble,
        proactiveContext,
        generativeUiNote
      )
    }
  })
}

function stagedAttachmentInputLines(
  attachment: SlackbotV2ApiAttachment,
  stagedAttachmentId: string
): string[] {
  const dataBase64 = attachment.dataBase64
  if (!dataBase64) return []
  const lines: string[] = []
  const chunkSize = STAGED_ATTACHMENT_CHUNK_CHARS - (STAGED_ATTACHMENT_CHUNK_CHARS % 4)
  for (let offset = 0, index = 0; offset < dataBase64.length; offset += chunkSize, index += 1) {
    const chunk = dataBase64.slice(offset, offset + chunkSize)
    lines.push(JSON.stringify({
      type: 'attachment.chunk',
      attachmentId: stagedAttachmentId,
      name: attachment.name,
      mimeType: attachment.mimeType,
      attachmentType: attachment.type,
      chunkIndex: index,
      final: offset + chunkSize >= dataBase64.length,
      dataBase64: chunk
    }))
  }
  return lines
}

function requesterIdentityContext(identity: RequesterIdentity | undefined): string | undefined {
  if (!identity?.slackUserId && !identity?.slackUserName && !identity?.githubHandle) return undefined
  const slackAttributionName = requesterSlackAttributionName(identity)

  const lines = [
    '# Requester Context',
    '',
    'The Slack user who prompted this turn is:',
    ...(identity.slackUserId ? [`- Slack user ID: ${identity.slackUserId}`] : []),
    ...(identity.slackMention ? [`- Slack mention: ${identity.slackMention}`] : []),
    ...(identity.slackUserName ? [`- Slack username: ${identity.slackUserName}`] : []),
    ...(identity.slackDisplayName ? [`- Slack display name: ${identity.slackDisplayName}`] : [])
  ]

  if (identity.githubHandle) {
    const githubLogin = identity.githubHandle.replace(/^@/, '')
    lines.push(
      `- GitHub handle from Slack profile: ${identity.githubHandle}`,
      `- GitHub handle source: ${identity.githubHandleSource ?? 'Slack profile custom field'}`,
      '- GitHub handle verified: yes',
      '',
      '## GitHub PR Attribution',
      '',
      '- If you create a GitHub PR for this Slack request, '
        + `the PR body MUST contain this standalone line: \`Prompted by: ${identity.githubHandle}\``,
      '- The credited prompter is the requester in this section, not the Slack thread OP/root author.',
      '- This is a GitHub PR body requirement, not a Slack response mention rule.',
      `- Assign the PR to the requester when possible: \`${githubLogin}\``
    )
  } else {
    const promptedBy = slackAttributionName ?? 'unknown Slack requester'
    lines.push(
      '- GitHub handle from Slack profile: unavailable',
      `- GitHub handle unavailable reason: ${identity.githubUnavailableReason ?? 'not resolved'}`,
      '- GitHub handle verified: no',
      '',
      '## GitHub PR Attribution',
      '',
      '- If you create a GitHub PR for this Slack request, '
        + `the PR body MUST contain this standalone line: \`Prompted by: ${promptedBy}\``,
      '- Use the requester\'s Slack display name or username because no verified GitHub '
        + 'handle is available.',
      '- Do not infer a GitHub username from Slack display name, real name, or email.',
      '- The credited prompter is the requester in this section, not the Slack thread OP/root author.',
      '- This is a GitHub PR body requirement, not a Slack response mention rule.'
    )
  }

  lines.push('', 'The user message follows in the next content block.', '---')
  return lines.join('\n')
}

function requesterSlackAttributionName(identity: RequesterIdentity): string | undefined {
  return (
    nonEmptyString(identity.slackDisplayName)
    ?? nonEmptyString(identity.slackUserName)
    ?? nonEmptyString(identity.slackMention)
    ?? nonEmptyString(identity.slackUserId)
  )
}

function nonEmptyString(value: string | undefined): string | undefined {
  const trimmed = value?.trim()
  return trimmed ? trimmed : undefined
}

function codexInputContent(
  message: SlackbotV2ApiMessage,
  staged: Map<SlackbotV2ApiAttachment, string> = new Map(),
  requesterIdentity?: RequesterIdentity,
  contextMessages?: SlackbotV2ApiMessage[],
  contextPreamble?: string,
  proactiveContext?: string,
  generativeUiNote?: string
): JsonValue[] {
  const content: JsonValue[] = []
  const slackSessionContext = buildSlackSessionContext(message.threadId, message.id)
  if (slackSessionContext) {
    content.push({ type: 'text', text: slackSessionContext })
  }
  const requesterContext = requesterIdentityContext(requesterIdentity)
  if (requesterContext) {
    content.push({ type: 'text', text: requesterContext })
  }
  if (contextPreamble?.trim()) {
    content.push({ type: 'text', text: contextPreamble })
  } else {
    const threadContext = slackThreadContext(message, contextMessages)
    if (threadContext) {
      content.push({ type: 'text', text: threadContext })
    }
  }
  for (const contextAttachment of slackThreadContextAttachments(message, contextMessages)) {
    content.push({
      type: 'text',
      text:
        `Earlier Slack thread attachment from ${slackContextAuthor(contextAttachment.message)}: `
        + attachmentDescription(contextAttachment.attachment)
    })
    content.push(
      codexAttachmentInput(contextAttachment.attachment, staged.get(contextAttachment.attachment))
    )
  }
  if (proactiveContext?.trim()) {
    content.push({ type: 'text', text: proactiveContext })
  }
  if (generativeUiNote) {
    content.push({ type: 'text', text: generativeUiNote })
  }
  const promptText = slackMessagePromptText(message)
  if (promptText.trim()) {
    content.push({ type: 'text', text: promptText })
  }
  for (const attachment of message.attachments) {
    content.push(codexAttachmentInput(attachment, staged.get(attachment)))
  }
  return content.length > 0 ? content : [{ type: 'text', text: 'continue' }]
}

type SlackThreadDestination = {
  channelId: string
  teamId?: string
  threadTs: string
}

const DEFAULT_SLACK_UPLOAD_CODE_MODE_TOOL = 'tools.slack.upload_file'
const CODE_MODE_UPLOAD_TOOL_PATTERN = /^tools\.[a-z0-9_]+\.[a-z0-9_]+$/

function slackUploadCodeModeTool(): string {
  const configured = nonEmptyString(process.env.SLACKBOTV2_CODE_MODE_UPLOAD_TOOL)
  return configured && CODE_MODE_UPLOAD_TOOL_PATTERN.test(configured)
    ? configured
    : DEFAULT_SLACK_UPLOAD_CODE_MODE_TOOL
}

const SLACK_MESSAGE_TS_PATTERN = /^\d+\.\d+$/

function buildSlackSessionContext(threadId: string, messageId: string): string | undefined {
  const destination = slackThreadDestination(threadId)
  if (!destination) return undefined

  const lines = [
    '# Slack Session Context',
    '',
    'Slack conversation for this turn:',
    ...(destination.teamId ? [`- session_context.slack.team_id: ${destination.teamId}`] : []),
    `- session_context.slack.channel_id: ${destination.channelId}`,
    `- session_context.slack.thread_ts: ${destination.threadTs}`,
    // The message that started this turn, so a link to the request needs no
    // thread fetch to find it.
    ...(SLACK_MESSAGE_TS_PATTERN.test(messageId)
      ? [`- session_context.slack.message_ts: ${messageId}`]
      : []),
    `- thread_key: ${threadId}`,
    '',
    'Use these IDs for thread reads. Do not recover this destination with Slack search.',
    // Only the native agent has `attach`. The other harnesses still upload by themselves.
    `Only if centaur_execute has no attach argument, upload files with Code Mode: ${slackUploadCodeModeTool()}({ channel: "${destination.channelId}", thread_ts: "${destination.threadTs}", path: "<file under the home directory>" })`,
    '---'
  ]
  return lines.join('\n')
}

export function slackThreadDestination(threadId: string): SlackThreadDestination | undefined {
  const parts = threadId.split(':')
  if (parts[0] !== 'slack') return undefined
  if (parts.length === 3 && parts[1] && parts[2]) {
    return { channelId: parts[1], threadTs: parts[2] }
  }
  if (parts.length === 4 && parts[1] && parts[2] && parts[3]) {
    return { teamId: parts[1], channelId: parts[2], threadTs: parts[3] }
  }
  return undefined
}

// Use Slack's source text before mention normalization and flag stripping.
// A later replies fetch can render the same message differently from the webhook.
export function slackTextVersion(message: SlackbotV2ApiMessage): string {
  const raw = isJsonObject(message.raw) ? message.raw : {}
  return createHash('sha256').update(JSON.stringify([
    raw.text ?? slackMessagePromptText(message), raw.blocks, raw.attachments, raw.edited
  ])).digest('base64url')
}

function slackThreadContext(
  currentMessage: SlackbotV2ApiMessage,
  contextMessages: SlackbotV2ApiMessage[] | undefined
): string | undefined {
  const priorMessages = (contextMessages ?? []).filter(message => message.id !== currentMessage.id)
  if (priorMessages.length === 0) return undefined

  const lines = [
    '# Slack Thread Context',
    '',
    'Earlier messages in this Slack thread, in chronological order:'
  ]
  for (const [index, message] of priorMessages.entries()) {
    const author = slackContextAuthor(message)
    const text = slackContextMessageText(message)
    lines.push('', `${index + 1}. ${author}:`, indentSlackContext(text || '[no text]'))
  }
  lines.push('', '# Current Request', '', 'The user message follows in the next content block.', '---')
  return lines.join('\n')
}

function slackThreadContextAttachments(
  currentMessage: SlackbotV2ApiMessage,
  contextMessages: SlackbotV2ApiMessage[] | undefined
): Array<{ attachment: SlackbotV2ApiAttachment; message: SlackbotV2ApiMessage }> {
  const attachments: Array<{
    attachment: SlackbotV2ApiAttachment
    message: SlackbotV2ApiMessage
  }> = []
  for (const message of contextMessages ?? []) {
    if (message.id === currentMessage.id) continue
    for (const attachment of message.attachments) {
      // The thread context above already lists it by name.
      if (isAttachmentAlreadyProvided(attachment)) continue
      attachments.push({ attachment, message })
    }
  }
  return attachments
}

function slackContextAuthor(message: SlackbotV2ApiMessage): string {
  const displayName = message.author.fullName || message.author.userName || message.author.userId
  const userId = message.author.userId && message.author.userId !== displayName
    ? ` (${message.author.userId})`
    : ''
  const bot = message.author.isBot === true ? ' bot' : ''
  return `${displayName || 'unknown'}${userId}${bot}`
}

function slackContextMessageText(message: SlackbotV2ApiMessage): string {
  const fields = [slackMessagePromptText(message).trim()]
  for (const attachment of message.attachments) {
    fields.push(attachmentDescription(attachment))
  }
  return fields.filter(Boolean).join('\n')
}

function indentSlackContext(text: string): string {
  return text
    .split('\n')
    .map(line => `   ${line}`)
    .join('\n')
}

function codexAttachmentInput(
  attachment: SlackbotV2ApiAttachment,
  stagedAttachmentId?: string
): JsonValue {
  if (stagedAttachmentId) {
    return {
      type: 'attachment',
      attachment_type: attachment.type,
      stagedAttachmentId,
      fileId: attachment.fileId,
      name: attachment.name,
      mimeType: attachment.mimeType,
      size: attachment.size
    }
  }
  if (attachment.dataBase64) {
    return {
      type: 'attachment',
      attachment_type: attachment.type,
      dataBase64: attachment.dataBase64,
      fileId: attachment.fileId,
      mimeType: attachment.mimeType,
      name: attachment.name,
      size: attachment.size
    }
  }
  return {
    type: 'text',
    text: attachmentDescription(attachment)
  }
}

function attachmentDescription(attachment: SlackbotV2ApiAttachment): string {
  const fields = [
    `name=${attachment.name ?? 'attachment'}`,
    `type=${attachment.type}`,
    attachment.fileId ? `file_id=${attachment.fileId}` : undefined,
    attachment.mimeType ? `mime=${attachment.mimeType}` : undefined,
    attachment.url ? `url=${attachment.url}` : undefined,
    attachment.dataBase64Omitted ? `content=${attachment.dataBase64Omitted}` : undefined,
    attachment.fetchError ? `fetch_error=${attachment.fetchError}` : undefined
  ].filter(Boolean)
  return `[Slack attachment: ${fields.join(' ')}]`
}

type ParsedSessionEvent = {
  data: string
  event?: string
  id?: number
}

async function* parseSessionEventStream(
  events: AsyncIterable<ParsedSessionEvent>,
  { executionId, onEventId, onInputDelivered }: Pick<
    ForwardSessionInput, 'executionId' | 'onEventId' | 'onInputDelivered'
  >
): AsyncGenerator<SlackbotV2RendererSource, void> {
  let sandboxId: string | undefined
  let imageFileIds: string[] | undefined
  // Reported before the event that shows it is yielded, so the caller has
  // recorded the delivery by the time it sees the turn end.
  const inputDelivered = async (): Promise<void> => {
    if (sandboxId) await onInputDelivered?.({ sandboxId })
    else if (imageFileIds) await onInputDelivered?.({ imageFileIds })
  }
  for await (const event of events) {
    if (typeof event.id === 'number') onEventId(event.id)
    if (event.event === 'session.user_message') {
      const data = sessionEventData(event)
      if (
        executionId && isJsonObject(data) && data.execution_id === executionId &&
        data.steered !== true
      ) {
        // Brain omits image_file_ids on text-only turns.
        imageFileIds = Array.isArray(data.image_file_ids)
          ? data.image_file_ids.filter((id): id is string => typeof id === 'string')
          : []
      }
      continue
    }
    if (event.event === SESSION_SANDBOX_READY_EVENT) {
      sandboxId = rawSlackString(sessionEventData(event), 'sandbox_id')
      continue
    }
    if (event.event === 'session.output.line') {
      const terminal = isTerminalCodexOutputLine(event.data)
      if (terminal && isSuccessfulTurnOutputLine(event.data)) await inputDelivered()
      yield {
        data: event.data,
        event: event.event,
        eventId: event.id,
        eventKind: event.event
      } satisfies RustSessionStreamEvent
      if (terminal) return
      continue
    }
    // Steering outcomes let the live renderer restore the assistant status
    // Slack hides when a follow-up message lands in the thread.
    if (
      event.event === 'session.activity_summary' ||
      event.event === SESSION_USER_INPUT_REQUESTED_EVENT ||
      event.event === SESSION_USER_INPUT_RESOLVED_EVENT ||
      event.event === SESSION_ACCOUNT_APPROVAL_EVENT ||
      event.event === SESSION_STEERING_DELIVERED_EVENT ||
      event.event === SESSION_STEERING_FAILED_EVENT
    ) {
      yield {
        data: sessionEventData(event),
        event: event.event,
        eventId: event.id,
        eventKind: event.event
      } satisfies RustSessionStreamEvent
      continue
    }
    if (event.event === 'session.execution_failed' || event.event === 'session.stream_error') {
      yield {
        data: { error: sessionErrorMessage(event) },
        event: event.event,
        eventId: event.id,
        eventKind: event.event
      } satisfies RustSessionStreamEvent
      return
    }
    if (event.event === 'session.execution_cancelled') {
      yield {
        data: sessionEventData(event),
        event: event.event,
        eventId: event.id,
        eventKind: event.event
      } satisfies RustSessionStreamEvent
      return
    }
    if (event.event === 'session.execution_completed') {
      await inputDelivered()
      yield {
        data: sessionEventData(event),
        event: event.event,
        eventId: event.id,
        eventKind: event.event
      } satisfies RustSessionStreamEvent
      return
    }
  }
}

async function* parseSseEvents(reader: ReadableStreamDefaultReader<Uint8Array>): AsyncIterable<ParsedSessionEvent> {
  // Tracks the underlying network connection. Each open stream occupies one
  // slot of Bun's global fetch pool (BUN_CONFIG_MAX_HTTP_REQUESTS, default
  // 256); the 2026-07-06 incident wedged Slackbot by leaking one abandoned
  // stream per completed turn until the pool was exhausted.
  slackbotMetrics.sessionEventStreamsOpen.inc()
  let connectionReleased = false
  const releaseConnection = (reason: 'cancelled' | 'done' | 'error') => {
    if (connectionReleased) return
    connectionReleased = true
    slackbotMetrics.sessionEventStreamsOpen.dec()
    slackbotMetrics.sessionEventStreamClosures.inc({ reason })
  }
  const decoder = new TextDecoder()
  let buffer = ''
  let eventName: string | undefined
  let eventId: number | undefined
  let data: string[] = []

  try {
    while (true) {
      let done: boolean
      let value: Uint8Array | undefined
      try {
        ;({ done, value } = await reader.read())
      } catch (error) {
        releaseConnection('error')
        throw error
      }
      if (done) {
        releaseConnection('done')
        break
      }
      buffer += decoder.decode(value, { stream: true })
      const lines = buffer.split(/\r?\n/)
      buffer = lines.pop() ?? ''

      for (const line of lines) {
        const emitted = parseSseLine(line, { data, eventId, eventName })
        data = emitted.state.data
        eventId = emitted.state.eventId
        eventName = emitted.state.eventName
        if (emitted.event) yield emitted.event
      }
    }

    // Only a blank line commits an SSE frame. A truncated tail is replayed
    // from the preceding complete event on the next connection.
  } finally {
    // Runs when a consumer abandons this generator early — typically
    // parseSessionEventStream returning on a terminal event. Cancelling the
    // reader closes the connection, freeing its fetch-pool slot and letting
    // api-rs drop the stream's server-side resources. Without this, every
    // completed turn leaked one connection until all outbound HTTP wedged.
    releaseConnection('cancelled')
    await reader.cancel().catch(() => {})
  }
}

function parseSseLine(
  line: string,
  state: {
    data: string[]
    eventId?: number
    eventName?: string
  }
): {
  event?: ParsedSessionEvent
  state: { data: string[]; eventId?: number; eventName?: string }
} {
  if (!line.trim()) {
    const event =
      state.data.length > 0
        ? { data: state.data.join('\n'), event: state.eventName, id: state.eventId }
        : undefined
    return { event, state: { data: [] } }
  }
  if (line.startsWith(':')) return { state }

  const separator = line.indexOf(':')
  const field = separator >= 0 ? line.slice(0, separator) : line
  const value = separator >= 0 ? line.slice(separator + 1).replace(/^ /, '') : ''
  if (field === 'event') return { state: { ...state, eventName: value } }
  if (field === 'id') {
    const id = Number.parseInt(value, 10)
    return { state: { ...state, eventId: Number.isFinite(id) ? id : undefined } }
  }
  if (field === 'data' && value !== '[DONE]') {
    return { state: { ...state, data: [...state.data, value] } }
  }

  return { state }
}

export function isTerminalCodexOutputLine(line: string): boolean {
  let payload: unknown
  try {
    payload = JSON.parse(line)
  } catch {
    // Non-JSON stdout lines (e.g. sandbox bootstrap notices) are noise, not a
    // signal that the turn finished; treating them as terminal drops the answer.
    return false
  }
  if (!isJsonObject(payload)) return false
  if (isRetryableCodexErrorNotification(payload)) return false

  return (
    payload.type === 'turn.completed' ||
    payload.type === 'turn.failed' ||
    payload.type === 'turn.done' ||
    payload.method === 'error' ||
    payload.method === 'turn/completed'
  )
}

/** The turn statuses api-rs completes an execution on (`turn_completion_status`). */
const SUCCESSFUL_TURN_STATUSES = new Set(['completed', 'succeeded', 'success'])

/**
 * Whether an output line is the harness ending a turn that succeeded. The
 * stream ends on this line, before api-rs reports the execution's own end, so
 * it is read here the way api-rs reads it: `turn/completed` also ends a turn
 * that failed (`status: "failed"`, which api-rs records as
 * `session.execution_failed`) or was interrupted (`session.execution_cancelled`).
 * Only a status that says the turn succeeded counts. A line without one does
 * not, and neither does a line that only reports an error.
 */
function isSuccessfulTurnOutputLine(line: string): boolean {
  let payload: unknown
  try {
    payload = JSON.parse(line)
  } catch {
    return false
  }
  if (!isJsonObject(payload)) return false
  if (payload.method !== 'turn/completed' && payload.type !== 'turn.completed') return false
  const params = isJsonObject(payload.params) ? payload.params : undefined
  // The places api-rs looks for the status, in its order.
  const status = [payload.turn, params?.turn, payload, params]
    .map(holder => (isJsonObject(holder) ? holder.status : undefined))
    .find(value => typeof value === 'string')
  return typeof status === 'string' && SUCCESSFUL_TURN_STATUSES.has(status)
}

function sessionEventData(event: ParsedSessionEvent): unknown {
  try {
    return JSON.parse(event.data)
  } catch {
    return event.data
  }
}

function sessionErrorMessage(event: ParsedSessionEvent, fallback?: string): string {
  let message = fallback ?? `${event.event ?? 'session error'}`
  try {
    const payload = JSON.parse(event.data)
    if (isJsonObject(payload)) {
      message = stringValue(payload.error) ?? stringValue(payload.message) ?? message
    }
  } catch {
    if (event.data.trim()) message = event.data.trim()
  }
  return message
}
