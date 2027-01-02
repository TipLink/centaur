import { assertSlackOk } from '@chat-adapter/slack/api'
import type { Thread } from 'chat'
import {
  SESSION_ACCOUNT_APPROVAL_EVENT, SessionApiError, sessionAccountApprovals, slackActorMetadata
} from './session-api'
import type { JsonObject, SessionAccountApproval, SlackbotV2Options, SlackbotV2RendererSource } from './types'
import { slackCall } from './user-input'
import { errorMessage, isJsonObject, stringValue } from './utils'

const PREFIX = 'centaur.account_approval:'
const REVIEW_ACTION = `${PREFIX}review`
const DECLINE_ACTION = `${PREFIX}decline`
const STATE_TTL_MS = 7 * 24 * 60 * 60 * 1000
const LOCK_TTL_MS = 120_000
const SUBMIT_ACK_TIMEOUT_MS = 2000
// Slack's limits for one text section and one modal.
const SECTION_TEXT_LIMIT = 3000
const FIELD_TEXT_LIMIT = 2000
const SECTION_FIELD_LIMIT = 10
const MODAL_BLOCK_LIMIT = 100
const MODAL_BYTE_LIMIT = 250_000
const HEADER_TEXT_LIMIT = 150
/** The question and the button of the actions we know. Slack allows 24 characters for each. */
const GMAIL_ACTIONS: Record<string, { choice: 'allow' | 'send'; title: string; button: string }> = {
  'Send email': { choice: 'send', title: 'Send this email?', button: 'Send email' },
  'Create unsent draft': { choice: 'allow', title: 'Save this draft?', button: 'Save draft' },
  'Replace unsent draft': { choice: 'allow', title: 'Replace this draft?', button: 'Replace draft' },
  'Read draft': { choice: 'allow', title: 'Read this draft?', button: 'Read draft' }
}
const NOT_YOURS = 'Only the person who asked can review this.'
const GONE = 'This request is no longer waiting. Nothing was approved here.'

type Card = { messageTs: string; closed?: boolean }
type Place = { channel: string; threadTs: string }

function cardKey(id: string): string { return `slackbotv2:account-approval:${id}` }

/**
 * The thread may have readers other than the account's owner, so its card says
 * only that a decision is waiting. The owner reads the details in a modal.
 * Returns false for other events, and 'waiting' while a decision is pending.
 */
export async function renderAccountApprovals(
  thread: Thread, event: SlackbotV2RendererSource, options: SlackbotV2Options
): Promise<false | 'handled' | 'waiting'> {
  const kind = 'eventKind' in event ? event.eventKind : event.event
  if (kind !== SESSION_ACCOUNT_APPROVAL_EVENT) return false
  const place = /^slack:([^:]+):([^:]+)$/.exec(thread.id)
  const state = options.state
  if (!state || !place) return 'handled'
  let waiting = false
  // A replayed stream may render the same event in two places at once.
  let lock = await state.acquireLock(cardKey(thread.id), LOCK_TTL_MS)
  for (let attempt = 0; !lock && attempt < 100; attempt++) {
    await new Promise(resolve => setTimeout(resolve, 50))
    lock = await state.acquireLock(cardKey(thread.id), LOCK_TTL_MS)
  }
  if (!lock) throw new Error('Account approval cards are being updated')
  try {
    for (const row of (await sessionAccountApprovals(options, thread.id)).approvals) {
      const card = await state.get<Card>(cardKey(row.approval_id))
      if (row.status !== 'pending') {
        // Stale buttons must not hide the task's answer. The API refuses them.
        if (card && !card.closed) await closeCard({ channel: place[1]!, ts: card.messageTs }, row, options)
          .catch(error => warn('slackbotv2_account_approval_close_failed', row.approval_id, error, options))
        continue
      }
      waiting = true
      if (card) continue
      const posted = await slackCall(options, 'chat.postMessage', {
        channel: place[1]!, thread_ts: place[2]!, client_msg_id: row.approval_id, ...openCard(row.approval_id)
      })
      assertSlackOk('chat.postMessage', posted)
      if (typeof posted.ts !== 'string') throw new Error('Slack approval card has no timestamp')
      await state.set(cardKey(row.approval_id), { messageTs: posted.ts } satisfies Card, STATE_TTL_MS)
    }
  } finally {
    await state.releaseLock(lock)
  }
  return waiting ? 'waiting' : 'handled'
}

/** Called only after Slack signature and external-team policy verification. */
export async function handleAccountApprovalInteraction(
  payload: Record<string, unknown> | null,
  options: SlackbotV2Options,
  keepAlive: (promise: Promise<unknown>) => void
): Promise<Response | null> {
  if (!payload) return null
  const user = isJsonObject(payload.user) ? stringValue(payload.user.id) : undefined
  if (payload.type === 'view_submission' && isJsonObject(payload.view)
    && payload.view.callback_id === REVIEW_ACTION) {
    return user ? submitReview(payload.view, user, options, keepAlive) : new Response('ok')
  }
  const action = (Array.isArray(payload.actions) ? payload.actions : []).find(item => isJsonObject(item)
    && (item.action_id === REVIEW_ACTION || item.action_id === DECLINE_ACTION))
  if (!isJsonObject(action)) return null
  const channel = isJsonObject(payload.channel) ? stringValue(payload.channel.id) : undefined
  const message = isJsonObject(payload.message) ? payload.message : undefined
  const ts = stringValue(message?.ts)
  const id = stringValue(action.value)
  if (!user || !channel || !ts || !id) return new Response('ok')
  const place: Place = { channel, threadTs: stringValue(message?.thread_ts) ?? ts }
  const card = { channel, ts }
  // Slack allows three seconds for this response and for the modal trigger.
  keepAlive(action.action_id === REVIEW_ACTION
    ? openReview({ id, place, card, user, trigger: payload.trigger_id }, options)
    : decline({ id, place, card, user }, options))
  return new Response('ok')
}

type Click = { id: string; place: Place; card: { channel: string; ts: string }; user: string }

async function openReview(click: Click & { trigger: unknown }, options: SlackbotV2Options): Promise<void> {
  let viewId: string | undefined
  try {
    // Open before any lookup, because the trigger expires after three seconds.
    const opened = await slackCall(options, 'views.open', {
      trigger_id: String(click.trigger), view: notice('Loading…')
    })
    assertSlackOk('views.open', opened)
    viewId = isJsonObject(opened.view) ? stringValue(opened.view.id) : undefined
    if (!viewId) throw new Error('Slack modal has no id')
    const row = await ownersView(click, options)
    if (!row) return await updateView(viewId, notice(NOT_YOURS), options)
    if (row.status !== 'pending' || !row.request || !row.payload_hash) {
      await updateView(viewId, notice(GONE), options)
      return await closeCard(click.card, row, options)
    }
    await updateView(viewId, reviewModal(row, click), options)
  } catch (error) {
    warn('slackbotv2_account_approval_review_failed', click.id, error, options)
    if (viewId) await updateView(viewId, notice('Could not load this request. Close this window and try again.'), options)
      .catch(() => undefined)
  }
}

async function decline(click: Click, options: SlackbotV2Options): Promise<void> {
  const tell = (text: string) => slackCall(options, 'chat.postEphemeral', {
    channel: click.card.channel, thread_ts: click.place.threadTs, user: click.user, text
  })
  try {
    const row = await ownersView(click, options)
    if (!row) { await tell(NOT_YOURS); return }
    if (row.status === 'pending' && row.payload_hash) {
      row.status = await decide(threadId(click.place), click.user,
        { id: click.id, choice: 'decline', payload_hash: row.payload_hash }, options)
    }
    await closeCard(click.card, row, options)
      .catch(error => warn('slackbotv2_account_approval_close_failed', click.id, error, options))
  } catch (error) {
    warn('slackbotv2_account_approval_decline_failed', click.id, error, options)
    const gone = error instanceof SessionApiError && error.status === 409
    await tell(gone ? 'This request is no longer waiting.' : 'Could not save that. Please try again.').catch(() => undefined)
  }
}

function isApprovalChoice(value: unknown): value is 'allow' | 'send' {
  return value === 'allow' || value === 'send'
}

async function submitReview(
  view: JsonObject, user: string, options: SlackbotV2Options, keepAlive: (promise: Promise<unknown>) => void
): Promise<Response> {
  let review: JsonObject
  try {
    const data: unknown = JSON.parse(String(view.private_metadata))
    if (!isJsonObject(data) || !isApprovalChoice(data.choice)) throw new Error('Invalid approval choice')
    review = data
  } catch {
    return new Response('Invalid approval', { status: 400 })
  }
  const id = String(review.id)
  const place: Place = { channel: String(review.channel_id), threadTs: String(review.thread_ts) }
  const decided = (async () => {
    try {
      const status = await decide(threadId(place), user,
        { id, choice: review.choice, payload_hash: String(review.payload_hash) }, options)
      await closeCard({ channel: place.channel, ts: String(review.message_ts) }, { approval_id: id, status }, options)
        .catch(error => warn('slackbotv2_account_approval_close_failed', id, error, options))
      return notice(status === 'allowed' ? 'Approved. The result will appear in the thread.' : GONE)
    } catch (error) {
      if (error instanceof SessionApiError && error.status === 409) return notice(GONE)
      if (error instanceof SessionApiError && error.status === 403) {
        // Only the owner is given this modal, so their account has changed since.
        return notice('Nothing was approved. Your account connection may have changed. Reconnect it and ask again.')
      }
      warn('slackbotv2_account_approval_submit_failed', id, error, options)
      // The decision may have been recorded before its reply was lost. A
      // repeat of the same decision never runs the call twice.
      return notice('Could not confirm your decision. Check the thread, then open the request again.')
    }
  })()
  let timer: ReturnType<typeof setTimeout> | undefined
  const first = await Promise.race([decided, new Promise<undefined>(resolve => {
    timer = setTimeout(() => resolve(undefined), SUBMIT_ACK_TIMEOUT_MS)
  })])
  clearTimeout(timer)
  if (!first) {
    keepAlive(decided.then(async result => {
      // Let Slack apply this response's view before it is replaced.
      await new Promise(resolve => setTimeout(resolve, 500))
      await updateView(String(view.id), result, options)
    }).catch(error => warn('slackbotv2_account_approval_result_failed', id, error, options)))
  }
  return Response.json({ response_action: 'update', view: first ?? notice('Saving your decision…') })
}

function threadId(place: Place): string { return `slack:${place.channel}:${place.threadTs}` }

/** Without a verified home team nobody can be identified, so the click fails and can be repeated. */
async function identify(user: string, options: SlackbotV2Options): Promise<JsonObject> {
  const person = await slackActorMetadata(options, user)
  if (!person?.slack_team_id) throw new Error('Could not verify the Slack user')
  return person
}

/** The request as the clicker may see it, or undefined when it is not theirs. */
async function ownersView(click: Click, options: SlackbotV2Options): Promise<SessionAccountApproval | undefined> {
  const person = await identify(click.user, options)
  try {
    const { viewer, approvals } = await sessionAccountApprovals(options, threadId(click.place), person)
    return approvals.find(row => row.approval_id === click.id && row.owner_principal === viewer)
  } catch (error) {
    if (error instanceof SessionApiError && error.status === 403) return undefined
    throw error
  }
}

async function decide(
  thread: string, user: string, decision: JsonObject, options: SlackbotV2Options
): Promise<string> {
  const person = await identify(user, options)
  const { approvals } = await sessionAccountApprovals(options, thread, { ...person, decision })
  return approvals.find(row => row.approval_id === decision.id)?.status ?? 'cancelled'
}

function openCard(id: string): JsonObject {
  const text = 'I need approval to use a connected account. Only the person who asked can review the details.'
  return { mrkdwn: false, text, blocks: [
    { type: 'section', text: { type: 'plain_text', text } },
    { type: 'actions', elements: [
      { type: 'button', style: 'primary', action_id: REVIEW_ACTION, value: id, text: { type: 'plain_text', text: 'Review' } },
      { type: 'button', action_id: DECLINE_ACTION, value: id, text: { type: 'plain_text', text: 'Decline' } }
    ] }
  ] }
}

async function closeCard(
  card: { channel: string; ts: string }, row: SessionAccountApproval, options: SlackbotV2Options
): Promise<void> {
  if (row.status === 'pending') return
  const text = row.status === 'allowed' ? 'Approved. Continuing the task.'
    : row.status === 'declined' ? 'Declined.'
      : row.status === 'expired' ? 'This request expired. Ask again to get a new one.'
        : 'This request is no longer waiting.'
  assertSlackOk('chat.update', await slackCall(options, 'chat.update', {
    channel: card.channel, ts: card.ts, text, blocks: [{ type: 'section', text: { type: 'plain_text', text } }]
  }))
  await options.state?.set(cardKey(row.approval_id),
    { messageTs: card.ts, closed: true } satisfies Card, STATE_TTL_MS)
}

function modal(title: string, blocks: JsonObject[], extra: JsonObject = {}): JsonObject {
  return { type: 'modal', title: { type: 'plain_text', text: title },
    close: { type: 'plain_text', text: 'Close' }, blocks, ...extra }
}

function notice(text: string): JsonObject {
  return modal('Approval request', [{ type: 'section', text: { type: 'plain_text', text } }])
}

function reviewModal(row: SessionAccountApproval, click: Click): JsonObject {
  const request = row.request!
  const known = request.service === 'Gmail' ? GMAIL_ACTIONS[request.action] : undefined
  const choice = row.required_decision
  if (!isApprovalChoice(choice)) return notice('Slack can’t approve this type of request. Nothing was approved.')
  const sends = choice === 'send'
  // A stale action label must not contradict the decision in the title, button or body.
  const labels = known?.choice === choice ? known : undefined
  const blocks: JsonObject[] = known ? [] : [{ type: 'section', text: { type: 'plain_text', text: request.action } }]
  blocks.push(...detailBlocks(request))
  const sendWarning = request.service === 'Gmail'
    ? 'This sends the email from your Gmail account. It can’t be unsent.'
    : `This sends a message from your ${request.service} account.`
  const change = request.effect === 'write' ? 'This will make a change in your account. ' : ''
  blocks.push({ type: 'context', elements: [{
    type: 'plain_text', text: sends ? sendWarning : `${change}Everyone in this thread can see the answer.`
  }] })
  const view = modal(labels?.title ?? (sends ? 'Confirm send?' : `Use your ${request.service}?`), blocks, {
    callback_id: REVIEW_ACTION,
    submit: { type: 'plain_text', text: labels?.button ?? (sends ? 'Send' : 'Allow') },
    private_metadata: JSON.stringify({
      channel_id: click.place.channel, thread_ts: click.place.threadTs, message_ts: click.card.ts,
      id: row.approval_id, payload_hash: row.payload_hash, choice
    })
  })
  // Never offer to approve text the person cannot read in full.
  return blocks.length > MODAL_BLOCK_LIMIT || Buffer.byteLength(JSON.stringify(view)) > MODAL_BYTE_LIMIT
    ? notice('This request is too long to show in Slack, so it can’t be approved here. Decline it and ask for a shorter one.')
    : view
}

/**
 * The same order as Magnify's approval card: short details as label and value
 * side by side, then a line, then the text that will be sent or saved. An
 * email's subject is the heading of its text when it fits in one.
 * Values are always plain text, so nothing in them can format or link.
 */
function detailBlocks(request: NonNullable<SessionAccountApproval['request']>): JsonObject[] {
  const last = request.details.at(-1)
  const content = last && (last.label === 'Body' || last.label === 'Message') ? last : undefined
  const before = content ? request.details.at(-2) : undefined
  const subject = request.service === 'Gmail' && before?.label === 'Subject'
    && before.value.trim() && before.value.length <= HEADER_TEXT_LIMIT ? before : undefined
  const blocks: JsonObject[] = []
  let fields: JsonObject[] = []
  for (const detail of request.details.filter(detail => detail !== content && detail !== subject)) {
    const label = request.service === 'Gmail' && detail.label === 'Account' ? 'From' : detail.label
    if (detail.value.length > FIELD_TEXT_LIMIT) {
      blocks.push({ type: 'header', text: { type: 'plain_text', text: label, emoji: false } }, ...textBlocks(detail.value))
      fields = []
      continue
    }
    if (!fields.length || fields.length === SECTION_FIELD_LIMIT) blocks.push({ type: 'section', fields: fields = [] })
    fields.push({ type: 'mrkdwn', text: `*${label.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')}*` },
      detail.value ? { type: 'plain_text', text: detail.value, emoji: false } : { type: 'mrkdwn', text: '_Empty_' })
  }
  if (content) blocks.push(...(blocks.length ? [{ type: 'divider' }] : []),
    ...(subject ? [{ type: 'header', text: { type: 'plain_text', text: subject.value, emoji: false } }] : []),
    ...textBlocks(content.value))
  return blocks
}

function textBlocks(value: string): JsonObject[] {
  if (!value) return [{ type: 'section', text: { type: 'mrkdwn', text: '_Empty_' } }]
  // Match code points so a split cannot bisect an emoji, which counts twice.
  return value.match(new RegExp(`.{1,${SECTION_TEXT_LIMIT / 2}}`, 'gsu'))!
    .map(text => ({ type: 'section', text: { type: 'plain_text', text, emoji: false } }))
}

async function updateView(id: string, view: JsonObject, options: SlackbotV2Options): Promise<void> {
  assertSlackOk('views.update', await slackCall(options, 'views.update', { view_id: id, view }))
}

function warn(event: string, id: string, error: unknown, options: SlackbotV2Options): void {
  options.logger?.warn(event, { approval_id: id, error: errorMessage(error) })
}
