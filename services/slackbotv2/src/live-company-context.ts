import pg from 'pg'
import { externalSlackTeamIdForHome, parseSlackWebhookPayload } from './slack-events'
import type { JsonObject, SlackbotV2Options } from './types'
import { errorMessage, isJsonObject, stringValue, traceWarn } from './utils'

/** The subtypes Company Context renders (RENDERED_SUBTYPES in slack_documents.rs). */
const CONTENT_SUBTYPES = new Set(['bot_message', 'file_share', 'me_message', 'thread_broadcast'])

/** Only channels the Company Context sync already covers; it alone owns the history_* columns. */
const SYNCED_PUBLIC_CHANNEL = `EXISTS (
  SELECT 1
  FROM company_context_system.slack_conversations
  WHERE conversation_id = $1
    AND kind = 'public_channel'
    AND history_synced_until IS NOT NULL
)`

/**
 * Same columns as `store_messages` in slack_tasks.rs. Slack does not order
 * deliveries, so an older version never replaces an edit or a tombstone.
 */
const UPSERT_MESSAGE = `
INSERT INTO company_context_system.slack_messages AS stored
  (conversation_id, message_ts, thread_ts, user_id, bot_id, subtype, text,
   reply_count, latest_reply_ts, edited_ts, occurred_at, raw_payload)
SELECT
  $1,
  message->>'ts',
  message->>'thread_ts',
  COALESCE(message->>'user', ''),
  COALESCE(message->>'bot_id', ''),
  message->>'subtype',
  COALESCE(message->>'text', ''),
  COALESCE((message->>'reply_count')::integer, 0),
  message->>'latest_reply',
  message->'edited'->>'ts',
  to_timestamp((message->>'ts')::double precision),
  message
FROM (SELECT $2::jsonb AS message) AS event
WHERE ${SYNCED_PUBLIC_CHANNEL}
ON CONFLICT (conversation_id, message_ts) DO UPDATE
SET thread_ts = EXCLUDED.thread_ts,
    user_id = EXCLUDED.user_id,
    bot_id = EXCLUDED.bot_id,
    subtype = EXCLUDED.subtype,
    text = EXCLUDED.text,
    reply_count = EXCLUDED.reply_count,
    latest_reply_ts = EXCLUDED.latest_reply_ts,
    edited_ts = EXCLUDED.edited_ts,
    raw_payload = EXCLUDED.raw_payload,
    last_seen_at = NOW(),
    updated_at = NOW()
WHERE EXCLUDED.subtype IS NOT DISTINCT FROM 'tombstone'
   OR (stored.subtype IS DISTINCT FROM 'tombstone'
       AND COALESCE(EXCLUDED.edited_ts, '') >= COALESCE(stored.edited_ts, ''))`

const DELETE_MESSAGE = `
DELETE FROM company_context_system.slack_messages
WHERE conversation_id = $1
  AND message_ts = $2
  AND ${SYNCED_PUBLIC_CHANNEL}`

const NOTIFY_INBOX = `SELECT pg_notify('fineas_inbox_refresh', 'slack_mention')`

/**
 * Live writes never use the main pool, which also holds thread locks and
 * dedupe. A write stuck behind a table lock fails here instead of stopping
 * the bot.
 */
export function createCompanyContextPool(
  connectionString: string,
  logger: SlackbotV2Options['logger']
): pg.Pool {
  const pool = new pg.Pool({
    connectionString,
    max: 2,
    connectionTimeoutMillis: 1_500,
    lock_timeout: 1_000,
    statement_timeout: 2_000,
    query_timeout: 2_000
  })
  pool.on('error', error => {
    logger?.warn('company context pool error', { error: errorMessage(error) })
  })
  return pool
}

type LiveSlackMessage = {
  channel: string
  /** The message as it now stands; absent once deleted. */
  message?: JsonObject
  ts: string
}

/**
 * Stores a public channel message, edit or deletion in Company Context as
 * Slack delivers it. The periodic history sync restores a missed message or
 * edit, so a failure is only logged.
 */
export function ingestLiveSlackMessage(
  rawBody: string,
  headers: Headers,
  options: SlackbotV2Options
): Promise<void> | null {
  const pool = options.companyContextPool
  const change = pool ? liveSlackMessage(rawBody, options.slackHomeTeamId) : null
  if (!pool || !change) return null
  // The first delivery reached this service. Replaying it minutes later could
  // restore a message deleted since, which the history sync never removes.
  if (change.message && headers.get('x-slack-retry-reason') === 'http_timeout') return null
  return storeLiveSlackMessage(pool, change).catch(error => {
    traceWarn(options, 'slackbotv2_live_company_context_failed', undefined, {
      error: errorMessage(error),
      slack_channel: change.channel,
      slack_message_ts: change.ts
    })
  })
}

async function storeLiveSlackMessage(pool: pg.Pool, change: LiveSlackMessage): Promise<void> {
  const { rowCount } = change.message
    ? await pool.query(UPSERT_MESSAGE, [change.channel, JSON.stringify(change.message)])
    : await pool.query(DELETE_MESSAGE, [change.channel, change.ts])
  if (rowCount) await pool.query(NOTIFY_INBOX)
}

function liveSlackMessage(rawBody: string, homeTeamId: string | undefined): LiveSlackMessage | null {
  const payload = parseSlackWebhookPayload(rawBody)
  if (!homeTeamId || payload?.type !== 'event_callback' || payload.team_id !== homeTeamId) return null
  const event = payload.event
  if (!isJsonObject(event) || event.type !== 'message' || event.channel_type !== 'channel') return null
  const channel = stringValue(event.channel)
  if (!channel || externalSlackTeamIdForHome(homeTeamId, event)) return null

  if (event.subtype === 'message_deleted') {
    const ts = stringValue(event.deleted_ts)
    return ts ? { channel, ts } : null
  }
  const changed = event.subtype === 'message_changed'
  const message = changed ? event.message : event
  if (!isJsonObject(message) || externalSlackTeamIdForHome(homeTeamId, message)) return null
  const subtype = stringValue(message.subtype)
  // Deleting a message that has replies changes it into a tombstone.
  if (subtype && !CONTENT_SUBTYPES.has(subtype) && !(changed && subtype === 'tombstone')) return null
  const ts = stringValue(message.ts)
  return ts ? { channel, message, ts } : null
}
