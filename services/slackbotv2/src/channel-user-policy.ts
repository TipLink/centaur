/** Trusted ingress policy, independent of model instructions or sandbox state. */
export type ChannelUserPolicy = Readonly<Record<string, {
  team_id: string
  allowed_user_ids: readonly string[]
}>>

export function parseChannelUserPolicy(raw: string | undefined): ChannelUserPolicy {
  if (raw === undefined) return {}
  let value: unknown
  try { value = JSON.parse(raw) } catch { throw new Error('Invalid SLACKBOTV2_CHANNEL_USER_POLICY JSON') }
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('Invalid channel user policy')
  for (const [channel, rule] of Object.entries(value)) {
    if (!/^[CG][A-Z0-9]+$/.test(channel) || !rule || typeof rule !== 'object' || Array.isArray(rule)
      || Object.keys(rule).sort().join(',') !== 'allowed_user_ids,team_id'
      || typeof rule.team_id !== 'string' || !/^T[A-Z0-9]+$/.test(rule.team_id)
      || !Array.isArray(rule.allowed_user_ids) || rule.allowed_user_ids.length === 0
      || rule.allowed_user_ids.some((id: unknown) => typeof id !== 'string' || !/^[UW][A-Z0-9]+$/.test(id))
      || new Set(rule.allowed_user_ids).size !== rule.allowed_user_ids.length) {
      throw new Error('Invalid channel user policy rule')
    }
  }
  return value as ChannelUserPolicy
}

/** With `failClosed`, a channel the policy does not list (or no channel) is denied. */
export function channelUserAllowed(policy: ChannelUserPolicy | undefined,
  channel: unknown, team: unknown, user: unknown, failClosed = false): boolean {
  if (typeof channel !== 'string' || !policy || !Object.hasOwn(policy, channel)) return !failClosed
  const rule = policy[channel]!
  return team === rule.team_id && typeof user === 'string' && rule.allowed_user_ids.includes(user)
}

function object(value: unknown): Record<string, unknown> {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {}
}

function isNativeModal(payload: Record<string, unknown>): boolean {
  return payload.type === 'view_submission'
    && ['centaur.user_input:answer', 'centaur.account_approval:review'].includes(String(object(payload.view).callback_id))
}

/** Modal submissions carry the original channel in signed private metadata. */
export function slackWebhookChannels(payload: Record<string, unknown>): unknown[] {
  const event = object(payload.event)
  const channel = object(payload.channel)
  const container = object(payload.container)
  const channels = [event.channel, event.channel_id, payload.channel_id, channel.id, container.channel_id]
  if (isNativeModal(payload)) {
    const metadata = object(payload.view).private_metadata
    try { channels.push(object(JSON.parse(String(metadata))).channel_id) } catch { /* fail closed below */ }
  }
  return channels
}

/** Fixed-owner channels deliberately do not accept interactive controls. */
export function supportsNativeUserInput(
  threadId: string,
  policy: ChannelUserPolicy | undefined,
  threadAdmissionUrl: string | undefined
): boolean {
  const channel = /^slack:([^:]+):/.exec(threadId)?.[1]
  return !!channel && !(threadAdmissionUrl && policy && Object.hasOwn(policy, channel))
}

/** Filter only; Slack's SDK must still verify the original request before accepting it. */
export function channelWebhookAllowed(payload: Record<string, unknown>, policy: ChannelUserPolicy | undefined,
  failClosed = false): boolean {
  if (!failClosed && (!policy || !Object.keys(policy).length)) return true
  const event = object(payload.event)
  const team = object(payload.team)
  const user = object(payload.user)
  const message = object(event.message)
  // Check every advertised destination, so conflicting channel fields cannot
  // make the filter inspect one channel while the SDK acts on another.
  const channels = slackWebhookChannels(payload)
  const actor = payload.type === 'event_callback' ? event.user : (user.id ?? payload.user_id)
  const teamId = payload.team_id ?? team.id
  if (failClosed && (isDirectConversationType(event.channel_type)
    || !channels.some(id => typeof id === 'string'))) return false
  for (const id of channels) {
    // Absent fields name no destination; any present one must be listed.
    if (failClosed && id === undefined) continue
    if (!channelUserAllowed(policy, id, teamId, actor, failClosed)) return false
    // Do not use the original message author to authorize someone else's edit.
    // Edited/deleted events cannot start or repair protected-channel executions.
    if (typeof id === 'string' && policy && Object.hasOwn(policy, id)
      && (event.subtype === 'message_changed' || event.subtype === 'message_deleted'
        || event.bot_id || message.bot_id)) return false
  }
  // Native workflow buttons always have a channel. A missing destination must
  // not bypass the channel gate and then resolve to a protected workflow.
  if ((payload.type === 'block_actions' || isNativeModal(payload))
    && !channels.some(id => typeof id === 'string' && /^[CGD]/.test(id))) return false
  return true
}

function isDirectConversationType(value: unknown): boolean {
  return value === 'im' || value === 'mpim'
}

export type ComplianceIngressOptions = {
  channelUserPolicy?: ChannelUserPolicy
  expectedAppId?: string
  expectedTeamId?: string
  failClosedChannels?: boolean
}

/** Validates the opt-in Compliance ingress settings; unset values leave admission unchanged. */
export function parseComplianceIngress(input: ComplianceIngressOptions): Pick<ComplianceIngressOptions,
  'expectedAppId' | 'expectedTeamId' | 'failClosedChannels'> {
  if (input.expectedTeamId !== undefined && !/^T[A-Z0-9]+$/.test(input.expectedTeamId)) {
    throw new Error('Invalid SLACKBOTV2_EXPECTED_TEAM_ID')
  }
  if (input.expectedAppId !== undefined && !/^A[A-Z0-9]+$/.test(input.expectedAppId)) {
    throw new Error('Invalid SLACKBOTV2_EXPECTED_APP_ID')
  }
  if (input.failClosedChannels === true) {
    const policy = input.channelUserPolicy
    if (!policy || !Object.keys(policy).length) {
      throw new Error('SLACKBOTV2_FAIL_CLOSED_CHANNELS requires a nonempty SLACKBOTV2_CHANNEL_USER_POLICY')
    }
    if (input.expectedTeamId !== undefined
      && Object.values(policy).some(rule => rule.team_id !== input.expectedTeamId)) {
      throw new Error('SLACKBOTV2_CHANNEL_USER_POLICY team_id must match SLACKBOTV2_EXPECTED_TEAM_ID')
    }
  }
  return {
    ...(input.expectedAppId !== undefined ? { expectedAppId: input.expectedAppId } : {}),
    ...(input.expectedTeamId !== undefined ? { expectedTeamId: input.expectedTeamId } : {}),
    ...(input.failClosedChannels === true ? { failClosedChannels: true } : {})
  }
}

export function complianceIngressEnabled(options: ComplianceIngressOptions): boolean {
  return options.failClosedChannels === true
    || options.expectedTeamId !== undefined
    || options.expectedAppId !== undefined
}

/**
 * Signed payloads must name the expected workspace and app. Slack's
 * `url_verification` handshake carries neither, so callers admit it first.
 */
export function slackWebhookIdentityAllowed(payload: Record<string, unknown>,
  options: Pick<ComplianceIngressOptions, 'expectedAppId' | 'expectedTeamId'>): boolean {
  if (options.expectedAppId !== undefined && payload.api_app_id !== options.expectedAppId) return false
  const expectedTeam = options.expectedTeamId
  if (expectedTeam === undefined) return true
  const teams = [payload.team_id, object(payload.team).id].filter(team => team !== undefined)
  if (!teams.length || teams.some(team => team !== expectedTeam)) return false
  const authorizations = payload.authorizations
  if (authorizations === undefined) return true
  return Array.isArray(authorizations)
    && authorizations.every(authorization => object(authorization).team_id === expectedTeam)
}

/** Handler-side recheck of the webhook gate; a no-op unless a Compliance control is enabled. */
export function complianceActorAllowed(options: ComplianceIngressOptions, actor: {
  channel: unknown
  channelType?: unknown
  team: unknown
  user: unknown
}): boolean {
  if (options.expectedTeamId !== undefined && actor.team !== options.expectedTeamId) return false
  if (options.failClosedChannels !== true) return true
  return !isDirectConversationType(actor.channelType)
    && channelUserAllowed(options.channelUserPolicy, actor.channel, actor.team, actor.user, true)
}
