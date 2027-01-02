/**
 * Slack-only response metadata context line.
 *
 * Slackbotv2 appends a Block Kit `context` block according to the configured
 * metadata mode. The block is passed to the chat adapter via
 * `StreamOptions.stopBlocks`, which the adapter forwards to Slack's
 * `chat.stopStream` `blocks` argument. This keeps the rendering Slack-only and
 * out of the shared `@centaur/rendering` package used by Discord/Teams.
 */

import { configuredModels, configuredModelReasoning, findConfiguredModel } from './model-catalog'

const HARNESS_DISPLAY_NAMES: Record<string, string> = {
  amp: 'Amp',
  claudecode: 'Claude Code',
  codex: 'Codex',
  nanocode: 'Nanocode',
  pi: 'Pi',
  omp: 'OMP'
}

const REASONING_DISPLAY_NAMES: Record<string, string> = {
  none: 'None',
  minimal: 'Minimal',
  low: 'Low',
  medium: 'Medium',
  high: 'High',
  xhigh: 'XHigh',
  max: 'Max',
  ultra: 'Ultra'
}

const STANDARD_CODEX_REASONING_EFFORTS = new Set([
  'none',
  'low',
  'medium',
  'high',
  'xhigh'
])
const PRO_CODEX_REASONING_EFFORTS = new Set(['medium', 'high', 'xhigh'])
const CODEX_MODEL_REASONING_EFFORTS = new Set(['low', 'medium', 'high', 'xhigh'])
const GPT_5_6_REASONING_EFFORTS = new Set([
  ...STANDARD_CODEX_REASONING_EFFORTS,
  'max'
])
const GPT_6_ULTRA_REASONING_EFFORTS = new Set([
  'low',
  'medium',
  'high',
  'xhigh',
  'max',
  'ultra'
])
const GEMINI_4_REASONING_EFFORTS = new Set(['low', 'medium', 'high', 'xhigh'])
const GEMINI_3_FLASH_REASONING_EFFORTS = new Set(['low', 'medium', 'high'])
// Effort levels shared by the Claude adapter and the native Claude models below.
const CLAUDE_REASONING_EFFORTS = new Set(['low', 'medium', 'high', 'xhigh', 'max'])
// Match the exact Claude model IDs accepted by the Nanocode backend.
const NANOCODE_CLAUDE_MODELS = new Set([
  'claude-fable-5-1', 'claude-fable-5-2', 'claude-fable-5-5',
  'claude-opus-5-6', 'claude-opus-5-5', 'claude-sonnet-5-6', 'claude-sonnet-5-5', 'claude-haiku-5-5'
])
// Pi thinking levels (`none` runs with thinking off); applied per turn by the
// harness server. Pi clamps a level to what the selected model supports.
// OMP uses the same levels.
const PI_REASONING_EFFORTS = new Set(['none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max'])
// Older Claude models Claude Code limits to fewer effort levels (none for
// models without effort support); newer models support every level.
const NO_REASONING_EFFORTS: ReadonlySet<string> = new Set()
const CLAUDE_NO_XHIGH_REASONING_EFFORTS = new Set(['low', 'medium', 'high', 'max'])
const CLAUDE_REASONING_EFFORTS_BY_MODEL: Record<string, ReadonlySet<string>> = {
  'claude-haiku-4-5': NO_REASONING_EFFORTS,
  'claude-opus-4': NO_REASONING_EFFORTS,
  'claude-opus-4-0': NO_REASONING_EFFORTS,
  'claude-opus-4-1': NO_REASONING_EFFORTS,
  'claude-opus-4-5': new Set(['low', 'medium', 'high']),
  'claude-opus-4-6': CLAUDE_NO_XHIGH_REASONING_EFFORTS,
  'claude-sonnet-4': NO_REASONING_EFFORTS,
  'claude-sonnet-4-0': NO_REASONING_EFFORTS,
  'claude-sonnet-4-5': NO_REASONING_EFFORTS,
  'claude-sonnet-4-6': CLAUDE_NO_XHIGH_REASONING_EFFORTS
}
const CODEX_REASONING_EFFORTS_BY_MODEL: Record<string, ReadonlySet<string>> = {
  'gpt-5.2': STANDARD_CODEX_REASONING_EFFORTS,
  'gpt-5.2-codex': CODEX_MODEL_REASONING_EFFORTS,
  'gpt-5.4': STANDARD_CODEX_REASONING_EFFORTS,
  'gpt-5.4-mini': STANDARD_CODEX_REASONING_EFFORTS,
  'gpt-5.4-nano': STANDARD_CODEX_REASONING_EFFORTS,
  'gpt-5.4-pro': PRO_CODEX_REASONING_EFFORTS,
  'gpt-5.5': STANDARD_CODEX_REASONING_EFFORTS,
  'gpt-5.5-pro': PRO_CODEX_REASONING_EFFORTS,
  'gpt-5.6-luna': GPT_5_6_REASONING_EFFORTS,
  'gpt-5.6-sol': GPT_5_6_REASONING_EFFORTS,
  'gpt-5.6-terra': GPT_5_6_REASONING_EFFORTS,
  'gpt-6-astra': GPT_6_ULTRA_REASONING_EFFORTS,
  'gpt-6-sol': GPT_5_6_REASONING_EFFORTS,
  'gpt-6.1-sol': GPT_6_ULTRA_REASONING_EFFORTS,
  'gpt-6.1-terra': GPT_6_ULTRA_REASONING_EFFORTS,
  'gpt-6.2-astra': GPT_6_ULTRA_REASONING_EFFORTS,
  'gpt-6.2-sol': GPT_6_ULTRA_REASONING_EFFORTS,
  'gpt-6.3-astra': GPT_6_ULTRA_REASONING_EFFORTS,
  'gpt-6-luna': GPT_5_6_REASONING_EFFORTS
}

/** Slack mrkdwn requires `&`, `<`, `>` to be escaped in free text. */
export function escapeSlackMrkdwn(text: string): string {
  return text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
}

function titleCase(value: string): string {
  return value
    .split(/[\s_-]+/)
    .filter(Boolean)
    .map(word => word.charAt(0).toUpperCase() + word.slice(1))
    .join(' ')
}

/**
 * Maps a harness wire value (codex | claudecode | amp | omp) to a human display name.
 * Unknown harnesses fall back to a title-cased form of the raw value. Returns
 * undefined when no harness is provided.
 */
export function harnessDisplayName(harnessType: string | null | undefined): string | undefined {
  if (!harnessType) return undefined
  const key = harnessType.trim().toLowerCase()
  if (!key) return undefined
  return HARNESS_DISPLAY_NAMES[key] ?? titleCase(key)
}

/** Only the deployment knows the model and effort for an unflagged turn. */
export function defaultModelForHarness(
  harnessType: string | null | undefined,
  configured?: Record<string, string>
): string | undefined {
  if (!harnessType) return undefined
  const key = harnessType.trim().toLowerCase()
  return configured?.[key]?.trim() || undefined
}

export function defaultReasoningForHarness(
  harnessType: string | null | undefined,
  configured?: Record<string, string>
): string | undefined {
  if (!harnessType) return undefined
  const key = harnessType.trim().toLowerCase()
  return configured?.[key]?.trim().toLowerCase() || undefined
}

/** Resolves the effort the selected harness actually runs for this turn. */
export function effectiveReasoningForHarness(
  harnessType: string | null | undefined,
  requested?: string | null,
  configured?: Record<string, string>
): string | undefined {
  const key = harnessType?.trim().toLowerCase()
  // Claude Code, Pi, and OMP defaults depend on the model or harness, so only
  // a requested (already validated) effort is known.
  if (key === 'claudecode' || key === 'pi' || key === 'omp') {
    return requested?.trim().toLowerCase() || undefined
  }
  if (key !== 'codex' && key !== 'nanocode') return undefined
  return requested?.trim().toLowerCase() || defaultReasoningForHarness(key, configured)
}

/** Returns the requested effort only when the selected model supports it. */
export function reasoningForModel(
  harnessType: string | null | undefined,
  model: string | null | undefined,
  reasoning: string | null | undefined,
  provider?: string | null
): string | undefined {
  const harness = harnessType?.trim().toLowerCase()
  const selectedModel = model?.trim().toLowerCase()
  const effort = reasoning?.trim().toLowerCase()
  const customModel = harness === 'codex' ? findConfiguredModel(model, provider) : undefined
  if (customModel) return configuredModelReasoning(customModel, reasoning)
  if (harness === 'claudecode') {
    const supported =
      Object.entries(CLAUDE_REASONING_EFFORTS_BY_MODEL).find(
        ([modelId]) => selectedModel === modelId || selectedModel?.startsWith(`${modelId}-20`)
      )?.[1] ?? CLAUDE_REASONING_EFFORTS
    return effort && supported.has(effort) ? effort : undefined
  }
  if (harness === 'pi' || harness === 'omp') {
    return effort && PI_REASONING_EFFORTS.has(effort) ? effort : undefined
  }
  if (!selectedModel || !effort) return undefined
  if (harness !== 'codex' && harness !== 'nanocode') return undefined
  if (harness === 'nanocode' && model && NANOCODE_CLAUDE_MODELS.has(model.trim())) {
    if (model.trim() === 'claude-haiku-5-5' && effort === 'none') return effort
    return CLAUDE_REASONING_EFFORTS.has(effort) ? effort : undefined
  }
  if (harness === 'nanocode') {
    // Brain may be configured with a short model name (the chart defaults
    // to luna). Preserve the exact effort set of its resolved model.
    if (selectedModel === 'luna') return GPT_5_6_REASONING_EFFORTS.has(effort) ? effort : undefined
    if (['astra', 'sol', 'terra'].includes(selectedModel)) {
      return GPT_6_ULTRA_REASONING_EFFORTS.has(effort) ? effort : undefined
    }
    const bareModel = selectedModel.replace(/^(?:google|antigravity)\//, '')
    if (
      bareModel === 'neon' ||
      bareModel === 'hydrogen' ||
      bareModel === 'gemini-4-neon' ||
      bareModel === 'gemini-4-hydrogen'
    ) {
      return GEMINI_4_REASONING_EFFORTS.has(effort) ? effort : undefined
    }
    if (bareModel === 'gemini-3-flash-preview') {
      return GEMINI_3_FLASH_REASONING_EFFORTS.has(effort) ? effort : undefined
    }
  }
  if (selectedModel === 'gpt-5.6') {
    return GPT_5_6_REASONING_EFFORTS.has(effort) ? effort : undefined
  }
  const supported = Object.entries(CODEX_REASONING_EFFORTS_BY_MODEL).find(
    ([modelId]) => selectedModel === modelId || selectedModel.startsWith(`${modelId}-20`)
  )?.[1]
  return supported?.has(effort) ? effort : undefined
}

// Claude model IDs: family, dash-separated version, optional variant words,
// optional date snapshot (claude-opus-5-5, claude-haiku-4-5-20251001,
// claude-opus-5-fast).
const CLAUDE_MODEL_ID = /^claude-([a-z]+)((?:-\d{1,2})*)((?:-[a-z]+)*)(?:-\d{8})?$/
// GPT model IDs: version, optional variant words, optional date snapshot
// (gpt-5.2, gpt-5.4-pro, gpt-5.6-sol, gpt-5.2-2025-12-11).
const GPT_MODEL_ID = /^gpt-(\d+(?:\.\d+)?)((?:-[a-z]+)*)(?:-\d{4}-\d{2}-\d{2})?$/
// GPT codenames shown in place of the "GPT" prefix (gpt-5.6-sol -> "Sol 5.6").
const GPT_CODENAMES = new Set(['sol', 'luna', 'terra', 'astra'])
// Gemini model IDs: version and optional variant words (gemini-4-neon -> "Gemini 4 Neon").
const GEMINI_MODEL_ID = /^gemini-(\d+(?:\.\d+)?)((?:-[a-z]+)*)$/

/**
 * Formats a model ID for the footer as its product name: claude-opus-5-5 ->
 * "Opus 5.5", gpt-5.6-sol -> "Sol 5.6", gpt-5.2 -> "GPT 5.2",
 * gemini-4-neon / neon -> "Gemini 4 Neon",
 * gemini-4-hydrogen / hydrogen -> "Gemini 4 Hydrogen". Unrecognized
 * models (provider-prefixed IDs, o-series) are uppercased.
 */
export function modelDisplayName(model: string, provider?: string | null): string {
  const configured = findConfiguredModel(model, provider)
  if (configured) return configured.displayName
  const id = model.toLowerCase()
  if (id === 'neon') return 'Gemini 4 Neon'
  if (id === 'hydrogen') return 'Gemini 4 Hydrogen'
  const gemini = GEMINI_MODEL_ID.exec(id)
  if (gemini) {
    const [, version = '', variant = ''] = gemini
    return ['Gemini', version, titleCase(variant)].filter(Boolean).join(' ')
  }
  const gpt = GPT_MODEL_ID.exec(id)
  if (gpt) {
    const [, version = '', variant = ''] = gpt
    const word = variant.slice(1)
    if (GPT_CODENAMES.has(word)) return `${titleCase(word)} ${version}`
    return ['GPT', version, titleCase(variant)].filter(Boolean).join(' ')
  }
  const claude = CLAUDE_MODEL_ID.exec(id)
  if (!claude) return model.toUpperCase()
  const [, family = '', version = '', variant = ''] = claude
  return [titleCase(family), version.slice(1).replace(/-/g, '.'), titleCase(variant)]
    .filter(Boolean)
    .join(' ')
}

function reasoningDisplayName(reasoning: string | null | undefined): string | undefined {
  const key = reasoning?.trim().toLowerCase()
  if (!key) return undefined
  return REASONING_DISPLAY_NAMES[key] ?? titleCase(key)
}

export type SlackContextBlock = {
  type: 'context'
  elements: Array<{ type: 'mrkdwn'; text: string }>
}

export type SlackActionsBlock = {
  type: 'actions'
  block_id: string
  elements: Array<{
    type: 'button'
    action_id: string
    accessibility_label: string
    text: { type: 'plain_text'; text: string; emoji: true }
  }>
}

/** Blocks appended to a finalized streamed reply via chat.stopStream. */
export type SlackStopBlock = SlackContextBlock | SlackActionsBlock

/** Action and block id of the mute button on proactive replies. */
export const PROACTIVE_MUTE_ACTION_ID = 'slackbotv2.proactive.mute'

export const PROACTIVE_MUTED_NOTICE =
  ':mute: Proactive replies are off in this thread. Mention me to turn them back on.'

/** A small mute button that stops proactive replies in the thread. */
export function buildProactiveMuteBlock(): SlackActionsBlock {
  return {
    type: 'actions',
    block_id: PROACTIVE_MUTE_ACTION_ID,
    elements: [{
      type: 'button',
      action_id: PROACTIVE_MUTE_ACTION_ID,
      accessibility_label: 'Stop replying proactively in this thread',
      text: { type: 'plain_text', text: ':mute: Mute', emoji: true }
    }]
  }
}

/**
 * Relabels the mute button in a message's blocks as "Muted", leaving the rest
 * of the message unchanged. Returns undefined when the blocks carry no mute
 * button. A repeat click is harmless: muting is idempotent.
 */
export function proactiveMutedBlocks(blocks: readonly unknown[]): unknown[] | undefined {
  let replaced = false
  const next = blocks.map(block => {
    if (
      !block || typeof block !== 'object'
      || (block as { block_id?: unknown }).block_id !== PROACTIVE_MUTE_ACTION_ID
    ) return block
    const elements = (block as { elements?: unknown }).elements
    if (!Array.isArray(elements)) return block
    return {
      ...block,
      elements: elements.map(element => {
        if (
          !element || typeof element !== 'object'
          || (element as { action_id?: unknown }).action_id !== PROACTIVE_MUTE_ACTION_ID
        ) return element
        replaced = true
        return {
          ...element,
          accessibility_label: 'Proactive replies are muted in this thread',
          text: { type: 'plain_text', text: ':mute: Muted', emoji: true }
        }
      })
    }
  })
  return replaced ? next : undefined
}

export function personaFallbackNotice(
  unavailablePersonaId: string | undefined,
  personaId: string | null | undefined
): string | undefined {
  if (!unavailablePersonaId) return undefined
  return personaId
    ? `Persona "${unavailablePersonaId}" isn't available. Using "${personaId}" instead.`
    : `Persona "${unavailablePersonaId}" isn't available. Continuing without a persona.`
}

/** Builds a Slack context block containing response metadata or a notice. */
export function buildSlackResponseContextBlock(params: {
  harnessType?: string | null
  metadataEnabled?: boolean
  provider?: string | null
  model?: string | null
  notice?: string | null
  reasoning?: string | null
  serviceTier?: string | null
}): SlackContextBlock | undefined {
  const includeMetadata = params.metadataEnabled === true
  const notice = params.notice?.trim()
  if (!includeMetadata && !notice) return undefined
  const segments: string[] = []
  if (notice) segments.push(`:warning: ${escapeSlackMrkdwn(notice)}`)
  if (includeMetadata) {
    const model = params.model?.trim()
    if (model) segments.push(escapeSlackMrkdwn(modelDisplayName(model, params.provider)))
    const provider = configuredModels().find(entry => entry.provider === params.provider)
    if (provider) segments.push(escapeSlackMrkdwn(provider.providerName))
    const harness = harnessDisplayName(params.harnessType)
    if (harness) segments.push(escapeSlackMrkdwn(harness))
    const reasoning = reasoningDisplayName(params.reasoning)
    if (reasoning) segments.push(escapeSlackMrkdwn(reasoning))
    const serviceTier = params.serviceTier?.trim()
    if (serviceTier) segments.push(escapeSlackMrkdwn(titleCase(serviceTier)))
  }
  if (segments.length === 0) return undefined
  // Middot (U+00B7) with a space on each side, matching the bot's other
  // context lines.
  return {
    type: 'context',
    elements: [{ type: 'mrkdwn', text: segments.join(' · ') }]
  }
}
