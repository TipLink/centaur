// Descriptions carry the user-facing aliases. Each states exactly when it
// applies so a bare family name ("sol") resolves to its default generation.
export const MODEL_CHOICES = [
  { value: 'claude-fable-5', description: 'Only when the user says "fable 5" (not 5.1 or 5.2).' },
  { value: 'claude-fable-5-1', description: 'Only when the user says "fable 5.1".' },
  { value: 'claude-fable-5-2', description: 'Fable: plain "fable", "claude fable", or "fable 5.2".' },
  { value: 'claude-haiku-4-5', description: 'Only when the user says "haiku 4.5".' },
  { value: 'claude-haiku-5-5', description: 'Haiku: plain "haiku" or "haiku 5.5".' },
  { value: 'claude-opus-4-7', description: 'Only when the user says "opus 4.7".' },
  { value: 'claude-opus-4-8', description: 'Only when the user says "opus 4.8".' },
  { value: 'claude-opus-5', description: 'Only when the user says "opus 5" (not 5.5, 5.6, or fast).' },
  { value: 'claude-opus-5-fast', description: 'Only when the user says "opus 5 fast".' },
  { value: 'claude-opus-5-5', description: 'Only when the user says "opus 5.5".' },
  {
    value: 'claude-opus-5-6',
    description:
      'Default Claude model: plain "opus", "opus 5.6", or "claude" / "using claude:" with no other Claude model named.'
  },
  { value: 'claude-sonnet-4-6', description: 'Only when the user says "sonnet 4.6".' },
  { value: 'claude-sonnet-5', description: 'Only when the user says "sonnet 5" (not 5.5).' },
  { value: 'claude-sonnet-5-5', description: 'Sonnet: plain "sonnet" or "sonnet 5.5".' },
  {
    value: 'deep',
    description: 'Amp deep model. Only when the user asks for "the deep model" or "deep mode"; naming Amp alone does not select it.'
  },
  {
    value: 'fast',
    description: 'Amp fast model. Only when the user asks for "the fast model" or "fast mode"; naming Amp alone does not select it.'
  },
  {
    value: 'gemini-4-hydrogen',
    description: 'Hydrogen: plain "hydrogen", "gemini hydrogen", or "gemini 4 hydrogen".'
  },
  {
    value: 'gemini-4-neon',
    description: 'Neon: plain "neon", "gemini neon", or "gemini 4 neon".'
  },
  { value: 'gpt-5.4', description: 'Only when the user says "5.4", "gpt 5.4", or "codex 5.4" with no suffix.' },
  { value: 'gpt-5.4-mini', description: 'Only when the user says "5.4 mini".' },
  { value: 'gpt-5.4-nano', description: 'Only when the user says "5.4 nano".' },
  { value: 'gpt-5.4-pro', description: 'Only when the user says "5.4 pro".' },
  { value: 'gpt-5.5', description: 'Only when the user says "5.5", "gpt 5.5", or "codex 5.5" with no suffix.' },
  { value: 'gpt-5.5-pro', description: 'Only when the user says "5.5 pro".' },
  { value: 'gpt-5.6-luna', description: 'Only when the user says "5.6 luna".' },
  { value: 'gpt-5.6-sol', description: 'Only when the user says "5.6 sol".' },
  { value: 'gpt-5.6-terra', description: 'Only when the user says "5.6 terra".' },
  { value: 'gpt-6-astra', description: 'Only when the user says "6 astra" (not 6.2 or 6.3).' },
  { value: 'gpt-6-sol', description: 'Only when the user says "6 sol" (not 6.1 or 6.2).' },
  { value: 'gpt-6.1-sol', description: 'Only when the user says "6.1 sol".' },
  { value: 'gpt-6.1-terra', description: 'Terra: plain "terra" or "6.1 terra".' },
  { value: 'gpt-6.2-astra', description: 'Only when the user says "6.2 astra".' },
  { value: 'gpt-6.2-sol', description: 'Sol: plain "sol", "the sol model", or "6.2 sol".' },
  { value: 'gpt-6.3-astra', description: 'Astra: plain "astra" or "6.3 astra".' },
  { value: 'gpt-6-luna', description: 'Luna: plain "luna" or "6 luna".' }
]

/** Operator-owned model metadata, carried alongside existing Codex provider config. */
export type CatalogModel = {
  id: string
  provider: string
  providerName: string
  displayName: string
  aliases: string[]
  description?: string
  reasoningEfforts: string[]
  defaultReasoning?: string
  reasoningAliases: Record<string, string>
}

export function configuredModels(): CatalogModel[] {
  const raw = process.env.CODEX_CUSTOM_PROVIDERS
  if (!raw) return []
  try {
    const providers = JSON.parse(raw)
    if (!object(providers)) return []
    return Object.entries(providers).flatMap(([provider, config]) => {
      if (!object(config) || !object(config.models)) return []
      return Object.entries(config.models).flatMap(([id, model]) => {
        if (!object(model)) return []
        const efforts = strings(model.reasoningEfforts)
        const aliases = object(model.reasoningAliases)
          ? Object.fromEntries(Object.entries(model.reasoningAliases).filter(
            (entry): entry is [string, string] => typeof entry[1] === 'string' && efforts.includes(entry[1])
          )) : {}
        return [{
          id, provider, providerName: typeof config.name === 'string' ? config.name : provider,
          displayName: typeof model.displayName === 'string' ? model.displayName : id,
          aliases: strings(model.aliases),
          description: typeof model.description === 'string' ? model.description : undefined,
          reasoningEfforts: efforts,
          defaultReasoning: typeof model.defaultReasoning === 'string' && efforts.includes(model.defaultReasoning)
            ? model.defaultReasoning : undefined,
          reasoningAliases: aliases
        }]
      })
    })
  } catch {
    return []
  }
}

export function findConfiguredModel(value: string | null | undefined, provider?: string | null): CatalogModel | undefined {
  if (!value) return undefined
  const key = value.trim().toLowerCase()
  const matches = configuredModels().filter(model => (!provider || model.provider === provider) &&
    [model.id, `${model.provider}/${model.id}`, ...model.aliases].some(name => name.toLowerCase() === key))
  return matches.length === 1 ? matches[0] : undefined
}

export function configuredModelReasoning(model: CatalogModel, requested?: string | null): string | undefined {
  const value = requested?.trim().toLowerCase() || model.defaultReasoning
  if (!value) return undefined
  const effective = model.reasoningAliases[value] ?? value
  return model.reasoningEfforts.includes(effective) ? effective : model.defaultReasoning
}

export function mentionsSelectionName(text: string, names: string[]): boolean {
  // Quoted/pasted selections are context, not authorization to replace a pinned model.
  const prose = text.replace(/```[\s\S]*?```/g, '').replace(/`([^`]+)`/g, '$1')
    .replace(/^\s*>.*$/gm, '').replace(/"[^"\n]*"|“[^”\n]*”/g, '')
  return names.some(name => name.length > 0 && new RegExp(
    `(?<![a-z0-9])${name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}(?![a-z0-9]|[.-][0-9])`, 'i'
  ).test(prose))
}

function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((item): item is string => typeof item === 'string' && item.length > 0) : []
}

function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}
