import { describe, expect, test } from 'bun:test'
import {
  buildProactiveMuteBlock,
  buildSlackResponseContextBlock,
  defaultModelForHarness,
  defaultReasoningForHarness,
  effectiveReasoningForHarness,
  harnessDisplayName,
  modelDisplayName,
  personaFallbackNotice,
  proactiveMutedBlocks,
  reasoningForModel
} from '../src/response-context'
import claudeSettings from '../../../harness/claude/settings.json'
import codexConfig from '../../../harness/codex/config.toml'

describe('harnessDisplayName', () => {
  test('maps known harness wire values to display names', () => {
    expect(harnessDisplayName('codex')).toBe('Codex')
    expect(harnessDisplayName('nanocode')).toBe('Nanocode')
    expect(harnessDisplayName('claudecode')).toBe('Claude Code')
    expect(harnessDisplayName('amp')).toBe('Amp')
    expect(harnessDisplayName('omp')).toBe('OMP')
  })

  test('is case-insensitive and trims', () => {
    expect(harnessDisplayName(' Codex ')).toBe('Codex')
    expect(harnessDisplayName('CLAUDECODE')).toBe('Claude Code')
  })

  test('title-cases unknown harnesses', () => {
    expect(harnessDisplayName('my-custom-harness')).toBe('My Custom Harness')
    expect(harnessDisplayName('gemini')).toBe('Gemini')
  })

  test('returns undefined for empty or missing values', () => {
    expect(harnessDisplayName(undefined)).toBeUndefined()
    expect(harnessDisplayName(null)).toBeUndefined()
    expect(harnessDisplayName('')).toBeUndefined()
    expect(harnessDisplayName('   ')).toBeUndefined()
  })
})

describe('reasoningForModel', () => {
  const allEfforts = ['none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra']
  const standardEfforts = ['none', 'low', 'medium', 'high', 'xhigh']
  const proEfforts = ['medium', 'high', 'xhigh']
  const codexModelEfforts = ['low', 'medium', 'high', 'xhigh']
  const effortsByModel: Record<string, string[]> = {
    'gpt-5.2': standardEfforts,
    'gpt-5.2-codex': codexModelEfforts,
    'gpt-5.4': standardEfforts,
    'gpt-5.4-mini': standardEfforts,
    'gpt-5.4-nano': standardEfforts,
    'gpt-5.4-pro': proEfforts,
    'gpt-5.5': standardEfforts,
    'gpt-5.5-pro': proEfforts,
    'gpt-5.6-luna': [...standardEfforts, 'max'],
    'gpt-5.6-sol': [...standardEfforts, 'max'],
    'gpt-5.6-terra': [...standardEfforts, 'max'],
    'gpt-6-astra': ['low', 'medium', 'high', 'xhigh', 'max', 'ultra'],
    'gpt-6-sol': [...standardEfforts, 'max'],
    'gpt-6.1-sol': ['low', 'medium', 'high', 'xhigh', 'max', 'ultra'],
    'gpt-6.1-terra': ['low', 'medium', 'high', 'xhigh', 'max', 'ultra'],
    'gpt-6.2-astra': ['low', 'medium', 'high', 'xhigh', 'max', 'ultra'],
    'gpt-6.2-sol': ['low', 'medium', 'high', 'xhigh', 'max', 'ultra'],
    'gpt-6.3-astra': ['low', 'medium', 'high', 'xhigh', 'max', 'ultra'],
    'gpt-6-luna': [...standardEfforts, 'max']
  }

  test('matches the reasoning efforts advertised by supported Codex models', () => {
    for (const [model, supportedEfforts] of Object.entries(effortsByModel)) {
      for (const effort of allEfforts) {
        expect(reasoningForModel('codex', model, effort)).toBe(
          supportedEfforts.includes(effort) ? effort : undefined
        )
      }
    }
  })

  test('validates Nanocode efforts like Codex', () => {
    for (const [model, supportedEfforts] of Object.entries(effortsByModel)) {
      for (const effort of allEfforts) {
        expect(reasoningForModel('nanocode', model, effort)).toBe(
          supportedEfforts.includes(effort) ? effort : undefined
        )
      }
    }
  })

  test('applies the same effort rules to Brain model aliases and full IDs', () => {
    for (const [alias, id] of [
      ['luna', 'gpt-6-luna'],
      ['terra', 'gpt-6.1-terra'],
      ['astra', 'gpt-6.2-astra'],
      ['sol', 'gpt-6.2-sol']
    ] as const) {
      for (const effort of allEfforts) {
        expect(reasoningForModel('nanocode', alias, effort)).toBe(reasoningForModel('nanocode', id, effort))
      }
      expect(reasoningForModel('codex', alias, 'medium')).toBeUndefined()
    }
  })

  test('forwards only supported Nanocode Claude efforts without widening Codex', () => {
    for (const model of [
      'claude-fable-5-2', 'claude-fable-5-1', 'claude-fable-5-5',
      'claude-opus-5-6', 'claude-opus-5-5', 'claude-sonnet-5-6', 'claude-sonnet-5-5', 'claude-haiku-5-5'
    ]) {
      for (const effort of ['medium', 'high', 'low', 'xhigh', 'max']) {
        expect(reasoningForModel('nanocode', model, effort)).toBe(effort)
      }
      expect(reasoningForModel('nanocode', model, 'none')).toBe(model === 'claude-haiku-5-5' ? 'none' : undefined)
      for (const effort of ['minimal', 'ultra']) {
        expect(reasoningForModel('nanocode', model, effort)).toBeUndefined()
      }
      expect(reasoningForModel('codex', model, 'medium')).toBeUndefined()
    }
    for (const model of ['claude-fable-5', 'claude-fable-5-2-20261201', 'CLAUDE-FABLE-5-2']) {
      expect(reasoningForModel('nanocode', model, 'medium')).toBeUndefined()
    }
  })

  test('supports current model aliases and snapshots without widening their effort sets', () => {
    expect(reasoningForModel('codex', 'gpt-5.6', 'max')).toBe('max')
    expect(reasoningForModel('nanocode', 'gpt-5.6', 'max')).toBe('max')
    expect(reasoningForModel('codex', 'gpt-5.6-sol-2026-07-01', 'minimal')).toBeUndefined()
    expect(reasoningForModel('codex', 'gpt-5.5-pro-2026-07-01', 'low')).toBeUndefined()
    expect(reasoningForModel('codex', 'gpt-5.4-2026-03-05', 'xhigh')).toBe('xhigh')
    expect(reasoningForModel('codex', 'gpt-5.3', 'high')).toBeUndefined()
  })

  test('validates Gemini 4 efforts on Nanocode', () => {
    for (const model of ['gemini-4-hydrogen', 'hydrogen', 'google/gemini-4-hydrogen', 'gemini-4-neon', 'neon', 'antigravity/gemini-4-neon']) {
      for (const effort of ['low', 'medium', 'high', 'xhigh']) {
        expect(reasoningForModel('nanocode', model, effort)).toBe(effort)
      }
      for (const effort of ['none', 'minimal', 'max', 'ultra']) {
        expect(reasoningForModel('nanocode', model, effort)).toBeUndefined()
      }
      expect(reasoningForModel('codex', model, 'high')).toBeUndefined()
    }
  })

  test('validates Gemini 3 Flash Preview efforts on Nanocode', () => {
    for (const model of [
      'gemini-3-flash-preview',
      'google/gemini-3-flash-preview',
      'antigravity/gemini-3-flash-preview'
    ]) {
      for (const effort of ['low', 'medium', 'high']) {
        expect(reasoningForModel('nanocode', model, effort)).toBe(effort)
      }
      for (const effort of ['none', 'minimal', 'xhigh', 'max', 'ultra']) {
        expect(reasoningForModel('nanocode', model, effort)).toBeUndefined()
      }
      expect(reasoningForModel('codex', model, 'high')).toBeUndefined()
    }
  })

  test('forwards Claude Code effort levels and rejects Codex-only efforts', () => {
    for (const effort of ['low', 'medium', 'high', 'xhigh', 'max']) {
      for (const model of ['claude-opus-5-6', 'claude-opus-5-5', 'claude-fable-5-2', 'claude-fable-5-1', 'claude-sonnet-5-5', 'claude-haiku-5-5']) {
        expect(reasoningForModel('claudecode', model, effort)).toBe(effort)
      }
    }
    expect(reasoningForModel('claudecode', undefined, 'HIGH')).toBe('high')
    for (const effort of ['none', 'minimal', 'ultra']) {
      expect(reasoningForModel('claudecode', 'claude-opus-5-5', effort)).toBeUndefined()
    }
  })

  test('rejects Claude efforts the selected model does not support', () => {
    expect(reasoningForModel('claudecode', 'claude-haiku-4-5', 'max')).toBeUndefined()
    expect(reasoningForModel('claudecode', 'claude-haiku-4-5-20251001', 'low')).toBeUndefined()
    expect(reasoningForModel('claudecode', 'claude-sonnet-4-6', 'xhigh')).toBeUndefined()
    expect(reasoningForModel('claudecode', 'claude-sonnet-4-6', 'max')).toBe('max')
    expect(reasoningForModel('claudecode', 'claude-opus-4-5', 'max')).toBeUndefined()
    expect(reasoningForModel('claudecode', 'claude-opus-4-5', 'high')).toBe('high')
  })

  test('forwards Pi thinking levels for any model and rejects Codex-only efforts', () => {
    for (const harness of ['pi', 'omp']) {
      for (const effort of ['none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max']) {
        expect(reasoningForModel(harness, undefined, effort)).toBe(effort)
      }
      expect(reasoningForModel(harness, 'openai/gpt-5.5', 'ultra')).toBeUndefined()
    }
  })

  test('rejects efforts for harnesses without an effort control', () => {
    expect(reasoningForModel('amp', 'fast', 'low')).toBeUndefined()
  })
})

describe('defaultModelForHarness', () => {
  const bakedClaudeModel = claudeSettings.model
  const bakedCodexModel = (codexConfig as { model: string }).model

  test('only reports an explicitly configured default for that harness', () => {
    const configured = { codex: bakedCodexModel, claudecode: bakedClaudeModel, nanocode: 'luna' }
    expect(defaultModelForHarness('claudecode', configured)).toBe(bakedClaudeModel)
    expect(defaultModelForHarness('codex', configured)).toBe(bakedCodexModel)
    expect(defaultModelForHarness('nanocode', configured)).toBe('luna')
    expect(defaultModelForHarness('nanocode', { codex: bakedCodexModel })).toBeUndefined()
  })

  test('does not guess a model from an absent or blank setting', () => {
    expect(defaultModelForHarness('codex')).toBeUndefined()
    expect(defaultModelForHarness('claudecode', { claudecode: '   ' })).toBeUndefined()
    for (const harness of ['pi', 'omp']) {
      expect(defaultModelForHarness(harness, { [harness]: 'anthropic/claude-opus-4-8' })).toBe(
        'anthropic/claude-opus-4-8'
      )
      expect(defaultModelForHarness(harness)).toBeUndefined()
    }
  })

  test('is case-insensitive and trims', () => {
    expect(defaultModelForHarness(' CLAUDECODE ', { claudecode: ` ${bakedClaudeModel} ` })).toBe(bakedClaudeModel)
  })

  test('returns undefined for harnesses without a fixed default', () => {
    expect(defaultModelForHarness('amp')).toBeUndefined()
    expect(defaultModelForHarness('gemini')).toBeUndefined()
    expect(defaultModelForHarness(undefined)).toBeUndefined()
    expect(defaultModelForHarness(null)).toBeUndefined()
    expect(defaultModelForHarness('')).toBeUndefined()
  })
})

describe('defaultReasoningForHarness', () => {
  const bakedCodexReasoning = (codexConfig as { model_reasoning_effort: string })
    .model_reasoning_effort

  test('does not inherit CLI reasoning defaults on Brain', () => {
    const configured = { codex: bakedCodexReasoning }
    expect(bakedCodexReasoning).toBe('medium')
    expect(defaultReasoningForHarness('codex', configured)).toBe('medium')
    expect(defaultReasoningForHarness('nanocode', configured)).toBeUndefined()
    expect(defaultReasoningForHarness('nanocode', { ...configured, nanocode: 'low' })).toBe('low')
    expect(defaultReasoningForHarness('claudecode')).toBeUndefined()
  })

  test('prefers a deployment-configured Codex-compatible default', () => {
    const configured = { codex: 'HIGH', nanocode: 'HIGH' }
    expect(defaultReasoningForHarness('codex', configured)).toBe('high')
    expect(defaultReasoningForHarness('nanocode', configured)).toBe('high')
  })

  test('reports the effort the selected harness actually runs', () => {
    expect(effectiveReasoningForHarness('codex', 'xhigh')).toBe('xhigh')
    expect(effectiveReasoningForHarness('codex', 'minimal')).toBe('minimal')
    expect(effectiveReasoningForHarness('nanocode', 'minimal')).toBe('minimal')
    expect(effectiveReasoningForHarness('claudecode', 'high')).toBe('high')
    expect(effectiveReasoningForHarness('claudecode', undefined)).toBeUndefined()
    expect(effectiveReasoningForHarness('omp', 'max')).toBe('max')
    expect(effectiveReasoningForHarness('omp', undefined)).toBeUndefined()
    expect(effectiveReasoningForHarness('amp', 'high')).toBeUndefined()
  })
})

test('a sandbox tier never appears in the Brain footer', () => {
  const cli = codexConfig as { service_tier: string }
  expect(cli.service_tier).toBe('fast')
  const block = buildSlackResponseContextBlock({
    harnessType: 'nanocode', model: 'gpt-6.3-astra', reasoning: 'medium', metadataEnabled: true
  })
  expect(block?.elements[0]?.text).toBe('Astra 6.3 · Nanocode · Medium')
})

describe('modelDisplayName', () => {
  test('formats Claude and GPT IDs as product names and uppercases other models', () => {
    expect(modelDisplayName('claude-opus-5-6')).toBe('Opus 5.6')
    expect(modelDisplayName('claude-opus-5-5')).toBe('Opus 5.5')
    expect(modelDisplayName('claude-fable-5')).toBe('Fable 5')
    expect(modelDisplayName('claude-fable-5-1')).toBe('Fable 5.1')
    expect(modelDisplayName('claude-fable-5-2')).toBe('Fable 5.2')
    expect(modelDisplayName('claude-sonnet-5-5')).toBe('Sonnet 5.5')
    expect(modelDisplayName('claude-haiku-5-5')).toBe('Haiku 5.5')
    expect(modelDisplayName('gpt-6.1-sol')).toBe('Sol 6.1')
    expect(modelDisplayName('gpt-6.1-terra')).toBe('Terra 6.1')
    expect(modelDisplayName('gpt-6.2-sol')).toBe('Sol 6.2')
    expect(modelDisplayName('gpt-6.2-astra')).toBe('Astra 6.2')
    expect(modelDisplayName('gpt-6.3-astra')).toBe('Astra 6.3')
    expect(modelDisplayName('claude-haiku-4-5-20251001')).toBe('Haiku 4.5')
    expect(modelDisplayName('claude-opus-5-fast')).toBe('Opus 5 Fast')
    expect(modelDisplayName('gpt-5.6-sol')).toBe('Sol 5.6')
    expect(modelDisplayName('gpt-6-astra')).toBe('Astra 6')
    expect(modelDisplayName('gpt-5.2')).toBe('GPT 5.2')
    expect(modelDisplayName('gpt-5.4-pro')).toBe('GPT 5.4 Pro')
    expect(modelDisplayName('gpt-5.2-codex')).toBe('GPT 5.2 Codex')
    expect(modelDisplayName('gpt-5.6')).toBe('GPT 5.6')
    expect(modelDisplayName('gpt-5.2-2025-12-11')).toBe('GPT 5.2')
    expect(modelDisplayName('gpt-5.6-sol-2026-07-01')).toBe('Sol 5.6')
    expect(modelDisplayName('gemini-4-neon')).toBe('Gemini 4 Neon')
    expect(modelDisplayName('neon')).toBe('Gemini 4 Neon')
    expect(modelDisplayName('gemini-4-hydrogen')).toBe('Gemini 4 Hydrogen')
    expect(modelDisplayName('hydrogen')).toBe('Gemini 4 Hydrogen')
    expect(modelDisplayName('gemini-3-flash-preview')).toBe('Gemini 3 Flash Preview')
    expect(modelDisplayName('gemini-2.5-pro')).toBe('Gemini 2.5 Pro')
  })

  test('ignores input casing', () => {
    expect(modelDisplayName('CLAUDE-OPUS-5-5')).toBe('Opus 5.5')
    expect(modelDisplayName('GPT-5.6-SOL')).toBe('Sol 5.6')
    expect(modelDisplayName('GPT-5.4-Pro')).toBe('GPT 5.4 Pro')
  })

  test('uppercases unrecognized model IDs', () => {
    expect(modelDisplayName('o3')).toBe('O3')
    expect(modelDisplayName('claude-opus-4-6[1m]')).toBe('CLAUDE-OPUS-4-6[1M]')
    expect(modelDisplayName('anthropic/claude-sonnet-4.5')).toBe('ANTHROPIC/CLAUDE-SONNET-4.5')
    expect(modelDisplayName('us.anthropic.claude-sonnet-4-5-20250929-v1:0')).toBe(
      'US.ANTHROPIC.CLAUDE-SONNET-4-5-20250929-V1:0'
    )
  })
})

describe('buildSlackResponseContextBlock', () => {
  test('builds a context block with model then harness, middot separated', () => {
    const block = buildSlackResponseContextBlock({
      harnessType: 'codex',
      metadataEnabled: true,
      model: 'gpt-5.2',
      reasoning: 'xhigh'
    })
    expect(block?.elements[0]?.text).toBe('GPT 5.2 · Codex · XHigh')
  })

  test('shows Claude models by product name', () => {
    const block = buildSlackResponseContextBlock({
      harnessType: 'claudecode',
      metadataEnabled: true,
      model: 'claude-opus-5-5'
    })
    expect(block?.elements[0]?.text).toBe('Opus 5.5 · Claude Code')
  })

  test('omits the model segment when no model is provided', () => {
    const block = buildSlackResponseContextBlock({
      harnessType: 'claudecode',
      metadataEnabled: true
    })
    expect(block?.elements[0]?.text).toBe('Claude Code')
  })

  test('skips the block when metadata and notices are absent', () => {
    expect(
      buildSlackResponseContextBlock({
        harnessType: 'codex',
        model: 'gpt-5.2'
      })
    ).toBeUndefined()
  })

  test('builds response metadata when enabled', () => {
    const block = buildSlackResponseContextBlock({
      harnessType: 'codex',
      metadataEnabled: true,
      model: 'gpt-5.6-sol',
      reasoning: 'low',
      serviceTier: 'fast'
    })

    expect(block?.elements[0]?.text).toBe('Sol 5.6 · Codex · Low · Fast')
  })

  test('renders and escapes a notice when response metadata is absent', () => {
    expect(
      buildSlackResponseContextBlock({
        notice: 'Persona "<unsafe&persona>" cannot be used.'
      })
    ).toEqual({
      type: 'context',
      elements: [
        {
          type: 'mrkdwn',
          text: ':warning: Persona "&lt;unsafe&amp;persona&gt;" cannot be used.'
        }
      ]
    })
  })
})

test('personaFallbackNotice describes the resolved fallback', () => {
  expect(personaFallbackNotice('honk', 'eng')).toBe(
    `Persona "honk" isn't available. Using "eng" instead.`
  )
  expect(personaFallbackNotice('honk', null)).toBe(
    `Persona "honk" isn't available. Continuing without a persona.`
  )
  expect(personaFallbackNotice(undefined, 'eng')).toBeUndefined()
})

test('proactiveMutedBlocks relabels the mute button as muted', () => {
  const answer = { type: 'section', text: { type: 'mrkdwn', text: 'Answer' } }
  const footer = { type: 'context', elements: [{ type: 'mrkdwn', text: 'GPT-5' }] }
  const mute = buildProactiveMuteBlock()
  expect(proactiveMutedBlocks([answer, footer, mute])).toEqual([
    answer,
    footer,
    {
      ...mute,
      elements: [{
        ...mute.elements[0],
        accessibility_label: 'Proactive replies are muted in this thread',
        text: { type: 'plain_text', text: ':mute: Muted', emoji: true }
      }]
    }
  ])
  expect(proactiveMutedBlocks([answer, footer])).toBeUndefined()
})
