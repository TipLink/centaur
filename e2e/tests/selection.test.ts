// The fixture uses the chart's Brain defaults. Assert what reached each
// provider, what Slack displayed and which session owns every turn.
import { expect, test } from 'bun:test'
import {
  NATIVE_DEFAULTS_CHANNEL,
  db,
  model,
  slack,
  turnTimeoutMs,
  type Channel,
  type Thread
} from '../lib'

const eng = (await Bun.file(new URL('../../tools/personas/eng/PROMPT.md', import.meta.url)).text()).split('\n')[0]!
const luna = 'gpt-6-luna'
const astra = 'gpt-6.3-astra'
const terra = 'gpt-6.1-terra'
const sonnet = 'claude-sonnet-5-5'

type Step = {
  say: string
  model: string
  effort: string
  notice?: string
  footer?: string
}

type Scenario = {
  channel?: Channel
  persona?: 'eng'
  steps: Step[]
}

const scenarios: Record<string, Scenario> = {
  'no flag runs the Brain default': {
    steps: [{ say: 'hello', model: luna, effort: 'low', footer: 'Luna 6 · Nanocode · Low' }]
  },
  'an explicit Nanocode selection stays on the same thread': {
    steps: [
      { say: '--nanocode hello', model: luna, effort: 'low' },
      { say: 'again', model: luna, effort: 'low' }
    ]
  },
  'a model flag sticks to the thread': {
    steps: [
      { say: '--model gpt-6.1-terra hello', model: terra, effort: 'low', footer: 'Terra 6.1 · Nanocode · Low' },
      { say: 'again', model: terra, effort: 'low' }
    ]
  },
  'changing models keeps earlier assistant turns': {
    steps: [
      { say: '--model gpt-6.1-terra hello', model: terra, effort: 'low' },
      { say: '--model gpt-6.3-astra switch', model: astra, effort: 'low' },
      { say: 'again', model: astra, effort: 'low' }
    ]
  },
  'a Claude alias works as a --model value': {
    steps: [{ say: '--model sonnet hello', model: sonnet, effort: 'low', footer: 'Sonnet 5.5 · Nanocode · Low' }]
  },
  'changing model providers leaves the persona and thread intact': {
    persona: 'eng',
    steps: [
      { say: '--persona=eng --model gpt-6.3-astra hello', model: astra, effort: 'low' },
      { say: '--sonnet switch', model: sonnet, effort: 'low' },
      { say: '--model gpt-6.1-terra switch back', model: terra, effort: 'low' }
    ]
  },
  'reasoning effort applies to one turn on the default model': {
    steps: [
      { say: '-rsn high hello', model: luna, effort: 'high', footer: 'Luna 6 · Nanocode · High' },
      { say: 'again', model: luna, effort: 'low' }
    ]
  },
  'Claude reasoning effort applies to one turn': {
    steps: [
      { say: '--sonnet -rsn high hello', model: sonnet, effort: 'high', footer: 'Sonnet 5.5 · Nanocode · High' },
      { say: 'again', model: sonnet, effort: 'low' },
      { say: '-rsn medium review', model: sonnet, effort: 'medium' },
      { say: 'continue', model: sonnet, effort: 'low' }
    ]
  },
  'an unsupported effort does not reach the model': {
    steps: [{ say: '--model gpt-6.3-astra -rsn minimal hello', model: astra, effort: 'low' }]
  },
  'a persona flag sticks to the thread alongside the harness flag': {
    persona: 'eng',
    steps: [
      { say: '--nanocode --persona=eng hello', model: luna, effort: 'low' },
      { say: 'again', model: luna, effort: 'low' }
    ]
  },
  'a later flag does not replace the pinned persona': {
    persona: 'eng',
    steps: [
      { say: '--persona=eng hello', model: luna, effort: 'low' },
      { say: '--persona=missing again', model: luna, effort: 'low' }
    ]
  },
  'an unavailable persona continues without one': {
    steps: [{
      say: '--persona=missing hello',
      model: luna,
      effort: 'low',
      notice: 'Persona "missing" isn\'t available. Continuing without a persona.'
    }]
  },
  'a channel default picks the persona, model and effort': {
    channel: NATIVE_DEFAULTS_CHANNEL,
    persona: 'eng',
    steps: [
      { say: 'hello', model: astra, effort: 'high', footer: 'Astra 6.3 · Nanocode · High' },
      { say: 'again', model: astra, effort: 'high' }
    ]
  },
  'model and effort flags beat the channel default': {
    channel: NATIVE_DEFAULTS_CHANNEL,
    persona: 'eng',
    steps: [
      { say: '--model gpt-6.1-terra -rsn low hello', model: terra, effort: 'low' },
      { say: 'again', model: terra, effort: 'high' }
    ]
  },
  'the channel effort resumes after a one-turn override': {
    channel: NATIVE_DEFAULTS_CHANNEL,
    persona: 'eng',
    steps: [
      { say: 'hello', model: astra, effort: 'high' },
      { say: 'again', model: astra, effort: 'high' },
      { say: '-rsn medium investigate', model: astra, effort: 'medium' },
      { say: 'continue', model: astra, effort: 'high' }
    ]
  }
}

/** The warning segment of a reply's context line, as slackbotv2 renders it. */
function noticeIn(context: string): string | undefined {
  return context.match(/:warning: (.+?)(?: · |$)/)?.[1]
}

/** A reply's context line without its warning: the response metadata. */
function footerIn(context: string): string {
  return context.split(' · ').filter(segment => !segment.startsWith(':warning:')).join(' · ')
}

for (const [name, scenario] of Object.entries(scenarios)) {
  test.concurrent(name, async () => {
    let thread: Thread | undefined
    const answers: string[] = []
    for (const [index, step] of scenario.steps.entries()) {
      const answer = model.says(`Answer ${index + 1}.`)
      if (thread) await thread.mention(step.say, answer)
      else thread = await slack.mention(step.say, answer, { channel: scenario.channel })
      const turn = await thread.nextBrainTurn()
      const check = (actual: unknown, expected: unknown) =>
        expect({ step: step.say, actual }).toEqual({ step: step.say, actual: expected })
      check(turn.execution.status, 'completed')
      check(turn.reply, answer.text)
      const requests = await model.requests(answer)
      check(requests.length, 1)
      const request = requests[0]!
      check(request.provider, step.model === sonnet ? 'anthropic' : 'openai')
      check(request.model, step.model)
      check(request.effort, step.effort)
      check(request.prompt.includes(eng), scenario.persona === 'eng')
      check(noticeIn(turn.context), step.notice)
      if (step.footer) check(footerIn(turn.context), step.footer)
      for (const flag of step.say.split(' ').filter(word => word.startsWith('-'))) {
        check(request.userText.includes(flag), false)
      }
      // Slack also quotes answers in the user message. Only assistant turns
      // prove that the provider saw the history as part of the same session.
      check(request.assistantTurns, answers)
      answers.push(answer.text)
      const [session] = await db`
        select persona_id, harness_type, sandbox_id from sessions where thread_key = ${thread.key}`
      check(session?.persona_id, scenario.persona ?? null)
      check(session?.harness_type, 'nanocode')
      check(session?.sandbox_id, null)
    }
    expect(await thread!.sandboxes()).toHaveLength(0)
    expect(await db`select 1 from session_executions where thread_key = ${thread!.key}`).toHaveLength(0)
  }, scenario.steps.length * turnTimeoutMs)
}
