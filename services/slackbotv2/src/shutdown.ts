import type { BotRegistry } from './bot-registry'
import type { SlackbotV2 } from './types'

export async function drainForShutdown(
  server: { stop(): Promise<void> },
  drain: SlackbotV2['drain'],
  registry: Pick<BotRegistry, 'stop' | 'drain'>,
  timeoutMs: number
): Promise<number> {
  // An accepted webhook can still schedule a reply until its handler returns.
  // Stop polling and finish those handoffs before checking either work queue.
  const deadline = Date.now() + timeoutMs
  registry.stop()
  await server.stop()
  const remaining = Math.max(0, deadline - Date.now())
  const [primary, managed] = await Promise.all([drain(remaining), registry.drain(remaining)])
  return primary + managed
}
