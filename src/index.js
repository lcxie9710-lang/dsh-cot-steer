/**
 * `@ghogiel/dsh-cot-steer` — Mid-thought CoT steering plugin for DeepSeek Harness.
 *
 * Hooks into:
 * - `agent/inbox/inserted`: detects user steering messages placed into an
 *   active session's `next-step` inbox while a model stream is in flight.
 * - `llm/stream` (waterfall): wraps active DeepSeek model streams so a
 *   mid-thought steer interrupts the in-flight SSE immediately and resumes via:
 *     - Mode A: DeepSeek `/beta` `prefix: true` + `reasoning_content` (in-place
 *       unclosed `<think>` continuation, high Prefix Cache hit rate).
 *     - Mode B: Production `/chat/completions` interrupted-CoT handoff when
 *       `tools` or historical `tool_calls` are present (or on `/beta` 400).
 *
 * @module @ghogiel/dsh-cot-steer
 */

import { normalizeConfig, resolveApiKey, resolveEndpoints } from './config.js'
import { buildHandoffGenerateOptions, createSteerableStream, SteerSignalChannel } from './steering-stream.js'
import { extractSteerText } from './wire.js'

export { normalizeConfig, resolveApiKey, resolveEndpoints } from './config.js'
export { buildHandoffGenerateOptions, createSteerableStream, SteerSignalChannel } from './steering-stream.js'
export {
  buildHandoffContinuationBody,
  buildPrefixContinuationBody,
  DeepSeekHttpError,
  extractSteerText,
  inspectToolUsage,
  isDeepSeekProvider,
  selectSteerMode,
  serializeMessages,
  streamDeepSeekWire,
} from './wire.js'

/** Enumerable Symbol marker so internal Mode B `ctx.llm.stream()` re-entry bypasses recursion even across shallow `{ ...options }` clones. */
const INTERNAL_HANDOFF_SYM = Symbol('cot-steer.internal-handoff')

/** Plugin identity shown by the Cordis loader. */
export const name = 'cot-steer'

/** Services required from the host composition. */
export const inject = ['llm', 'agents']

/**
 * Create a self-contained CoT steering controller bound to a Cordis context
 * (or test double). Exported directly for clean unit/integration testing.
 *
 * @param {any} ctx
 * @param {Record<string, unknown>} [rawConfig]
 * @param {{ fetchImpl?: typeof fetch, onSteerEvent?: (info: Record<string, unknown>) => void }} [internals]
 */
export function createCotSteerController(ctx, rawConfig = {}, internals = {}) {
  const config = normalizeConfig(rawConfig)

  /** @type {Map<string, { channel: SteerSignalChannel, agent: any }>} */
  const activeSessions = new Map()
  /** @type {WeakSet<object>} */
  const internalHandoffOptions = new WeakSet()

  function isInternalHandoff(options) {
    if (!options || typeof options !== 'object') return false
    return options[INTERNAL_HANDOFF_SYM] === true || internalHandoffOptions.has(options)
  }

  function resolveLlmService() {
    const fromGet = typeof ctx?.get === 'function' ? ctx.get('llm') : undefined
    const llm = fromGet ?? ctx?.llm
    return llm && typeof llm.stream === 'function' ? llm : undefined
  }

  /**
   * Check whether `options.provider` is eligible for CoT steering interception.
   *
   * @param {any} options
   */
  function isEligibleRequest(options) {
    if (!options || !options.sessionId) return false
    if (options.purpose === 'compaction' || options.purpose === 'session-title') return false
    if (config.allowAllProviders) return true
    return config.providers.includes(options.provider)
  }

  /**
   * Check whether an inbox message belongs to `next-step` and comes from an
   * allowed steering source (default: `user`).
   *
   * @param {any} agent
   * @param {any} message
   */
  function isSteerMessage(agent, message) {
    if (!agent || !message) return false
    const sourceKind = message.source?.kind ?? 'user'
    if (!config.allowedSources.includes(sourceKind)) return false
    const nextStepList = agent.inbox?.nextStep
    if (!Array.isArray(nextStepList)) return false
    return nextStepList.some(item => item === message || (message.id !== undefined && item?.id === message.id))
  }

  /**
   * Handle an incoming `agent/inbox/inserted` notification.
   *
   * @param {{ agent: any, message: any }} payload
   */
  function onInboxInserted(payload) {
    const agent = payload?.agent
    const message = payload?.message
    if (!agent || !message) return
    const sessionKey = String(agent.id)
    const active = activeSessions.get(sessionKey)
    if (!active) return
    if (!isSteerMessage(agent, message)) return

    const text = extractSteerText(message)
    if (!text) return

    active.channel.push({
      id: message.id,
      text,
      raw: message,
    })
  }

  /**
   * Remove already-consumed mid-thought steer messages from `agent.inbox` so
   * `agent-loop` does not replay them again on the next step boundary.
   *
   * @param {any} agent
   * @param {Array<{ id?: string, raw: any }>} items
   */
  function consumeInboxItems(agent, items) {
    if (!agent?.inbox) return
    for (const item of items) {
      if (item.id !== undefined && typeof agent.inbox.remove === 'function') {
        agent.inbox.remove(item.id)
      } else if (typeof agent.inbox.splice === 'function' && Array.isArray(agent.inbox.nextStep)) {
        const idx = agent.inbox.nextStep.indexOf(item.raw)
        if (idx >= 0) agent.inbox.splice('next-step', idx, 1, [])
      }
    }
  }

  /**
   * Waterfall interceptor for `llm/stream`.
   *
   * @param {any} options
   * @param {() => AsyncIterable<any>} next
   */
  function interceptStream(options, next) {
    if (isInternalHandoff(options)) return next()
    if (!isEligibleRequest(options)) return next()

    const sessionKey = String(options.sessionId)
    const agent = typeof ctx?.agents?.get === 'function' ? ctx.agents.get(options.sessionId) : undefined
    if (!agent) return next()

    const channel = new SteerSignalChannel()
    const entry = { channel, agent }
    activeSessions.set(sessionKey, entry)

    const initialStream = next()
    const llmService = resolveLlmService()
    const reenterHandoffStream = llmService
      ? (nextOptions) => {
          const tagged = { ...nextOptions, [INTERNAL_HANDOFF_SYM]: true }
          internalHandoffOptions.add(tagged)
          return llmService.stream(tagged)
        }
      : undefined

    async function* wrapped() {
      try {
        yield* createSteerableStream({
          options,
          initialStream,
          channel,
          config,
          resolveConnection: async () => {
            const apiKey = await resolveApiKey(config, ctx)
            if (!apiKey) {
              ctx?.logger?.warn?.(
                `cot-steer: no API key resolved for ${config.apiKeyEnv}; falling back to native Mode B / L1 steer`,
              )
              return null
            }
            const { prodBaseURL, betaBaseURL } = resolveEndpoints(config, process.env, ctx)
            return { apiKey, prodBaseURL, betaBaseURL }
          },
          reenterHandoffStream,
          consumeInboxItems: items => consumeInboxItems(agent, items),
          onSteerEvent: (info) => {
            internals.onSteerEvent?.(info)
            ctx?.logger?.info?.(
              `cot-steer: [${info.type}] session=${sessionKey} mode=${info.mode ?? '-'} transport=${info.transport ?? '-'} steer#${info.steerIndex ?? '-'}`,
            )
          },
          fetchImpl: internals.fetchImpl,
        })
      } finally {
        channel.close()
        if (activeSessions.get(sessionKey) === entry) {
          activeSessions.delete(sessionKey)
        }
      }
    }

    return wrapped()
  }

  return {
    config,
    activeSessions,
    onInboxInserted,
    interceptStream,
  }
}

/**
 * Cordis plugin entry point.
 *
 * @param {any} ctx
 * @param {Record<string, unknown>} [rawConfig]
 */
export function apply(ctx, rawConfig = {}) {
  const controller = createCotSteerController(ctx, rawConfig)

  ctx.on('agent/inbox/inserted', (payload) => {
    controller.onInboxInserted(payload)
  })

  ctx.on('llm/stream', (options, next) => {
    return controller.interceptStream(options, next)
  })

  ctx.logger?.info?.(
    `cot-steer: active (mode=${controller.config.mode}, providers=${controller.config.providers.join(',')})`,
  )
}
