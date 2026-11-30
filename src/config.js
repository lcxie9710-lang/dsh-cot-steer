/**
 * Configuration normalization and credential/endpoint resolution for
 * `@ghogiel/dsh-cot-steer`.
 *
 * @module @ghogiel/dsh-cot-steer/config
 */

import { existsSync, readFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'

export const DEFAULT_PUBLIC_BASE_URL = 'https://api.deepseek.com'
export const DEFAULT_API_KEY_ENV = 'DEEPSEEK_API_KEY'
export const DEFAULT_BASE_URL_ENV = 'DEEPSEEK_BASE_URL'
export const DEFAULT_PROVIDERS = Object.freeze(['deepseek-official', 'deepseek', 'deepseek-account'])
export const DEFAULT_ALLOWED_SOURCES = Object.freeze(['user'])

/**
 * Default bridge text appended to the interrupted `reasoning_content` for
 * Mode A (in-place unclosed CoT prefix continuation).
 *
 * Uses explicit boundary markers plus a first-person pivot ("等等，...") that
 * DeepSeek reasoning models strongly attend to.
 *
 * @param {string} steerText - Raw user steering instruction.
 * @returns {string}
 */
export function defaultPrefixBridgeTemplate(steerText) {
  const cleaned = steerText.trim()
  return (
    `\n\n[用户中途补充要求]：${cleaned}\n\n` +
    `等等，用户在思考中途发来了新的最高优先级要求（${cleaned}）。` +
    `我必须立刻停止原方向，忽略与新要求冲突的旧约束，简要承接已有有效线索，迅速收敛思考并直接给出满足新要求的回复。`
  )
}

/**
 * Default assistant handoff text used in Mode B (tool-safe interrupted CoT
 * handoff) when DeepSeek `/beta` rejects `prefix: true` alongside tools.
 *
 * @param {string} partialReasoning - Captured reasoning text before interrupt.
 * @param {number} maxChars - Character cap for preserved reasoning snippet.
 * @returns {string}
 */
export function defaultHandoffAssistantText(partialReasoning, maxChars) {
  const trimmed = partialReasoning.trim()
  const snippet = trimmed.length > maxChars
    ? `...(前略 ${trimmed.length - maxChars} 字符)...\n${trimmed.slice(-maxChars)}`
    : trimmed
  return (
    `[当前回复在思考阶段被用户中途打断；已完成的思考片段供后续衔接：\n` +
    `${snippet}\n]`
  )
}

/**
 * Default user steer wrapper for Mode B (tool-safe handoff).
 *
 * @param {string} steerText - Raw user steering instruction.
 * @returns {string}
 */
export function defaultHandoffUserText(steerText) {
  return (
    `<mid_turn_steer>\n` +
    `用户在思考中途打断并补充了新的最高优先级要求：\n` +
    `${steerText.trim()}\n` +
    `请直接承接上面已打断思考片段中的有效线索，立即按此新要求行动（可继续调用所需工具）。\n` +
    `</mid_turn_steer>`
  )
}

/**
 * Normalize plugin config with safe defaults.
 *
 * @param {Record<string, unknown> | undefined} raw
 */
export function normalizeConfig(raw = {}) {
  const mode = raw.mode ?? 'auto'
  if (mode !== 'auto' && mode !== 'prefix' && mode !== 'handoff') {
    throw new Error(`cot-steer: invalid mode "${String(mode)}" (expected "auto" | "prefix" | "handoff")`)
  }

  const providers = Array.isArray(raw.providers)
    ? raw.providers.filter(p => typeof p === 'string' && p.length > 0)
    : [...DEFAULT_PROVIDERS]

  const allowedSources = Array.isArray(raw.allowedSources)
    ? raw.allowedSources.filter(s => typeof s === 'string' && s.length > 0)
    : [...DEFAULT_ALLOWED_SOURCES]

  const minReasoningChars = typeof raw.minReasoningChars === 'number' && raw.minReasoningChars >= 0
    ? Math.floor(raw.minReasoningChars)
    : 16

  const maxSteersPerStep = typeof raw.maxSteersPerStep === 'number' && raw.maxSteersPerStep >= 1
    ? Math.floor(raw.maxSteersPerStep)
    : 5

  const handoffMaxReasoningChars = typeof raw.handoffMaxReasoningChars === 'number' && raw.handoffMaxReasoningChars >= 100
    ? Math.floor(raw.handoffMaxReasoningChars)
    : 4000

  const streamIdleTimeoutMs = typeof raw.streamIdleTimeoutMs === 'number' && raw.streamIdleTimeoutMs > 0
    ? Math.floor(raw.streamIdleTimeoutMs)
    : 300_000

  return {
    mode,
    providers,
    allowAllProviders: raw.allowAllProviders === true,
    allowedSources,
    apiKey: typeof raw.apiKey === 'string' && raw.apiKey.trim().length > 0 ? raw.apiKey.trim() : undefined,
    apiKeyEnv: typeof raw.apiKeyEnv === 'string' && raw.apiKeyEnv.trim().length > 0
      ? raw.apiKeyEnv.trim()
      : DEFAULT_API_KEY_ENV,
    baseURL: typeof raw.baseURL === 'string' && raw.baseURL.trim().length > 0
      ? raw.baseURL.trim().replace(/\/+$/, '')
      : undefined,
    betaBaseURL: typeof raw.betaBaseURL === 'string' && raw.betaBaseURL.trim().length > 0
      ? raw.betaBaseURL.trim().replace(/\/+$/, '')
      : undefined,
    /**
     * DeepSeek official `/beta` rejects `prefix: true` whenever `tools` or
     * historical `tool_calls` are present. Enable this ONLY for self-hosted
     * vLLM / SGLang or gateways that allow prefix continuation with tools.
     */
    allowPrefixWithTools: raw.allowPrefixWithTools === true,
    /**
     * When Mode A (`/beta` prefix) returns HTTP 400 (e.g. provider rejects
     * prefix), automatically fall back to Mode B (tool-safe handoff).
     */
    fallbackOnBetaError: raw.fallbackOnBetaError !== false,
    /**
     * Whether to also interrupt after `text-delta` has already started (via
     * Mode B handoff). Default false: only interrupt while still in CoT
     * thinking phase so streamed visible text is never rewritten.
     */
    interruptDuringText: raw.interruptDuringText === true,
    minReasoningChars,
    maxSteersPerStep,
    handoffMaxReasoningChars,
    streamIdleTimeoutMs,
    /** Whether to emit the bridge text into the streamed reasoning deltas. */
    emitBridgeDelta: raw.emitBridgeDelta !== false,
    formatPrefixBridge: typeof raw.formatPrefixBridge === 'function'
      ? raw.formatPrefixBridge
      : defaultPrefixBridgeTemplate,
    formatHandoffAssistant: typeof raw.formatHandoffAssistant === 'function'
      ? raw.formatHandoffAssistant
      : defaultHandoffAssistantText,
    formatHandoffUser: typeof raw.formatHandoffUser === 'function'
      ? raw.formatHandoffUser
      : defaultHandoffUserText,
  }
}

/**
 * Parse a single key from dotenv text.
 *
 * @param {string} text
 * @param {string} key
 * @returns {string | undefined}
 */
export function readEnvValue(text, key) {
  for (const rawLine of text.split(/\r?\n/)) {
    const line = rawLine.trim()
    if (line === '' || line.startsWith('#')) continue
    const sep = line.indexOf('=')
    if (sep <= 0) continue
    if (line.slice(0, sep).trim().replace(/^export\s+/, '') !== key) continue
    let value = line.slice(sep + 1).trim()
    const quoted = value.length >= 2 && (
      (value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'"))
    )
    if (quoted) value = value.slice(1, -1)
    if (value !== '') return value
  }
  return undefined
}

/**
 * Read the host's `llm-deepseek` settings snapshot when available (DSH 0.2.x
 * stores user-edited DeepSeek baseURL / apiKeyEnv in `ctx.settings`).
 *
 * @param {any} [ctx]
 * @returns {{ baseURL?: string, apiKeyEnv?: string } | undefined}
 */
function readHostDeepSeekSettings(ctx) {
  const settings = typeof ctx?.get === 'function' ? ctx.get('settings') : ctx?.settings
  if (!settings) return undefined
  try {
    const raw = typeof settings.get === 'function'
      ? settings.get('llm-deepseek')
      : typeof settings.section === 'function'
        ? settings.section('llm-deepseek')?.getSnapshot?.()?.value
        : undefined
    if (raw && typeof raw === 'object') return raw
  } catch {
    // Ignore absent or unreadable settings namespace.
  }
  return undefined
}

/**
 * Resolve production and `/beta` base URLs, inheriting the host's
 * `llm-deepseek` settings section when not explicitly overridden in config.
 *
 * @param {ReturnType<typeof normalizeConfig>} config
 * @param {Record<string, string | undefined>} [env]
 * @param {any} [ctx]
 * @returns {{ prodBaseURL: string, betaBaseURL: string }}
 */
export function resolveEndpoints(config, env = process.env, ctx = undefined) {
  const hostSettings = readHostDeepSeekSettings(ctx)
  const rawHostBase = typeof hostSettings?.baseURL === 'string' && hostSettings.baseURL.trim().length > 0
    ? hostSettings.baseURL.trim().replace(/\/+$/, '')
    : undefined
  // DSH 0.2.x's built-in `llm-deepseek` defaults to `https://api.deepseek.com/anthropic`
  // (Messages API). Strip the `/anthropic` suffix when deriving OpenAI-compatible
  // Chat Completions / `/beta` endpoints for Mode A.
  const hostBase = rawHostBase ? rawHostBase.replace(/\/anthropic$/i, '') : undefined
  const envBase = env[DEFAULT_BASE_URL_ENV]?.trim().replace(/\/+$/, '').replace(/\/anthropic$/i, '')
  const prodBaseURL = config.baseURL || hostBase || envBase || DEFAULT_PUBLIC_BASE_URL
  const betaBaseURL = config.betaBaseURL
    || (prodBaseURL.endsWith('/beta') ? prodBaseURL : `${prodBaseURL}/beta`)
  return { prodBaseURL, betaBaseURL }
}

/**
 * Resolve DeepSeek API key across config, DSH credential store (also honoring
 * host `llm-deepseek` apiKeyEnv), process env, and dotenv fallbacks.
 *
 * @param {ReturnType<typeof normalizeConfig>} config
 * @param {any} [ctx]
 * @param {Record<string, string | undefined>} [env]
 * @returns {Promise<string | undefined>}
 */
export async function resolveApiKey(config, ctx, env = process.env) {
  if (config.apiKey) return config.apiKey

  const hostSettings = readHostDeepSeekSettings(ctx)
  const hostRef = typeof hostSettings?.apiKeyEnv === 'string' && hostSettings.apiKeyEnv.trim().length > 0
    ? hostSettings.apiKeyEnv.trim()
    : undefined
  const refs = hostRef && hostRef !== config.apiKeyEnv
    ? [config.apiKeyEnv, hostRef]
    : [config.apiKeyEnv]

  const credentials = typeof ctx?.get === 'function' ? ctx.get('credentials') : ctx?.credentials
  for (const ref of refs) {
    if (credentials && typeof credentials.resolve === 'function') {
      try {
        const hit = await credentials.resolve(ref)
        if (hit?.value && typeof hit.value === 'string' && hit.value.trim().length > 0) {
          return hit.value.trim()
        }
      } catch {
        // Fall through to environment / dotenv lookup.
      }
    }

    const fromEnv = env[ref]?.trim()
    if (fromEnv) return fromEnv
  }

  const dshHome = env.DSH_HOME?.trim() || join(homedir(), '.dsh')
  const candidateFiles = [
    join(process.cwd(), '.env'),
    join(dshHome, '.env'),
  ]
  for (const file of candidateFiles) {
    if (!existsSync(file)) continue
    try {
      const content = readFileSync(file, 'utf8')
      for (const ref of refs) {
        const val = readEnvValue(content, ref)
        if (val) return val
      }
    } catch {
      // Ignore unreadable dotenv files.
    }
  }

  return undefined
}
