/**
 * DeepSeek Chat Completions wire serialization, SSE parsing, and dual-mode
 * steering request builders.
 *
 * Mirrors `@deepseek-ai/dsh-llm-deepseek`'s wire vocabulary while adding:
 * - Mode A: `/beta` Chat Prefix Completion (`prefix: true`) with unclosed
 *   `reasoning_content` (`content: ""`) for in-place CoT continuation.
 * - Mode B: Production `/chat/completions` interrupted-CoT handoff preserving
 *   full `tools` / Function Calling compatibility.
 *
 * Zero external runtime dependencies (uses Node built-in `fetch` & `TextDecoder`).
 *
 * @module @ghogiel/dsh-cot-steer/wire
 */

export const SSE_DONE = '[DONE]'

/**
 * Flatten text content blocks from a DSH Message. If a message contains
 * multimodal image blocks (supported by DeepSeek V4.1 in DSH 0.2.x) with no
 * accompanying text, emits a compact placeholder so wire requests never drop
 * or send empty content.
 *
 * @param {Array<{ type: string, text?: string }>} blocks
 * @returns {string}
 */
export function flattenText(blocks) {
  if (!Array.isArray(blocks)) return ''
  let out = ''
  let imageCount = 0
  let fileCount = 0
  for (const block of blocks) {
    if (!block) continue
    if (block.type === 'text' && typeof block.text === 'string') {
      out += block.text
    } else if (block.type === 'image') {
      imageCount++
    } else if (block.type === 'file') {
      fileCount++
    }
  }
  if (out.length === 0 && (imageCount > 0 || fileCount > 0)) {
    const parts = []
    if (imageCount > 0) parts.push(imageCount === 1 ? 'image attachment' : `${imageCount} image attachments`)
    if (fileCount > 0) parts.push(fileCount === 1 ? 'file attachment' : `${fileCount} file attachments`)
    return `[${parts.join(', ')}]`
  }
  return out
}

/**
 * Extract plain user text from a DSH UserMessage (inbox steering item).
 *
 * @param {any} message
 * @returns {string}
 */
export function extractSteerText(message) {
  if (typeof message === 'string') return message.trim()
  if (!message || !Array.isArray(message.content)) return ''
  return flattenText(message.content).trim()
}

/**
 * Inspect whether the request carries active `tools` OR whether the message
 * history contains any `tool-call` / `tool-result` blocks.
 *
 * Live probing confirmed DeepSeek `/beta` returns HTTP 400
 * ("Function call should not be used with prefix") in BOTH cases.
 *
 * @param {any} options - DSH `GenerateOptions`.
 * @returns {{ hasToolsParam: boolean, hasToolHistory: boolean, hasAnyTools: boolean }}
 */
export function inspectToolUsage(options) {
  const hasToolsParam = Array.isArray(options?.tools) && options.tools.length > 0
  let hasToolHistory = false
  for (const msg of options?.messages ?? []) {
    if (msg?.role === 'tool') {
      hasToolHistory = true
      break
    }
    if (!Array.isArray(msg?.content)) continue
    for (const block of msg.content) {
      if (block?.type === 'tool-call' || block?.type === 'tool-result') {
        hasToolHistory = true
        break
      }
    }
    if (hasToolHistory) break
  }
  return {
    hasToolsParam,
    hasToolHistory,
    hasAnyTools: hasToolsParam || hasToolHistory,
  }
}

/**
 * Check whether a provider route targets DeepSeek (eligible for `/beta` prefix).
 *
 * @param {string | undefined} provider
 * @returns {boolean}
 */
export function isDeepSeekProvider(provider) {
  if (typeof provider !== 'string' || provider.length === 0) return true
  return provider.toLowerCase().includes('deepseek')
}

/**
 * Decide which continuation mode to use for a given request and plugin config.
 *
 * @param {any} options - DSH `GenerateOptions`.
 * @param {ReturnType<import('./config.js').normalizeConfig>} config
 * @param {{ inTextPhase?: boolean }} [state]
 * @returns {'prefix' | 'handoff'}
 */
export function selectSteerMode(options, config, state = {}) {
  if (state.inTextPhase) return 'handoff'
  if (config.mode === 'handoff') return 'handoff'
  if (!isDeepSeekProvider(options?.provider)) return 'handoff'
  if (config.mode === 'prefix') {
    if (config.allowPrefixWithTools) return 'prefix'
    const { hasAnyTools } = inspectToolUsage(options)
    if (!hasAnyTools) return 'prefix'
    return config.fallbackOnBetaError ? 'handoff' : 'prefix'
  }
  // mode === 'auto'
  const { hasAnyTools } = inspectToolUsage(options)
  if (hasAnyTools && !config.allowPrefixWithTools) return 'handoff'
  return 'prefix'
}

/**
 * Serialize DSH messages into DeepSeek Chat Completions wire messages.
 *
 * Compatible with BOTH:
 * - DSH 0.2.x: standalone `role: 'tool'` messages carrying top-level
 *   `toolCallId`, plus `role: 'developer'` runtime updates.
 * - DSH 0.1.x: `tool-result` blocks nested inside `role: 'user'` messages.
 *
 * Guarantees strict Chat Completions ordering: every `assistant(tool_calls)`
 * message is immediately followed by `role: 'tool'` responses for all of its
 * `tool_call_id`s before any `user` / `system` update is emitted.
 *
 * @param {any[]} messages
 * @returns {any[]}
 */
export function serializeMessages(messages) {
  const wire = []
  /** @type {Set<string>} */
  let pendingToolIds = new Set()
  /** @type {any[]} */
  const deferredAfterTools = []

  const flushDeferred = () => {
    if (pendingToolIds.size > 0 || deferredAfterTools.length === 0) return
    wire.push(...deferredAfterTools.splice(0, deferredAfterTools.length))
  }

  const closeUnresolvedTools = () => {
    if (pendingToolIds.size === 0) return
    for (const id of pendingToolIds) {
      wire.push({
        role: 'tool',
        tool_call_id: id,
        content: '(tool execution interrupted before result)',
      })
    }
    pendingToolIds.clear()
    flushDeferred()
  }

  for (const message of messages ?? []) {
    if (!message) continue
    const blocks = Array.isArray(message.content) ? message.content : []

    if (message.role === 'developer') {
      const text = flattenText(blocks).trim()
      if (text.length > 0) {
        const entry = { role: 'system', content: text }
        if (pendingToolIds.size > 0) deferredAfterTools.push(entry)
        else wire.push(entry)
      }
      continue
    }

    if (message.role === 'system') {
      const text = flattenText(blocks)
      if (text.length > 0) {
        const entry = { role: 'system', content: text }
        if (pendingToolIds.size > 0) deferredAfterTools.push(entry)
        else wire.push(entry)
      }
      continue
    }

    // DSH 0.2.x standalone tool result message (`role: 'tool'`, top-level `toolCallId`).
    if (message.role === 'tool') {
      const callId = String(message.toolCallId ?? message.tool_call_id ?? '')
      if (callId.length > 0) {
        wire.push({
          role: 'tool',
          tool_call_id: callId,
          content: flattenText(blocks) || '(no output)',
        })
        pendingToolIds.delete(callId)
        flushDeferred()
      }
      continue
    }

    if (message.role === 'assistant') {
      closeUnresolvedTools()
      const text = flattenText(blocks)
      const reasoning = blocks
        .filter(b => b?.type === 'reasoning' && typeof b.text === 'string')
        .map(b => b.text)
        .join('')
      const toolCalls = blocks
        .filter(b => b?.type === 'tool-call')
        .map(b => ({
          id: String(b.id),
          type: 'function',
          function: { name: b.name, arguments: b.arguments },
        }))
      const entry = { role: 'assistant', content: text }
      if (toolCalls.length > 0 && reasoning.length > 0) {
        entry.reasoning_content = reasoning
      }
      if (toolCalls.length > 0) {
        entry.tool_calls = toolCalls
        pendingToolIds = new Set(toolCalls.map(tc => tc.id))
      }
      wire.push(entry)
      continue
    }

    // User role: emit any nested DSH 0.1.x `tool-result` blocks FIRST so they
    // stay immediately adjacent to the preceding `assistant(tool_calls)` turn.
    const toolResults = blocks.filter(b => b?.type === 'tool-result')
    for (const result of toolResults) {
      const callId = String(result.toolCallId ?? result.tool_call_id ?? '')
      if (callId.length === 0) continue
      wire.push({
        role: 'tool',
        tool_call_id: callId,
        content: flattenText(result.content) || '(no output)',
      })
      pendingToolIds.delete(callId)
    }
    flushDeferred()

    const text = flattenText(blocks)
    if (text.length > 0 || toolResults.length === 0) {
      if (pendingToolIds.size > 0) {
        deferredAfterTools.push({ role: 'user', content: text })
      } else {
        wire.push({ role: 'user', content: text })
      }
    }
  }

  closeUnresolvedTools()
  return wire
}

/**
 * Resolve DeepSeek thinking/effort wire fields from DSH `GenerateOptions`.
 *
 * @param {any} options
 */
function resolveThinkingWireFields(options) {
  const effort = options?.reasoningEffort
  if (effort === 'off') return { thinking: { type: 'disabled' } }
  if (effort === 'low' || effort === 'high' || effort === 'max') {
    return { thinking: { type: 'enabled' }, reasoning_effort: effort }
  }
  return { thinking: { type: 'enabled' } }
}

/**
 * Build a Mode A (`/beta` Chat Prefix Completion) request payload that resumes
 * directly inside the unclosed `<think>` block.
 *
 * @param {any} options - Original frozen DSH `GenerateOptions`.
 * @param {string} combinedReasoningPrefix - Accumulated CoT + steer bridge.
 * @param {{ includeTools?: boolean }} [opts]
 * @returns {Record<string, unknown>}
 */
export function buildPrefixContinuationBody(options, combinedReasoningPrefix, opts = {}) {
  const messages = []
  if (typeof options.system === 'string' && options.system.length > 0) {
    messages.push({ role: 'system', content: options.system })
  }
  messages.push(...serializeMessages(options.messages))
  messages.push({
    role: 'assistant',
    prefix: true,
    reasoning_content: combinedReasoningPrefix,
    content: '',
  })

  const body = {
    model: options.model,
    messages,
    stream: true,
    stream_options: { include_usage: true },
    ...resolveThinkingWireFields(options),
  }
  if (opts.includeTools && Array.isArray(options.tools) && options.tools.length > 0) {
    body.tools = options.tools.map(t => ({
      type: 'function',
      function: { name: t.name, description: t.description, parameters: t.parameters },
    }))
  }
  if (options.temperature !== undefined) body.temperature = options.temperature
  if (options.maxTokens !== undefined) body.max_tokens = options.maxTokens
  if (options.stop !== undefined) body.stop = options.stop
  return body
}

/**
 * Build a Mode B (Interrupted-CoT Handoff) request payload targeting the
 * production `/chat/completions` endpoint with full `tools` support.
 *
 * @param {any} options - Original frozen DSH `GenerateOptions`.
 * @param {{ assistantHandoffText: string, userSteerText: string }} handoff
 * @returns {Record<string, unknown>}
 */
export function buildHandoffContinuationBody(options, handoff) {
  const messages = []
  if (typeof options.system === 'string' && options.system.length > 0) {
    messages.push({ role: 'system', content: options.system })
  }
  messages.push(...serializeMessages(options.messages))
  messages.push({
    role: 'assistant',
    content: handoff.assistantHandoffText,
  })
  messages.push({
    role: 'user',
    content: handoff.userSteerText,
  })

  const body = {
    model: options.model,
    messages,
    stream: true,
    stream_options: { include_usage: true },
    ...resolveThinkingWireFields(options),
  }
  if (Array.isArray(options.tools) && options.tools.length > 0) {
    body.tools = options.tools.map(t => ({
      type: 'function',
      function: { name: t.name, description: t.description, parameters: t.parameters },
    }))
  }
  if (options.temperature !== undefined) body.temperature = options.temperature
  if (options.maxTokens !== undefined) body.max_tokens = options.maxTokens
  if (options.stop !== undefined) body.stop = options.stop
  return body
}

/**
 * Parse a `ReadableStream<Uint8Array>` of SSE bytes into raw `data:` payloads,
 * yielding `[DONE]` at the end.
 *
 * @param {ReadableStream<Uint8Array>} body
 * @returns {AsyncGenerator<string>}
 */
export async function* parseSseStream(body) {
  const reader = body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  let dataLines = []

  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      buffer += decoder.decode(value, { stream: true })
      const lines = buffer.split(/\r?\n/)
      buffer = lines.pop() ?? ''

      for (const line of lines) {
        if (line === '') {
          if (dataLines.length > 0) {
            const payload = dataLines.join('\n')
            dataLines = []
            yield payload
            if (payload === SSE_DONE) return
          }
          continue
        }
        if (line.startsWith(':')) continue
        if (line.startsWith('data:')) {
          const val = line.slice(5)
          dataLines.push(val.startsWith(' ') ? val.slice(1) : val)
        }
      }
    }

    // Flush trailing buffered line if terminated by EOF without trailing blank line.
    if (buffer.startsWith('data:')) {
      const val = buffer.slice(5)
      dataLines.push(val.startsWith(' ') ? val.slice(1) : val)
    }
    if (dataLines.length > 0) {
      const payload = dataLines.join('\n')
      yield payload
    }
  } finally {
    try {
      reader.releaseLock()
    } catch {
      // Ignore already-released reader.
    }
  }
}

/**
 * Map DeepSeek wire usage (where `prompt_tokens` includes cache reads) into
 * DSH disjoint `TokenUsage`.
 *
 * @param {any} usage
 */
export function mapWireUsage(usage) {
  if (!usage || typeof usage !== 'object') return undefined
  const cacheRead = usage.prompt_tokens_details?.cached_tokens ?? usage.prompt_cache_hit_tokens
  const reasoning = usage.completion_tokens_details?.reasoning_tokens
  const promptTokens = typeof usage.prompt_tokens === 'number' ? usage.prompt_tokens : 0
  const outputTokens = typeof usage.completion_tokens === 'number' ? usage.completion_tokens : 0
  const totalTokens = typeof usage.total_tokens === 'number' ? usage.total_tokens : undefined
  return {
    inputTokens: Math.max(0, promptTokens - (cacheRead ?? 0)),
    outputTokens,
    ...(totalTokens !== undefined ? { totalTokens } : {}),
    ...(cacheRead !== undefined ? { cacheReadTokens: cacheRead } : {}),
    ...(reasoning !== undefined ? { reasoningTokens: reasoning } : {}),
  }
}

/**
 * Map DeepSeek `finish_reason` to DSH `FinishReason`.
 *
 * @param {string} reason
 */
export function mapWireFinishReason(reason) {
  switch (reason) {
    case 'stop': return { kind: 'stop' }
    case 'tool_calls': return { kind: 'tool-calls' }
    case 'length': return { kind: 'max-tokens' }
    default:
      return {
        kind: 'error',
        failure: { message: `model stopped: ${reason}`, code: String(reason).toUpperCase() },
      }
  }
}

/**
 * Structured error for DeepSeek HTTP non-2xx responses.
 */
export class DeepSeekHttpError extends Error {
  /**
   * @param {number} status
   * @param {string} message
   * @param {string} [code]
   */
  constructor(status, message, code = `HTTP_${status}`) {
    super(message)
    this.name = 'DeepSeekHttpError'
    this.status = status
    this.code = code
  }
}

/**
 * Execute one streaming DeepSeek `/chat/completions` POST request and yield
 * normalized raw delta events (`reasoning`, `text`, `tool-call`, `usage`, `finish`).
 *
 * @param {{
 *   baseURL: string,
 *   apiKey: string,
 *   body: Record<string, unknown>,
 *   signal?: AbortSignal,
 *   fetchImpl?: typeof fetch,
 *   extraHeaders?: Record<string, string>,
 * }} params
 */
export async function* streamDeepSeekWire(params) {
  const fetchFn = params.fetchImpl ?? globalThis.fetch
  const url = `${params.baseURL.replace(/\/+$/, '')}/chat/completions`
  const response = await fetchFn(url, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${params.apiKey}`,
      'content-type': 'application/json',
      accept: 'text/event-stream',
      ...(params.extraHeaders ?? {}),
    },
    body: JSON.stringify(params.body),
    signal: params.signal,
  })

  if (!response.ok) {
    let message = `DeepSeek API error (HTTP ${response.status})`
    let code = response.status === 400 ? 'INVALID_REQUEST' : `HTTP_${response.status}`
    try {
      const parsed = await response.json()
      if (parsed?.error?.message) message = parsed.error.message
      if (parsed?.error?.code) code = String(parsed.error.code)
    } catch {
      // Preserve HTTP status message when body is non-JSON.
    }
    throw new DeepSeekHttpError(response.status, message, code)
  }

  if (!response.body) {
    throw new DeepSeekHttpError(502, 'DeepSeek API returned an empty response body', 'EMPTY_RESPONSE')
  }

  let pendingFinish
  let pendingUsage
  const toolMeta = new Map()

  for await (const payload of parseSseStream(response.body)) {
    if (payload === SSE_DONE) {
      if (pendingUsage) yield { type: 'usage', usage: pendingUsage }
      yield { type: 'finish', reason: pendingFinish ?? { kind: 'stop' } }
      return
    }

    let chunk
    try {
      chunk = JSON.parse(payload)
    } catch {
      throw new DeepSeekHttpError(502, `Malformed SSE payload: ${payload.slice(0, 120)}`, 'MALFORMED_RESPONSE')
    }

    for (const choice of chunk.choices ?? []) {
      const delta = choice.delta
      if (typeof delta?.reasoning_content === 'string' && delta.reasoning_content.length > 0) {
        yield { type: 'reasoning', text: delta.reasoning_content }
      }
      if (typeof delta?.content === 'string' && delta.content.length > 0) {
        yield { type: 'text', text: delta.content }
      }
      for (const tc of delta?.tool_calls ?? []) {
        const idx = tc.index ?? 0
        let entry = toolMeta.get(idx)
        if (!entry) {
          entry = { id: '', name: '' }
          toolMeta.set(idx, entry)
        }
        if (tc.id) entry.id = tc.id
        if (tc.function?.name) entry.name += tc.function.name
        yield {
          type: 'tool-call',
          wireIndex: idx,
          id: entry.id,
          name: tc.function?.name ? entry.name : undefined,
          argumentsDelta: tc.function?.arguments ?? '',
        }
      }
      if (typeof choice.finish_reason === 'string') {
        pendingFinish = mapWireFinishReason(choice.finish_reason)
      }
    }

    if (chunk.usage) {
      pendingUsage = mapWireUsage(chunk.usage)
    }
  }

  // Fallback if upstream ended stream cleanly without explicit [DONE].
  if (pendingUsage) yield { type: 'usage', usage: pendingUsage }
  yield { type: 'finish', reason: pendingFinish ?? { kind: 'stop' } }
}
