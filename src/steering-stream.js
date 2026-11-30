/**
 * Mid-thought CoT steering stream orchestrator.
 *
 * Wraps an active DSH `StreamChunk` async iterable inside the `llm/stream`
 * waterfall. When a user steering message arrives while the model is still in
 * its reasoning phase:
 *
 * 1. Immediately wakes via `Promise.race` (zero wait for next token).
 * 2. Closes the in-flight upstream iterator (aborting the underlying SSE
 *    request without tripping the outer turn's `options.signal`).
 * 3. Consumes the pending steering item from the session's `next-step` inbox
 *    so the agent loop will not replay it redundantly on the next step.
 * 4. Resumes generation via:
 *    - Mode A (In-place CoT Prefix Continuation): appends the steering bridge
 *      to the captured `reasoning_content` and calls DeepSeek `/beta` with
 *      `prefix: true, content: ""`.
 *    - Mode B (Tool-Safe Interrupted-CoT Handoff): wraps the captured CoT and
 *      steering prompt into a standard `/chat/completions` call preserving
 *      full `tools` support.
 * 5. Seamlessly merges block indices, deltas, usage, and finish chunks so
 *    downstream `BlockAssembler`, session logs, and `agent-loop` see one
 *    valid, continuous `StreamChunk` stream.
 *
 * @module @ghogiel/dsh-cot-steer/steering-stream
 */

import {
  buildHandoffContinuationBody,
  buildPrefixContinuationBody,
  DeepSeekHttpError,
  extractSteerText,
  inspectToolUsage,
  selectSteerMode,
  streamDeepSeekWire,
} from './wire.js'

/**
 * Accumulate disjoint `TokenUsage` totals across interrupted + resumed segments.
 *
 * @param {any} total
 * @param {any} delta
 */
function mergeUsage(total, delta) {
  if (!delta) return total
  if (!total) return { ...delta }
  const merged = {
    inputTokens: (total.inputTokens ?? 0) + (delta.inputTokens ?? 0),
    outputTokens: (total.outputTokens ?? 0) + (delta.outputTokens ?? 0),
  }
  const cacheRead = (total.cacheReadTokens ?? 0) + (delta.cacheReadTokens ?? 0)
  if (cacheRead > 0 || total.cacheReadTokens !== undefined || delta.cacheReadTokens !== undefined) {
    merged.cacheReadTokens = cacheRead
  }
  const cacheWrite = (total.cacheWriteTokens ?? 0) + (delta.cacheWriteTokens ?? 0)
  if (cacheWrite > 0 || total.cacheWriteTokens !== undefined || delta.cacheWriteTokens !== undefined) {
    merged.cacheWriteTokens = cacheWrite
  }
  const reasoning = (total.reasoningTokens ?? 0) + (delta.reasoningTokens ?? 0)
  if (reasoning > 0 || total.reasoningTokens !== undefined || delta.reasoningTokens !== undefined) {
    merged.reasoningTokens = reasoning
  }
  if (total.totalTokens !== undefined || delta.totalTokens !== undefined) {
    const fallbackTotal = u => (u.inputTokens ?? 0) + (u.cacheReadTokens ?? 0) + (u.cacheWriteTokens ?? 0) + (u.outputTokens ?? 0)
    merged.totalTokens = (total.totalTokens ?? fallbackTotal(total)) + (delta.totalTokens ?? fallbackTotal(delta))
  }
  return merged
}

/**
 * Build a DSH-native `GenerateOptions` payload for Mode B continuation via
 * `ctx.llm.stream()`. Preserves `options.messages`, `options.tools`,
 * `options.toolHistory`, `options.system`, and all adapter parameters verbatim
 * so the provider's Prefix Cache hits at ~99%+ on long conversations.
 *
 * @param {any} options
 * @param {{
 *   assistantHandoffText: string,
 *   userSteerText: string,
 *   signal: AbortSignal,
 *   steerCount: number,
 * }} params
 */
export function buildHandoffGenerateOptions(options, params) {
  const { assistantHandoffText, userSteerText, signal, steerCount } = params
  const stamp = Date.now()
  const assistantMsg = {
    id: `cot-steer-handoff-a-${steerCount}-${stamp}`,
    role: 'assistant',
    content: [{ type: 'text', text: assistantHandoffText }],
    source: {
      kind: 'model',
      provider: options?.provider ?? 'deepseek-official',
      model: options?.model ?? 'deepseek-flash',
    },
  }
  const userMsg = {
    id: `cot-steer-handoff-u-${steerCount}-${stamp}`,
    role: 'user',
    content: [{ type: 'text', text: userSteerText }],
    source: { kind: 'user' },
  }
  return {
    ...options,
    messages: [...(Array.isArray(options?.messages) ? options.messages : []), assistantMsg, userMsg],
    signal,
  }
}

/**
 * Adapt a DSH `StreamChunk` async iterable (from `ctx.llm.stream()`) into the
 * normalized internal event stream consumed by Phase 2 continuation.
 *
 * @param {AsyncIterable<any>} chunkIterable
 */
async function* adaptStreamChunksToEvents(chunkIterable) {
  for await (const chunk of chunkIterable) {
    if (!chunk || typeof chunk !== 'object') continue
    if (chunk.type === 'reasoning-delta') {
      if (typeof chunk.text === 'string' && chunk.text.length > 0) {
        yield { type: 'reasoning', text: chunk.text }
      }
    } else if (chunk.type === 'text-delta') {
      if (typeof chunk.text === 'string' && chunk.text.length > 0) {
        yield { type: 'text', text: chunk.text }
      }
    } else if (chunk.type === 'tool-call-delta') {
      yield {
        type: 'tool-call',
        wireIndex: chunk.index ?? 0,
        id: typeof chunk.id === 'string' ? chunk.id : '',
        name: typeof chunk.name === 'string' && chunk.name.length > 0 ? chunk.name : undefined,
        argumentsDelta: typeof chunk.argumentsDelta === 'string' ? chunk.argumentsDelta : '',
      }
    } else if (chunk.type === 'usage') {
      yield { type: 'usage', usage: chunk.usage }
    } else if (chunk.type === 'finish') {
      yield { type: 'finish', reason: chunk.reason }
    }
  }
}

/**
 * Per-stream signal hub that allows an external event (`agent/inbox/inserted`)
 * to wake an active `Promise.race` immediately when steering arrives.
 */
export class SteerSignalChannel {
  constructor() {
    /** @type {Array<{ id?: string, text: string, raw: any }>} */
    this.queue = []
    /** @type {(() => void) | null} */
    this._wake = null
    this.closed = false
  }

  /**
   * Push a steering item and wake any awaiting stream immediately.
   *
   * @param {{ id?: string, text: string, raw: any }} item
   */
  push(item) {
    if (this.closed) return
    this.queue.push(item)
    if (this._wake) {
      const fn = this._wake
      this._wake = null
      fn()
    }
  }

  /** Drain all currently queued steering items. */
  drain() {
    if (this.queue.length === 0) return []
    return this.queue.splice(0, this.queue.length)
  }

  /**
   * Wait until at least one steering item is queued, returning both a promise
   * and a `cancel()` disposer so losing races never leak listeners.
   */
  waitForSteer() {
    if (this.queue.length > 0) {
      return { promise: Promise.resolve('steer'), cancel: () => {} }
    }
    let resolved = false
    let ref = null
    const promise = new Promise((resolve) => {
      ref = () => {
        if (resolved) return
        resolved = true
        resolve('steer')
      }
      this._wake = ref
    })
    return {
      promise,
      cancel: () => {
        if (this._wake === ref) this._wake = null
      },
    }
  }

  close() {
    this.closed = true
    this._wake = null
  }
}

/**
 * Stateful async-iterator reader that safely races `.next()` against a
 * `SteerSignalChannel` WITHOUT ever dropping a chunk if a steer wake declines
 * to interrupt (e.g. missing API key fallback).
 */
function createRaceReader(iterator) {
  let pendingNext = null

  return async function nextOrSteer(channel, canInterrupt) {
    if (canInterrupt() && channel.queue.length > 0) {
      return { kind: 'steer' }
    }
    if (pendingNext === null) {
      pendingNext = iterator.next().then(
        result => ({ kind: 'next', result }),
        error => ({ kind: 'error', error }),
      )
    }
    if (!canInterrupt()) {
      const res = await pendingNext
      pendingNext = null
      return res
    }
    const waiter = channel.waitForSteer()
    const steerPromise = waiter.promise.then(() => ({ kind: 'steer' }))
    const winner = await Promise.race([pendingNext, steerPromise])
    waiter.cancel()
    if (winner.kind === 'steer') {
      // Keep `pendingNext` intact in case the caller decides NOT to abort;
      // attach a noop catch so tearing down the iterator never causes an
      // unhandled rejection.
      pendingNext.catch(() => {})
      return winner
    }
    pendingNext = null
    return winner
  }
}

/**
 * Close an async iterator without blocking the caller when the upstream
 * generator is currently suspended inside an un-cancellable `await` (e.g. a
 * stalled SSE `reader.read()`). Calling `.return()` queues generator teardown
 * immediately; any rejection from an aborted transport is swallowed cleanly.
 *
 * @param {AsyncIterator<any> | null | undefined} iterator
 */
function closeIteratorNonBlocking(iterator) {
  if (!iterator || typeof iterator.return !== 'function') return
  try {
    const result = iterator.return()
    if (result && typeof result.catch === 'function') {
      result.catch(() => {})
    }
  } catch {
    // Expected when tearing down an in-flight aborted SSE stream.
  }
}

/**
 * Create a single merged DSH `StreamChunk` async generator that wraps the
 * initial stream and performs mid-thought interruption & continuation on steer.
 *
 * @param {{
 *   options: any,
 *   initialStream: AsyncIterable<any>,
 *   channel: SteerSignalChannel,
 *   config: ReturnType<import('./config.js').normalizeConfig>,
 *   resolveConnection: () => Promise<{ apiKey: string, prodBaseURL: string, betaBaseURL: string } | null>,
 *   reenterHandoffStream?: (nextOptions: any) => AsyncIterable<any>,
 *   consumeInboxItems: (items: Array<{ id?: string, text: string, raw: any }>) => void,
 *   onSteerEvent?: (info: Record<string, unknown>) => void,
 *   fetchImpl?: typeof fetch,
 * }} params
 */
export async function* createSteerableStream(params) {
  const {
    options,
    initialStream,
    channel,
    config,
    resolveConnection,
    reenterHandoffStream,
    consumeInboxItems,
    onSteerEvent,
    fetchImpl,
  } = params

  const hasNativeHandoff = typeof reenterHandoffStream === 'function'

  const outerSignal = options?.signal

  // Unified downstream block-index tracker (guarantees strict DSH StreamChunk
  // invariants: one block-start per index, deltas only while open, block-end
  // once before usage & finish).
  let nextBlockIndex = 0
  let reasoningBlock = null // { index, text, closed }
  let textBlock = null // { index, text, closed }
  const openToolBlocks = new Map() // key -> { index, id, name, arguments, closed }
  const allBlocks = []

  let accumulatedUsage
  let steerCount = 0
  let sawToolCall = false
  let sawText = false

  function ensureReasoningOpen() {
    if (reasoningBlock && !reasoningBlock.closed) return null
    const block = { index: nextBlockIndex++, kind: 'reasoning', text: '', closed: false }
    reasoningBlock = block
    allBlocks.push(block)
    return { type: 'block-start', index: block.index, blockType: 'reasoning' }
  }

  function closeReasoningIfOpen() {
    if (!reasoningBlock || reasoningBlock.closed) return null
    reasoningBlock.closed = true
    return {
      type: 'block-end',
      index: reasoningBlock.index,
      block: { type: 'reasoning', text: reasoningBlock.text },
    }
  }

  function ensureTextOpen() {
    if (textBlock && !textBlock.closed) return null
    const block = { index: nextBlockIndex++, kind: 'text', text: '', closed: false }
    textBlock = block
    allBlocks.push(block)
    return { type: 'block-start', index: block.index, blockType: 'text' }
  }

  function closeAllOpenBlocks() {
    const out = []
    for (const block of allBlocks) {
      if (block.closed) continue
      block.closed = true
      if (block.kind === 'reasoning') {
        out.push({ type: 'block-end', index: block.index, block: { type: 'reasoning', text: block.text } })
      } else if (block.kind === 'text') {
        out.push({ type: 'block-end', index: block.index, block: { type: 'text', text: block.text } })
      } else if (block.kind === 'tool-call') {
        out.push({
          type: 'block-end',
          index: block.index,
          block: {
            type: 'tool-call',
            id: block.id,
            name: block.name,
            arguments: block.arguments,
          },
        })
      }
    }
    return out
  }

  function canInterruptNow() {
    if (outerSignal?.aborted) return false
    if (steerCount >= config.maxSteersPerStep) return false
    if (sawToolCall) return false
    if (sawText && !config.interruptDuringText) return false
    const reasoningLen = reasoningBlock?.text.length ?? 0
    if (!sawText && reasoningLen < config.minReasoningChars) return false
    return true
  }

  // ---- Phase 1: Consume the initial DSH adapter stream ----
  const initialIter = initialStream[Symbol.asyncIterator]()
  const readInitial = createRaceReader(initialIter)
  let pendingSteerBatch = null
  let initialFinishedReason = null

  let resolvedConnection = null

  try {
    while (true) {
      const outcome = await readInitial(channel, canInterruptNow)

      if (outcome.kind === 'error') {
        throw outcome.error
      }

      if (outcome.kind === 'steer') {
        const drained = channel.drain()
        if (drained.length > 0) {
          // Verify transport availability BEFORE tearing down the in-flight stream:
          // - Native Mode B (`ctx.llm.stream`) works without an API key (supports
          //   `deepseek-account`, Claude, OpenAI, etc. with ~99.8% Prefix Cache).
          // - Mode A (`/beta` prefix) requires a DeepSeek API key; if absent and
          //   native Mode B is available (with fallback allowed), switch to Mode B;
          //   otherwise leave the steer in inbox for native L1 handling.
          const plannedMode = selectSteerMode(options, config, { inTextPhase: sawText })
          if (plannedMode === 'handoff' && hasNativeHandoff) {
            pendingSteerBatch = drained
            closeIteratorNonBlocking(initialIter)
            break
          }
          resolvedConnection = await resolveConnection()
          if (!resolvedConnection) {
            if (plannedMode === 'prefix' && hasNativeHandoff && config.fallbackOnBetaError) {
              pendingSteerBatch = drained
              closeIteratorNonBlocking(initialIter)
              break
            }
            continue
          }
          pendingSteerBatch = drained
          closeIteratorNonBlocking(initialIter)
          break
        }
        continue
      }

      const { done, value: chunk } = outcome.result
      if (done) break

      switch (chunk.type) {
        case 'block-start': {
          if (chunk.blockType === 'reasoning') {
            const start = ensureReasoningOpen()
            if (start) yield start
          } else if (chunk.blockType === 'text') {
            sawText = true
            const endR = closeReasoningIfOpen()
            if (endR) yield endR
            const start = ensureTextOpen()
            if (start) yield start
          } else if (chunk.blockType === 'tool-call') {
            sawToolCall = true
            const endR = closeReasoningIfOpen()
            if (endR) yield endR
            const b = { index: nextBlockIndex++, kind: 'tool-call', id: '', name: '', arguments: '', closed: false }
            openToolBlocks.set(`init:${chunk.index}`, b)
            allBlocks.push(b)
            yield { type: 'block-start', index: b.index, blockType: 'tool-call' }
          }
          break
        }
        case 'reasoning-delta': {
          if (typeof chunk.text !== 'string' || chunk.text.length === 0) break
          const start = ensureReasoningOpen()
          if (start) yield start
          reasoningBlock.text += chunk.text
          yield { type: 'reasoning-delta', index: reasoningBlock.index, text: chunk.text }
          break
        }
        case 'text-delta': {
          if (typeof chunk.text !== 'string' || chunk.text.length === 0) break
          sawText = true
          const endR = closeReasoningIfOpen()
          if (endR) yield endR
          const start = ensureTextOpen()
          if (start) yield start
          textBlock.text += chunk.text
          yield { type: 'text-delta', index: textBlock.index, text: chunk.text }
          break
        }
        case 'tool-call-delta': {
          sawToolCall = true
          const key = `init:${chunk.index}`
          let b = openToolBlocks.get(key)
          if (!b) {
            const endR = closeReasoningIfOpen()
            if (endR) yield endR
            b = { index: nextBlockIndex++, kind: 'tool-call', id: '', name: '', arguments: '', closed: false }
            openToolBlocks.set(key, b)
            allBlocks.push(b)
            yield { type: 'block-start', index: b.index, blockType: 'tool-call' }
          }
          if (typeof chunk.id === 'string' && chunk.id.length > 0) b.id = chunk.id
          if (typeof chunk.name === 'string' && chunk.name.length > 0) b.name = chunk.name
          const argsDelta = typeof chunk.argumentsDelta === 'string' ? chunk.argumentsDelta : ''
          b.arguments += argsDelta
          yield {
            type: 'tool-call-delta',
            index: b.index,
            id: b.id,
            ...(typeof chunk.name === 'string' ? { name: chunk.name } : {}),
            argumentsDelta: argsDelta,
          }
          break
        }
        case 'block-end': {
          // Defer closing reasoning until we know whether steering interrupts
          // before text/finish; forward non-reasoning closures immediately.
          if (chunk.block?.type === 'text' && textBlock && !textBlock.closed) {
            textBlock.closed = true
            yield { type: 'block-end', index: textBlock.index, block: { type: 'text', text: textBlock.text } }
          } else if (chunk.block?.type === 'tool-call') {
            const b = openToolBlocks.get(`init:${chunk.index}`)
            if (b && !b.closed) {
              b.closed = true
              yield {
                type: 'block-end',
                index: b.index,
                block: { type: 'tool-call', id: b.id, name: b.name, arguments: b.arguments },
              }
            }
          }
          break
        }
        case 'usage': {
          accumulatedUsage = mergeUsage(accumulatedUsage, chunk.usage)
          break
        }
        case 'finish': {
          initialFinishedReason = chunk.reason
          break
        }
      }
    }
  } finally {
    if (!pendingSteerBatch) {
      closeIteratorNonBlocking(initialIter)
    }
  }

  // If no mid-thought steering interrupted the initial stream, finalize cleanly.
  if (!pendingSteerBatch) {
    for (const endChunk of closeAllOpenBlocks()) yield endChunk
    if (accumulatedUsage) yield { type: 'usage', usage: accumulatedUsage }
    yield { type: 'finish', reason: initialFinishedReason ?? { kind: 'stop' } }
    return
  }

  // ---- Phase 2: Mid-thought Steering Continuation Loop (supports multiple steers!) ----
  let finalFinishReason = null
  let activeBatch = pendingSteerBatch

  while (activeBatch && activeBatch.length > 0) {
    steerCount++
    // Remove these steering items from the DSH next-step inbox so agent-loop
    // does not replay them again on the next step boundary.
    consumeInboxItems(activeBatch)

    const combinedSteerText = activeBatch
      .map(item => item.text || extractSteerText(item.raw))
      .filter(Boolean)
      .join('\n')

    let chosenMode = selectSteerMode(options, config, { inTextPhase: sawText })
    const toolInfo = inspectToolUsage(options)

    // Determine transport:
    // - Mode B prefers native DSH `ctx.llm.stream()` re-entry (exact bit-for-bit
    //   prefix preservation -> ~99.8% cache hit, full multimodal/account support).
    // - Mode A uses direct `/beta` Chat Prefix Completion; if no API key is
    //   available and native Mode B is present, downgrade cleanly to Mode B.
    let connection = null
    if (chosenMode === 'prefix') {
      connection = resolvedConnection ?? await resolveConnection()
      resolvedConnection = null
      if (!connection) {
        if (hasNativeHandoff && config.fallbackOnBetaError) {
          chosenMode = 'handoff'
        } else {
          break
        }
      }
    } else if (!hasNativeHandoff) {
      connection = resolvedConnection ?? await resolveConnection()
      resolvedConnection = null
      if (!connection) break
    } else {
      resolvedConnection = null
    }

    const resolveTransport = (mode) => (
      mode === 'prefix'
        ? 'deepseek-beta'
        : (hasNativeHandoff ? 'dsh-llm' : 'deepseek-wire')
    )

    onSteerEvent?.({
      type: 'cot-steer/triggered',
      steerIndex: steerCount,
      mode: chosenMode,
      transport: resolveTransport(chosenMode),
      hasTools: toolInfo.hasAnyTools,
      capturedReasoningChars: reasoningBlock?.text.length ?? 0,
      steerText: combinedSteerText,
    })

    // Build continuation request according to chosenMode.
    const reasoningBeforeSteer = reasoningBlock?.text ?? ''
    const priorSummary = sawText && textBlock
      ? `${reasoningBeforeSteer}\n[此前已输出的部分正文]\n${textBlock.text}`
      : reasoningBeforeSteer
    const buildHandoffTexts = () => ({
      assistantHandoffText: config.formatHandoffAssistant(priorSummary, config.handoffMaxReasoningChars),
      userSteerText: config.formatHandoffUser(combinedSteerText),
    })

    let activeMode = chosenMode
    let bridgeText = ''
    let resumeBaseURL = connection?.prodBaseURL
    let resumeBody
    let handoffTexts = null

    if (activeMode === 'prefix') {
      bridgeText = config.formatPrefixBridge(combinedSteerText)
      const startR = ensureReasoningOpen()
      if (startR) yield startR
      reasoningBlock.text += bridgeText
      if (config.emitBridgeDelta) {
        yield { type: 'reasoning-delta', index: reasoningBlock.index, text: bridgeText }
      }
      resumeBaseURL = connection.betaBaseURL
      resumeBody = buildPrefixContinuationBody(options, reasoningBlock.text, {
        includeTools: config.allowPrefixWithTools,
      })
    } else {
      if (sawText && textBlock && !textBlock.closed) {
        const divider = `\n\n---\n*[已按中途引导转向：${combinedSteerText}]*\n\n`
        textBlock.text += divider
        if (config.emitBridgeDelta) {
          yield { type: 'text-delta', index: textBlock.index, text: divider }
        }
        textBlock.closed = true
        yield { type: 'block-end', index: textBlock.index, block: { type: 'text', text: textBlock.text } }
      }
      const handoffBanner = `\n\n[已切换至工具安全续思模式，注入用户引导：${combinedSteerText}]\n\n`
      const startR = ensureReasoningOpen()
      if (startR) yield startR
      reasoningBlock.text += handoffBanner
      if (config.emitBridgeDelta) {
        yield { type: 'reasoning-delta', index: reasoningBlock.index, text: handoffBanner }
      }
      handoffTexts = buildHandoffTexts()
      if (!hasNativeHandoff) {
        resumeBaseURL = connection.prodBaseURL
        resumeBody = buildHandoffContinuationBody(options, handoffTexts)
      }
    }

    // Attempt continuation stream (with automatic Mode A -> Mode B fallback on HTTP 400).
    let nextBatch = null
    let attempt = 0
    while (attempt < 2) {
      attempt++
      const innerAbort = new AbortController()
      const fusedSignal = outerSignal
        ? AbortSignal.any([outerSignal, innerAbort.signal])
        : innerAbort.signal

      const useNativeHandoff = activeMode === 'handoff' && hasNativeHandoff
      let wireIter
      try {
        if (useNativeHandoff) {
          const nextOptions = buildHandoffGenerateOptions(options, {
            ...handoffTexts,
            signal: fusedSignal,
            steerCount,
          })
          wireIter = adaptStreamChunksToEvents(reenterHandoffStream(nextOptions))[Symbol.asyncIterator]()
        } else {
          wireIter = streamDeepSeekWire({
            baseURL: resumeBaseURL,
            apiKey: connection.apiKey,
            body: resumeBody,
            signal: fusedSignal,
            fetchImpl,
          })[Symbol.asyncIterator]()
        }
      } catch (err) {
        finalFinishReason = {
          kind: 'error',
          failure: {
            message: err instanceof Error ? err.message : String(err),
            code: 'TRANSPORT',
          },
        }
        break
      }
      const readWire = createRaceReader(wireIter)

      const stepToolBlocks = new Map()
      let gotAnyWireChunk = false
      let fallbackNeeded = false

      try {
        while (true) {
          const outcome = await readWire(channel, canInterruptNow)

          if (outcome.kind === 'error') {
            const err = outcome.error
            if (
              activeMode === 'prefix' &&
              !gotAnyWireChunk &&
              config.fallbackOnBetaError &&
              err instanceof DeepSeekHttpError &&
              err.status === 400
            ) {
              onSteerEvent?.({
                type: 'cot-steer/beta-fallback',
                reason: err.message,
                status: err.status,
                transport: resolveTransport('handoff'),
              })
              activeMode = 'handoff'
              handoffTexts = buildHandoffTexts()
              if (!hasNativeHandoff) {
                resumeBaseURL = connection.prodBaseURL
                resumeBody = buildHandoffContinuationBody(options, handoffTexts)
              }
              fallbackNeeded = true
              break
            }
            if (outerSignal?.aborted) {
              finalFinishReason = {
                kind: 'aborted',
                failure: { message: 'DeepSeek steered request aborted by caller', code: 'ABORTED' },
              }
              break
            }
            finalFinishReason = {
              kind: 'error',
              failure: {
                message: err instanceof Error ? err.message : String(err),
                code: err instanceof DeepSeekHttpError ? err.code : 'TRANSPORT',
                ...(err instanceof DeepSeekHttpError ? { status: err.status } : {}),
              },
            }
            break
          }

          if (outcome.kind === 'steer') {
            const drained = channel.drain()
            if (drained.length > 0) {
              nextBatch = drained
              innerAbort.abort('cot_steer_reinterrupt')
              closeIteratorNonBlocking(wireIter)
              break
            }
            continue
          }

          const { done, value: event } = outcome.result
          if (done) break
          gotAnyWireChunk = true

          if (event.type === 'reasoning') {
            const startR = ensureReasoningOpen()
            if (startR) yield startR
            reasoningBlock.text += event.text
            yield { type: 'reasoning-delta', index: reasoningBlock.index, text: event.text }
          } else if (event.type === 'text') {
            sawText = true
            const endR = closeReasoningIfOpen()
            if (endR) yield endR
            const startT = ensureTextOpen()
            if (startT) yield startT
            textBlock.text += event.text
            yield { type: 'text-delta', index: textBlock.index, text: event.text }
          } else if (event.type === 'tool-call') {
            sawToolCall = true
            let b = stepToolBlocks.get(event.wireIndex)
            if (!b) {
              const endR = closeReasoningIfOpen()
              if (endR) yield endR
              b = {
                index: nextBlockIndex++,
                kind: 'tool-call',
                id: event.id || `call_${steerCount}_${event.wireIndex}`,
                name: event.name ?? '',
                arguments: '',
                closed: false,
              }
              stepToolBlocks.set(event.wireIndex, b)
              allBlocks.push(b)
              yield { type: 'block-start', index: b.index, blockType: 'tool-call' }
            }
            if (event.id) b.id = event.id
            if (event.name) b.name = event.name
            b.arguments += event.argumentsDelta
            yield {
              type: 'tool-call-delta',
              index: b.index,
              id: b.id,
              ...(event.name !== undefined ? { name: event.name } : {}),
              argumentsDelta: event.argumentsDelta,
            }
          } else if (event.type === 'usage') {
            accumulatedUsage = mergeUsage(accumulatedUsage, event.usage)
          } else if (event.type === 'finish') {
            finalFinishReason = event.reason
          }
        }
      } finally {
        if (!nextBatch) {
          innerAbort.abort('cot_steer_stream_done')
          closeIteratorNonBlocking(wireIter)
        }
      }

      if (!fallbackNeeded) break
    }

    activeBatch = nextBatch
  }

  // Finalize every open block, then emit combined usage and terminal finish.
  for (const endChunk of closeAllOpenBlocks()) yield endChunk
  if (accumulatedUsage) yield { type: 'usage', usage: accumulatedUsage }
  yield { type: 'finish', reason: finalFinishReason ?? { kind: 'stop' } }
}
