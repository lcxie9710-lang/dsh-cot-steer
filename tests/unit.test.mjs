/**
 * Offline unit test suite for `@ghogiel/dsh-cot-steer`.
 * Zero network calls, zero external dependencies — runs with plain `node`.
 */

import assert from 'node:assert/strict'
import {
  apply,
  buildHandoffContinuationBody,
  buildHandoffGenerateOptions,
  buildPrefixContinuationBody,
  createCotSteerController,
  inspectToolUsage,
  normalizeConfig,
  resolveEndpoints,
  selectSteerMode,
  serializeMessages,
} from '../src/index.js'

let passed = 0
let failed = 0

async function test(name, fn) {
  try {
    await fn()
    passed++
    console.log(`  ok   ${name}`)
  } catch (err) {
    failed++
    console.error(`  FAIL ${name}`)
    console.error(`       ${err?.stack || err}`)
  }
}

/** Build a fake SSE ReadableStream from an array of wire payloads. */
function makeSseResponse(events, options = {}) {
  const { status = 200, delayMs = 0, holdAfterIndex = -1, releasePromise = null } = options
  if (status !== 200) {
    return new Response(JSON.stringify(events), {
      status,
      headers: { 'content-type': 'application/json' },
    })
  }
  const encoder = new TextEncoder()
  const stream = new ReadableStream({
    async start(controller) {
      for (let i = 0; i < events.length; i++) {
        if (delayMs > 0) await new Promise(r => setTimeout(r, delayMs))
        const item = events[i]
        const line = typeof item === 'string'
          ? `data: ${item}\n\n`
          : `data: ${JSON.stringify(item)}\n\n`
        controller.enqueue(encoder.encode(line))
        if (i === holdAfterIndex && releasePromise) {
          await releasePromise
        }
      }
      controller.close()
    },
  })
  return new Response(stream, {
    status: 200,
    headers: { 'content-type': 'text/event-stream' },
  })
}

/** Minimal DSH BlockAssembler validator to guarantee StreamChunk contract fidelity. */
function assembleChunks(chunks) {
  const blocks = new Map()
  const order = []
  let usage
  let finish
  let sawFinish = false

  for (const chunk of chunks) {
    assert.equal(sawFinish, false, `chunk emitted after finish: ${JSON.stringify(chunk)}`)
    if (chunk.type === 'block-start') {
      assert.equal(blocks.has(chunk.index), false, `duplicate block-start for index ${chunk.index}`)
      order.push(chunk.index)
      blocks.set(chunk.index, { type: chunk.blockType, text: '', arguments: '', closed: false })
    } else if (chunk.type === 'reasoning-delta' || chunk.type === 'text-delta') {
      const b = blocks.get(chunk.index)
      assert.ok(b, `delta for unopened block ${chunk.index}`)
      assert.equal(b.closed, false, `delta for closed block ${chunk.index}`)
      b.text += chunk.text
    } else if (chunk.type === 'tool-call-delta') {
      const b = blocks.get(chunk.index)
      assert.ok(b, `tool-call-delta for unopened block ${chunk.index}`)
      assert.equal(b.closed, false, `tool-call-delta for closed block ${chunk.index}`)
      b.id = chunk.id
      if (chunk.name) b.name = chunk.name
      b.arguments += chunk.argumentsDelta
    } else if (chunk.type === 'block-end') {
      const b = blocks.get(chunk.index)
      assert.ok(b, `block-end for unopened block ${chunk.index}`)
      assert.equal(b.closed, false, `duplicate block-end for index ${chunk.index}`)
      b.closed = true
      b.finalBlock = chunk.block
    } else if (chunk.type === 'usage') {
      usage = chunk.usage
    } else if (chunk.type === 'finish') {
      sawFinish = true
      finish = chunk.reason
    }
  }

  for (const idx of order) {
    assert.equal(blocks.get(idx).closed, true, `block ${idx} left unclosed`)
  }
  assert.equal(sawFinish, true, 'stream ended without finish chunk')
  return {
    blocks: order.map(idx => blocks.get(idx).finalBlock),
    usage,
    finish,
  }
}

/** Create a fake Cordis ctx + agent + inbox. */
function makeHarnessFixture(sessionId = 'sess-1') {
  const nextStep = []
  const nextTurn = []
  const removedIds = []
  const agent = {
    id: sessionId,
    inbox: {
      nextStep,
      nextTurn,
      remove(id) {
        const idx = nextStep.findIndex(m => m.id === id)
        if (idx >= 0) {
          nextStep.splice(idx, 1)
          removedIds.push(id)
          return true
        }
        return false
      },
    },
  }
  const listeners = new Map()
  const ctx = {
    logger: { info() {}, warn() {}, error() {} },
    get() { return undefined },
    agents: {
      get(id) { return String(id) === String(sessionId) ? agent : undefined },
    },
    on(event, fn) {
      if (!listeners.has(event)) listeners.set(event, [])
      listeners.get(event).push(fn)
      return () => {}
    },
    emitInboxInserted(message) {
      nextStep.push(message)
      for (const fn of listeners.get('agent/inbox/inserted') ?? []) {
        fn({ agent, message })
      }
    },
  }
  return { ctx, agent, nextStep, nextTurn, removedIds, listeners }
}

console.log('\n@ghogiel/dsh-cot-steer unit tests\n')

await test('1. inspectToolUsage detects both active tools param and historical tool_calls', () => {
  assert.deepEqual(inspectToolUsage({ messages: [] }), {
    hasToolsParam: false,
    hasToolHistory: false,
    hasAnyTools: false,
  })
  assert.deepEqual(
    inspectToolUsage({ tools: [{ name: 'bash', description: 'run', parameters: {} }], messages: [] }),
    { hasToolsParam: true, hasToolHistory: false, hasAnyTools: true },
  )
  assert.deepEqual(
    inspectToolUsage({
      messages: [
        { role: 'assistant', content: [{ type: 'tool-call', id: 'c1', name: 'bash', arguments: '{}' }] },
      ],
    }),
    { hasToolsParam: false, hasToolHistory: true, hasAnyTools: true },
  )
})

await test('2. selectSteerMode routes auto/prefix/handoff correctly', () => {
  const autoCfg = normalizeConfig({ mode: 'auto' })
  assert.equal(selectSteerMode({ messages: [] }, autoCfg), 'prefix')
  assert.equal(selectSteerMode({ tools: [{ name: 'bash' }], messages: [] }, autoCfg), 'handoff')

  const selfHostedCfg = normalizeConfig({ mode: 'auto', allowPrefixWithTools: true })
  assert.equal(selectSteerMode({ tools: [{ name: 'bash' }], messages: [] }, selfHostedCfg), 'prefix')

  const handoffOnlyCfg = normalizeConfig({ mode: 'handoff' })
  assert.equal(selectSteerMode({ messages: [] }, handoffOnlyCfg), 'handoff')

  assert.equal(selectSteerMode({ messages: [] }, autoCfg, { inTextPhase: true }), 'handoff')
})

await test('3. Mode A: interrupts active reasoning immediately via Promise.race and resumes on /beta prefix:true', async () => {
  const { ctx, removedIds } = makeHarnessFixture('sess-mode-a')
  const capturedFetches = []
  const steerEvents = []
  let initialAborted = false

  const mockFetch = async (url, init) => {
    capturedFetches.push({ url, body: JSON.parse(init.body) })
    return makeSseResponse([
      { choices: [{ delta: { reasoning_content: '现在改用 Rust 的原地 slice 分区。' } }] },
      { choices: [{ delta: { content: 'fn quicksort(a: &mut [i32]) {}' }, finish_reason: 'stop' }] },
      {
        choices: [],
        usage: {
          prompt_tokens: 150,
          completion_tokens: 35,
          prompt_cache_hit_tokens: 128,
          completion_tokens_details: { reasoning_tokens: 15 },
        },
      },
      '[DONE]',
    ])
  }

  const controller = createCotSteerController(
    ctx,
    { mode: 'auto', apiKey: 'test-key', minReasoningChars: 10 },
    { fetchImpl: mockFetch, onSteerEvent: e => steerEvents.push(e) },
  )

  let initialYields = 0
  // Initial stream emits periodic reasoning chunks like a live SSE stream.
  async function* slowInitialStream() {
    try {
      yield { type: 'block-start', index: 0, blockType: 'reasoning' }
      yield { type: 'reasoning-delta', index: 0, text: '用户想用 Python 写一个快速排序算法，我先构思递归分区。' }
      for (let i = 0; i < 40; i++) {
        await new Promise(r => setTimeout(r, 15))
        initialYields++
        yield { type: 'reasoning-delta', index: 0, text: '继续思考...' }
      }
    } finally {
      initialAborted = true
    }
  }

  const options = Object.freeze({
    provider: 'deepseek-official',
    model: 'deepseek-flash',
    sessionId: 'sess-mode-a',
    system: '你是一个编程助手。',
    messages: [{ role: 'user', content: [{ type: 'text', text: '用 Python 写快排' }] }],
  })

  const stream = controller.interceptStream(options, () => slowInitialStream())
  const chunks = []

  // Push steer 30ms after stream starts (while initial stream is stalled in thinking).
  setTimeout(() => {
    const steerMsg = {
      id: 'msg-steer-1',
      role: 'user',
      content: [{ type: 'text', text: '不要 Python，改用 Rust 实现' }],
      source: { kind: 'user' },
    }
    ctx.agents.get('sess-mode-a').inbox.nextStep.push(steerMsg)
    controller.onInboxInserted({ agent: ctx.agents.get('sess-mode-a'), message: steerMsg })
  }, 30)

  for await (const chunk of stream) {
    chunks.push(chunk)
  }

  // Allow the pending 15ms timer in slowInitialStream to settle and enter its finally block.
  await new Promise(r => setTimeout(r, 30))
  assert.equal(initialAborted, true, 'initial SSE iterator must be closed cleanly')
  assert.ok(initialYields < 5, `expected early abort, got ${initialYields} yields`)
  assert.deepEqual(removedIds, ['msg-steer-1'], 'steer message must be removed from next-step inbox')
  assert.equal(capturedFetches.length, 1)
  assert.equal(capturedFetches[0].url, 'https://api.deepseek.com/beta/chat/completions')

  const lastMsg = capturedFetches[0].body.messages.at(-1)
  assert.equal(lastMsg.role, 'assistant')
  assert.equal(lastMsg.prefix, true)
  assert.equal(lastMsg.content, '')
  assert.ok(lastMsg.reasoning_content.startsWith('用户想用 Python 写一个快速排序算法'))
  assert.ok(lastMsg.reasoning_content.includes('不要 Python，改用 Rust 实现'))

  const assembled = assembleChunks(chunks)
  assert.equal(assembled.blocks.length, 2)
  assert.equal(assembled.blocks[0].type, 'reasoning')
  assert.ok(assembled.blocks[0].text.includes('现在改用 Rust 的原地 slice 分区'))
  assert.equal(assembled.blocks[1].type, 'text')
  assert.equal(assembled.blocks[1].text, 'fn quicksort(a: &mut [i32]) {}')
  assert.equal(assembled.usage.cacheReadTokens, 128)
  assert.equal(assembled.usage.inputTokens, 22) // 150 - 128 disjoint
  assert.deepEqual(assembled.finish, { kind: 'stop' })
  assert.equal(steerEvents[0].mode, 'prefix')
})

await test('4. Mode B: auto-routes to tool-safe Interrupted-CoT Handoff when tools exist and yields valid tool-call', async () => {
  const { ctx, removedIds } = makeHarnessFixture('sess-mode-b')
  const capturedFetches = []
  const steerEvents = []

  const mockFetch = async (url, init) => {
    capturedFetches.push({ url, body: JSON.parse(init.body) })
    return makeSseResponse([
      { choices: [{ delta: { reasoning_content: '用户改为查北京天气，立刻调工具。' } }] },
      {
        choices: [{
          delta: {
            tool_calls: [{ index: 0, id: 'call_wx_1', function: { name: 'get_weather', arguments: '{"city":' } }],
          },
        }],
      },
      {
        choices: [{
          delta: {
            tool_calls: [{ index: 0, function: { arguments: '"北京"}' } }],
          },
          finish_reason: 'tool_calls',
        }],
      },
      { choices: [], usage: { prompt_tokens: 300, completion_tokens: 40, prompt_cache_hit_tokens: 256 } },
      '[DONE]',
    ])
  }

  const controller = createCotSteerController(
    ctx,
    { mode: 'auto', apiKey: 'test-key', minReasoningChars: 5 },
    { fetchImpl: mockFetch, onSteerEvent: e => steerEvents.push(e) },
  )

  async function* slowInitialStream() {
    yield { type: 'block-start', index: 0, blockType: 'reasoning' }
    yield { type: 'reasoning-delta', index: 0, text: '先写一段上海旅游介绍...' }
    await new Promise(() => {})
  }

  const options = Object.freeze({
    provider: 'deepseek-official',
    model: 'deepseek-flash',
    sessionId: 'sess-mode-b',
    tools: [{ name: 'get_weather', description: 'weather', parameters: { type: 'object' } }],
    messages: [{ role: 'user', content: [{ type: 'text', text: '介绍上海' }] }],
  })

  const stream = controller.interceptStream(options, () => slowInitialStream())
  setTimeout(() => {
    const steerMsg = {
      id: 'msg-steer-tool',
      role: 'user',
      content: [{ type: 'text', text: '改成调用 get_weather 查北京天气' }],
      source: { kind: 'user' },
    }
    ctx.agents.get('sess-mode-b').inbox.nextStep.push(steerMsg)
    controller.onInboxInserted({ agent: ctx.agents.get('sess-mode-b'), message: steerMsg })
  }, 25)

  const chunks = []
  for await (const chunk of stream) chunks.push(chunk)

  assert.deepEqual(removedIds, ['msg-steer-tool'])
  assert.equal(capturedFetches.length, 1)
  assert.equal(capturedFetches[0].url, 'https://api.deepseek.com/chat/completions')
  assert.equal(capturedFetches[0].body.tools.length, 1)
  assert.equal(capturedFetches[0].body.messages.at(-1).role, 'user')
  assert.equal(capturedFetches[0].body.messages.at(-2).role, 'assistant')
  assert.equal(capturedFetches[0].body.messages.at(-2).prefix, undefined)

  const assembled = assembleChunks(chunks)
  assert.equal(assembled.blocks.length, 2)
  assert.equal(assembled.blocks[0].type, 'reasoning')
  assert.equal(assembled.blocks[1].type, 'tool-call')
  assert.equal(assembled.blocks[1].id, 'call_wx_1')
  assert.equal(assembled.blocks[1].name, 'get_weather')
  assert.equal(assembled.blocks[1].arguments, '{"city":"北京"}')
  assert.deepEqual(assembled.finish, { kind: 'tool-calls' })
  assert.equal(steerEvents[0].mode, 'handoff')
})

await test('5. Automatic defensive fallback: /beta HTTP 400 falls back to Mode B seamlessly', async () => {
  const { ctx } = makeHarnessFixture('sess-fallback')
  const calls = []
  const steerEvents = []

  const mockFetch = async (url, init) => {
    calls.push({ url, body: JSON.parse(init.body) })
    if (url.includes('/beta/')) {
      return makeSseResponse(
        { error: { message: 'Function call should not be used with prefix', code: 'invalid_request_error' } },
        { status: 400 },
      )
    }
    return makeSseResponse([
      { choices: [{ delta: { reasoning_content: '降级后继续思考。' } }] },
      { choices: [{ delta: { content: 'fallback ok' }, finish_reason: 'stop' }] },
      '[DONE]',
    ])
  }

  const controller = createCotSteerController(
    ctx,
    { mode: 'prefix', allowPrefixWithTools: true, fallbackOnBetaError: true, apiKey: 'test-key', minReasoningChars: 5 },
    { fetchImpl: mockFetch, onSteerEvent: e => steerEvents.push(e) },
  )

  async function* slowInitialStream() {
    yield { type: 'reasoning-delta', index: 0, text: '初始思考内容足够长...' }
    await new Promise(() => {})
  }

  const options = Object.freeze({
    provider: 'deepseek-official',
    model: 'deepseek-flash',
    sessionId: 'sess-fallback',
    messages: [{ role: 'user', content: [{ type: 'text', text: 'hi' }] }],
  })

  const stream = controller.interceptStream(options, () => slowInitialStream())
  setTimeout(() => {
    const steerMsg = {
      id: 'msg-fb',
      role: 'user',
      content: [{ type: 'text', text: '换个方向' }],
      source: { kind: 'user' },
    }
    ctx.agents.get('sess-fallback').inbox.nextStep.push(steerMsg)
    controller.onInboxInserted({ agent: ctx.agents.get('sess-fallback'), message: steerMsg })
  }, 20)

  const chunks = []
  for await (const chunk of stream) chunks.push(chunk)

  assert.equal(calls.length, 2)
  assert.ok(calls[0].url.includes('/beta/'))
  assert.ok(!calls[1].url.includes('/beta/'))
  assert.ok(steerEvents.some(e => e.type === 'cot-steer/beta-fallback'))

  const assembled = assembleChunks(chunks)
  assert.equal(assembled.blocks[1].text, 'fallback ok')
  assert.deepEqual(assembled.finish, { kind: 'stop' })
})

await test('6. Supports multiple consecutive mid-thought steers within a single step', async () => {
  const { ctx, removedIds } = makeHarnessFixture('sess-multi')
  let fetchCount = 0
  const bodies = []

  const mockFetch = async (_url, init) => {
    fetchCount++
    bodies.push(JSON.parse(init.body))
    if (fetchCount === 1) {
      // First resumed stream pauses inside reasoning so steer #2 can interrupt it!
      return makeSseResponse(
        [{ choices: [{ delta: { reasoning_content: '第一轮转向：考虑 Go 语言实现。' } }] }],
        { holdAfterIndex: 0, releasePromise: new Promise(() => {}) },
      )
    }
    return makeSseResponse([
      { choices: [{ delta: { reasoning_content: '第二轮转向：改用 Zig 实现。' } }] },
      { choices: [{ delta: { content: 'pub fn main() void {}' }, finish_reason: 'stop' }] },
      '[DONE]',
    ])
  }

  const controller = createCotSteerController(
    ctx,
    { mode: 'auto', apiKey: 'test-key', minReasoningChars: 5, maxSteersPerStep: 3 },
    { fetchImpl: mockFetch },
  )

  async function* slowInitialStream() {
    yield { type: 'reasoning-delta', index: 0, text: '最初思考 Python 实现...' }
    await new Promise(() => {})
  }

  const options = Object.freeze({
    provider: 'deepseek-official',
    model: 'deepseek-flash',
    sessionId: 'sess-multi',
    messages: [{ role: 'user', content: [{ type: 'text', text: '写个程序' }] }],
  })

  const stream = controller.interceptStream(options, () => slowInitialStream())
  const sendSteer = (id, text) => {
    const msg = { id, role: 'user', content: [{ type: 'text', text }], source: { kind: 'user' } }
    ctx.agents.get('sess-multi').inbox.nextStep.push(msg)
    controller.onInboxInserted({ agent: ctx.agents.get('sess-multi'), message: msg })
  }

  setTimeout(() => sendSteer('s1', '改用 Go'), 20)
  setTimeout(() => sendSteer('s2', '再改用 Zig'), 80)

  const chunks = []
  for await (const chunk of stream) chunks.push(chunk)

  assert.equal(fetchCount, 2)
  assert.deepEqual(removedIds, ['s1', 's2'])
  // Second request must preserve BOTH initial reasoning AND steer #1 reasoning!
  const secondCot = bodies[1].messages.at(-1).reasoning_content
  assert.ok(secondCot.includes('最初思考 Python 实现'))
  assert.ok(secondCot.includes('第一轮转向：考虑 Go 语言实现'))
  assert.ok(secondCot.includes('再改用 Zig'))

  const assembled = assembleChunks(chunks)
  assert.equal(assembled.blocks[0].type, 'reasoning')
  assert.equal(assembled.blocks[1].text, 'pub fn main() void {}')
})

await test('7. Does NOT swallow steer when stream already entered text phase (preserves L1 inbox)', async () => {
  const { ctx, nextStep, removedIds } = makeHarnessFixture('sess-text')
  const controller = createCotSteerController(ctx, { mode: 'auto', apiKey: 'test-key', interruptDuringText: false })

  async function* streamEnteringText() {
    yield { type: 'block-start', index: 0, blockType: 'reasoning' }
    yield { type: 'reasoning-delta', index: 0, text: '简短思考完毕。' }
    yield { type: 'block-end', index: 0, block: { type: 'reasoning', text: '简短思考完毕。' } }
    yield { type: 'block-start', index: 1, blockType: 'text' }
    yield { type: 'text-delta', index: 1, text: '第一段正文' }
    await new Promise(r => setTimeout(r, 60))
    yield { type: 'text-delta', index: 1, text: '，第二段正文' }
    yield { type: 'block-end', index: 1, block: { type: 'text', text: '第一段正文，第二段正文' } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }

  const options = Object.freeze({
    provider: 'deepseek-official',
    model: 'deepseek-flash',
    sessionId: 'sess-text',
    messages: [{ role: 'user', content: [{ type: 'text', text: 'hello' }] }],
  })

  const stream = controller.interceptStream(options, () => streamEnteringText())
  setTimeout(() => {
    const msg = { id: 'keep-in-inbox', role: 'user', content: [{ type: 'text', text: '下步再补充' }], source: { kind: 'user' } }
    nextStep.push(msg)
    controller.onInboxInserted({ agent: ctx.agents.get('sess-text'), message: msg })
  }, 20)

  const chunks = []
  for await (const chunk of stream) chunks.push(chunk)

  assert.deepEqual(removedIds, [], 'steer sent during text phase must stay in inbox for L1 next-step')
  assert.equal(nextStep.length, 1)
  const assembled = assembleChunks(chunks)
  assert.equal(assembled.blocks[1].text, '第一段正文，第二段正文')
})

await test('8. Bypasses auxiliary calls (session-title / compaction) and non-DeepSeek providers', async () => {
  const { ctx } = makeHarnessFixture('sess-bypass')
  const controller = createCotSteerController(ctx, { mode: 'auto', apiKey: 'test-key' })

  const marker = Symbol('passthrough')
  assert.equal(
    controller.interceptStream({ provider: 'deepseek-official', sessionId: 'sess-bypass', purpose: 'session-title' }, () => marker),
    marker,
  )
  assert.equal(
    controller.interceptStream({ provider: 'deepseek-official', sessionId: 'sess-bypass', purpose: 'compaction' }, () => marker),
    marker,
  )
  assert.equal(
    controller.interceptStream({ provider: 'openai', sessionId: 'sess-bypass' }, () => marker),
    marker,
  )
})

await test('9. Cordis apply() registers agent/inbox/inserted and llm/stream listeners', () => {
  const { ctx, listeners } = makeHarnessFixture('sess-cordis')
  apply(ctx, { mode: 'auto' })
  assert.equal(listeners.get('agent/inbox/inserted')?.length, 1)
  assert.equal(listeners.get('llm/stream')?.length, 1)
})

await test('10. Request builders preserve reasoning_effort, temperature, maxTokens, and system prompt', () => {
  const opts = {
    model: 'deepseek-v4-pro',
    system: 'SYS',
    reasoningEffort: 'max',
    temperature: 0.2,
    maxTokens: 1024,
    messages: [{ role: 'user', content: [{ type: 'text', text: 'Q' }] }],
    tools: [{ name: 't1', description: 'd1', parameters: { type: 'object' } }],
  }
  const pBody = buildPrefixContinuationBody(opts, 'COT')
  assert.equal(pBody.model, 'deepseek-v4-pro')
  assert.equal(pBody.reasoning_effort, 'max')
  assert.equal(pBody.max_tokens, 1024)
  assert.equal(pBody.tools, undefined)
  assert.deepEqual(pBody.messages[0], { role: 'system', content: 'SYS' })
  assert.deepEqual(pBody.messages.at(-1), { role: 'assistant', prefix: true, reasoning_content: 'COT', content: '' })

  const hBody = buildHandoffContinuationBody(opts, { assistantHandoffText: 'H', userSteerText: 'S' })
  assert.equal(hBody.tools.length, 1)
  assert.deepEqual(hBody.messages.at(-2), { role: 'assistant', content: 'H' })
  assert.deepEqual(hBody.messages.at(-1), { role: 'user', content: 'S' })
})

await test('11. DSH 0.2.x serializer preserves role:tool (top-level toolCallId) and defers developer/user updates after tool results', () => {
  const history = [
    { role: 'user', content: [{ type: 'text', text: 'check repo' }] },
    {
      role: 'assistant',
      content: [
        { type: 'reasoning', text: 'let me run two tools' },
        { type: 'tool-call', id: 'call_1', name: 'bash', arguments: '{"cmd":"ls"}' },
        { type: 'tool-call', id: 'call_2', name: 'read', arguments: '{"path":"a.ts"}' },
      ],
    },
    { role: 'developer', content: [{ type: 'text', text: 'runtime note' }, { type: 'tool-addition', toolName: 'foo' }] },
    { role: 'tool', toolCallId: 'call_1', content: [{ type: 'text', text: 'file1.ts' }] },
    { role: 'tool', toolCallId: 'call_2', content: [{ type: 'text', text: 'export const x = 1' }] },
  ]
  assert.equal(inspectToolUsage({ messages: history }).hasToolHistory, true)

  const wire = serializeMessages(history)
  assert.equal(wire[0].role, 'user')
  assert.equal(wire[1].role, 'assistant')
  assert.equal(wire[1].tool_calls.length, 2)
  assert.equal(wire[1].reasoning_content, 'let me run two tools')
  // Both role:tool replies MUST immediately follow assistant(tool_calls), BEFORE deferred developer system note!
  assert.deepEqual(wire[2], { role: 'tool', tool_call_id: 'call_1', content: 'file1.ts' })
  assert.deepEqual(wire[3], { role: 'tool', tool_call_id: 'call_2', content: 'export const x = 1' })
  assert.deepEqual(wire[4], { role: 'system', content: 'runtime note' })
})

await test('12. DSH 0.1.x mixed user message with text + tool-result emits tool BEFORE user text', () => {
  const history = [
    {
      role: 'assistant',
      content: [{ type: 'tool-call', id: 'c_old', name: 'bash', arguments: '{}' }],
    },
    {
      role: 'user',
      content: [
        { type: 'text', text: 'extra context' },
        { type: 'tool-result', toolCallId: 'c_old', content: [{ type: 'text', text: 'ok' }] },
      ],
    },
  ]
  const wire = serializeMessages(history)
  assert.equal(wire[0].role, 'assistant')
  assert.deepEqual(wire[1], { role: 'tool', tool_call_id: 'c_old', content: 'ok' })
  assert.deepEqual(wire[2], { role: 'user', content: 'extra context' })
})

await test('13. Multimodal image-only message produces placeholder and missing API key degrades gracefully without aborting', async () => {
  const wire = serializeMessages([
    { role: 'user', content: [{ type: 'image', attachment: { attachmentId: 'img-1' } }] },
  ])
  assert.deepEqual(wire, [{ role: 'user', content: '[image attachment]' }])

  // Missing API key must NOT abort the in-flight stream and must keep steer in inbox for L1.
  const { ctx, nextStep, removedIds } = makeHarnessFixture('sess-nokey')
  const controller = createCotSteerController(ctx, {
    mode: 'auto',
    apiKeyEnv: 'DSH_COT_STEER_ABSENT_KEY_SENTINEL',
    minReasoningChars: 5,
  })
  async function* normalStream() {
    yield { type: 'reasoning-delta', index: 0, text: '正在正常思考中...' }
    await new Promise(r => setTimeout(r, 35))
    yield { type: 'text-delta', index: 1, text: '完整原始回复' }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
  const stream = controller.interceptStream(
    Object.freeze({
      provider: 'deepseek-official',
      model: 'deepseek-flash',
      sessionId: 'sess-nokey',
      messages: [{ role: 'user', content: [{ type: 'text', text: 'hi' }] }],
    }),
    () => normalStream(),
  )
  setTimeout(() => {
    const msg = { id: 'keep-me', role: 'user', content: [{ type: 'text', text: '无key时退回L1' }], source: { kind: 'user' } }
    nextStep.push(msg)
    controller.onInboxInserted({ agent: ctx.agents.get('sess-nokey'), message: msg })
  }, 15)

  const chunks = []
  for await (const chunk of stream) chunks.push(chunk)
  assert.deepEqual(removedIds, [], 'steer must remain in inbox when no API key is available')
  assert.equal(nextStep.length, 1)
  const assembled = assembleChunks(chunks)
  assert.equal(assembled.blocks[1].text, '完整原始回复')
})

await test('14. Native Mode B re-enters ctx.llm.stream() with verbatim prefix, zero API key, and recursion guard across clones', async () => {
  const { ctx, removedIds } = makeHarnessFixture('sess-native-b')
  const reenteredCalls = []
  const steerEvents = []
  let waterfallCount = 0

  const controller = createCotSteerController(
    ctx,
    { mode: 'auto', apiKeyEnv: 'DSH_COT_STEER_ABSENT_KEY_SENTINEL', minReasoningChars: 5 },
    { onSteerEvent: e => steerEvents.push(e) },
  )

  // Simulate DSH LlmRuntime.stream(): runs through `llm/stream` waterfall (including
  // another plugin that shallow-clones `{ ...opts }`) before reaching the adapter!
  ctx.llm = {
    stream(opts) {
      const clonedByOtherMiddleware = { ...opts }
      waterfallCount++
      return controller.interceptStream(clonedByOtherMiddleware, () => {
        reenteredCalls.push(clonedByOtherMiddleware)
        return (async function* adapterStream() {
          yield { type: 'block-start', index: 0, blockType: 'reasoning' }
          yield { type: 'reasoning-delta', index: 0, text: '已切回 DSH 原生适配器，99.8% 缓存命中。' }
          yield { type: 'block-end', index: 0, block: { type: 'reasoning', text: '已切回 DSH 原生适配器，99.8% 缓存命中。' } }
          yield { type: 'block-start', index: 1, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 1, id: 'call_native_1', name: 'pwsh', argumentsDelta: '{"cmd":"pwd"}' }
          yield { type: 'block-end', index: 1, block: { type: 'tool-call', id: 'call_native_1', name: 'pwsh', arguments: '{"cmd":"pwd"}' } }
          yield {
            type: 'usage',
            usage: { inputTokens: 420, outputTokens: 120, cacheReadTokens: 721664, cacheWriteTokens: 0, totalTokens: 722204 },
          }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
        })()
      })
    },
  }

  async function* slowInitialStream() {
    yield { type: 'block-start', index: 0, blockType: 'reasoning' }
    yield { type: 'reasoning-delta', index: 0, text: '正在思考旧方案，准备检查远程...' }
    await new Promise(() => {})
  }

  const originalHistory = [
    { role: 'user', id: 'u1', content: [{ type: 'text', text: 'npm呢' }], source: { kind: 'user' } },
    { role: 'developer', id: 'd1', content: [{ type: 'tool-addition', toolName: 'pwsh' }], source: { kind: 'developer' } },
  ]
  const toolHistory = { tools: [{ name: 'pwsh', deferLoading: true }], updates: [{ messageId: 'd1', additions: [{ name: 'pwsh' }] }] }
  const options = Object.freeze({
    provider: 'deepseek-account',
    model: 'deepseek-flash',
    sessionId: 'sess-native-b',
    system: 'SYSTEM_PROMPT',
    tools: [{ name: 'pwsh', description: 'shell', parameters: { type: 'object' }, deferLoading: true }],
    toolHistory,
    messages: originalHistory,
  })

  const stream = controller.interceptStream(options, () => slowInitialStream())
  setTimeout(() => {
    const steerMsg = {
      id: 'msg-native-steer',
      role: 'user',
      content: [{ type: 'text', text: '以本地版本为最新' }],
      source: { kind: 'user' },
    }
    ctx.agents.get('sess-native-b').inbox.nextStep.push(steerMsg)
    controller.onInboxInserted({ agent: ctx.agents.get('sess-native-b'), message: steerMsg })
  }, 20)

  const chunks = []
  for await (const chunk of stream) chunks.push(chunk)

  assert.equal(waterfallCount, 1, 're-entry must run exactly once without infinite recursion')
  assert.equal(reenteredCalls.length, 1)
  assert.deepEqual(removedIds, ['msg-native-steer'])

  const called = reenteredCalls[0]
  assert.equal(called.provider, 'deepseek-account')
  assert.equal(called.system, 'SYSTEM_PROMPT')
  assert.equal(called.toolHistory, toolHistory, 'must preserve toolHistory verbatim for Prefix Cache')
  assert.equal(called.messages[0], originalHistory[0], 'historical message[0] must be identical reference')
  assert.equal(called.messages[1], originalHistory[1], 'historical message[1] must be identical reference')
  assert.equal(called.messages.length, originalHistory.length + 2)
  assert.equal(called.messages.at(-2).role, 'assistant')
  assert.deepEqual(called.messages.at(-2).source, { kind: 'model', provider: 'deepseek-account', model: 'deepseek-flash' })
  assert.equal(called.messages.at(-1).role, 'user')
  assert.deepEqual(called.messages.at(-1).source, { kind: 'user' })
  assert.ok(called.messages.at(-1).content[0].text.includes('以本地版本为最新'))

  const assembled = assembleChunks(chunks)
  assert.equal(assembled.blocks.length, 2)
  assert.equal(assembled.blocks[0].type, 'reasoning')
  assert.ok(assembled.blocks[0].text.includes('99.8% 缓存命中'))
  assert.equal(assembled.blocks[1].type, 'tool-call')
  assert.equal(assembled.blocks[1].id, 'call_native_1')
  assert.equal(assembled.usage.cacheReadTokens, 721664)
  assert.equal(assembled.usage.totalTokens, 722204)
  assert.deepEqual(assembled.finish, { kind: 'tool-calls' })
  assert.equal(steerEvents[0].mode, 'handoff')
  assert.equal(steerEvents[0].transport, 'dsh-llm')
})

await test('15. deepseek-account without API key in no-tools chat downgrades Mode A -> native Mode B cleanly', async () => {
  const { ctx, removedIds } = makeHarnessFixture('sess-acct-notools')
  const steerEvents = []
  let reentered = 0

  ctx.llm = {
    stream() {
      reentered++
      return (async function* () {
        yield { type: 'reasoning-delta', index: 0, text: '无 Key 账号态已无缝走原生 Mode B。' }
        yield { type: 'text-delta', index: 1, text: 'done via account' }
        yield { type: 'finish', reason: { kind: 'stop' } }
      })()
    },
  }

  const controller = createCotSteerController(
    ctx,
    { mode: 'auto', apiKeyEnv: 'DSH_COT_STEER_ABSENT_KEY_SENTINEL', minReasoningChars: 5 },
    { onSteerEvent: e => steerEvents.push(e) },
  )

  async function* slowInitialStream() {
    yield { type: 'reasoning-delta', index: 0, text: '纯对话思考中，没有挂载工具...' }
    await new Promise(() => {})
  }

  const stream = controller.interceptStream(
    Object.freeze({
      provider: 'deepseek-account',
      model: 'deepseek-flash',
      sessionId: 'sess-acct-notools',
      messages: [{ role: 'user', content: [{ type: 'text', text: '聊聊天' }] }],
    }),
    () => slowInitialStream(),
  )

  setTimeout(() => {
    const steerMsg = { id: 's-acct', role: 'user', content: [{ type: 'text', text: '简短回答' }], source: { kind: 'user' } }
    ctx.agents.get('sess-acct-notools').inbox.nextStep.push(steerMsg)
    controller.onInboxInserted({ agent: ctx.agents.get('sess-acct-notools'), message: steerMsg })
  }, 20)

  const chunks = []
  for await (const chunk of stream) chunks.push(chunk)

  assert.equal(reentered, 1)
  assert.deepEqual(removedIds, ['s-acct'])
  assert.equal(steerEvents[0].mode, 'handoff')
  assert.equal(steerEvents[0].transport, 'dsh-llm')
  const assembled = assembleChunks(chunks)
  assert.equal(assembled.blocks[1].text, 'done via account')
})

await test('16. Multi-steer inside native Mode B aborts inner signal without tripping outer turn signal', async () => {
  const { ctx, removedIds } = makeHarnessFixture('sess-native-multi')
  const outerAbort = new AbortController()
  const innerAbortedFlags = []
  const seenAssistantDrafts = []
  let callIndex = 0

  ctx.llm = {
    stream(opts) {
      callIndex++
      const idx = callIndex
      seenAssistantDrafts.push(opts.messages.at(-2).content[0].text)
      opts.signal.addEventListener('abort', () => {
        innerAbortedFlags.push(idx)
      })
      if (idx === 1) {
        return (async function* () {
          yield { type: 'reasoning-delta', index: 0, text: '第一次转向思考：先看 Rust。' }
          await new Promise(() => {})
        })()
      }
      return (async function* () {
        yield { type: 'reasoning-delta', index: 0, text: '第二次转向思考：最终选 Go。' }
        yield { type: 'text-delta', index: 1, text: 'package main' }
        yield { type: 'finish', reason: { kind: 'stop' } }
      })()
    },
  }

  const controller = createCotSteerController(ctx, { mode: 'handoff', minReasoningChars: 5, maxSteersPerStep: 3 })
  async function* slowInitialStream() {
    yield { type: 'reasoning-delta', index: 0, text: '最初思考 Python...' }
    await new Promise(() => {})
  }

  const stream = controller.interceptStream(
    Object.freeze({
      provider: 'deepseek-official',
      model: 'deepseek-flash',
      sessionId: 'sess-native-multi',
      signal: outerAbort.signal,
      tools: [{ name: 'bash', description: 'sh', parameters: { type: 'object' } }],
      messages: [{ role: 'user', content: [{ type: 'text', text: '写程序' }] }],
    }),
    () => slowInitialStream(),
  )

  const sendSteer = (id, text) => {
    const msg = { id, role: 'user', content: [{ type: 'text', text }], source: { kind: 'user' } }
    ctx.agents.get('sess-native-multi').inbox.nextStep.push(msg)
    controller.onInboxInserted({ agent: ctx.agents.get('sess-native-multi'), message: msg })
  }
  setTimeout(() => sendSteer('ms1', '改 Rust'), 20)
  setTimeout(() => sendSteer('ms2', '再改 Go'), 70)

  const chunks = []
  for await (const chunk of stream) chunks.push(chunk)

  assert.equal(outerAbort.signal.aborted, false, 'outer turn AbortSignal must never be tripped by re-interrupt')
  assert.ok(innerAbortedFlags.includes(1), 'first inner Mode B stream must be aborted on steer #2')
  assert.deepEqual(removedIds, ['ms1', 'ms2'])
  assert.ok(seenAssistantDrafts[1].includes('最初思考 Python'))
  assert.ok(seenAssistantDrafts[1].includes('第一次转向思考：先看 Rust'))
  const assembled = assembleChunks(chunks)
  assert.equal(assembled.blocks[1].text, 'package main')
})

await test('17. DSH 0.2.3 compatibility: file block placeholder, /anthropic baseURL normalization, and non-DeepSeek Mode B routing', () => {
  const wire = serializeMessages([
    { role: 'user', content: [{ type: 'file', attachment: { attachmentId: 'sha256:abc', name: 'spec.pdf', bytes: 100 } }] },
    {
      role: 'user',
      content: [
        { type: 'image', attachment: { attachmentId: 'sha256:1' } },
        { type: 'file', attachment: { attachmentId: 'sha256:2' } },
      ],
    },
  ])
  assert.deepEqual(wire, [
    { role: 'user', content: '[file attachment]' },
    { role: 'user', content: '[image attachment, file attachment]' },
  ])

  const hostCtx = {
    get(ns) {
      if (ns === 'settings') return { get: () => ({ baseURL: 'https://api.deepseek.com/anthropic' }) }
      return undefined
    },
  }
  const endpoints = resolveEndpoints(normalizeConfig({}), {}, hostCtx)
  assert.equal(endpoints.prodBaseURL, 'https://api.deepseek.com')
  assert.equal(endpoints.betaBaseURL, 'https://api.deepseek.com/beta')

  const autoCfg = normalizeConfig({ mode: 'auto', allowAllProviders: true })
  assert.equal(selectSteerMode({ provider: 'anthropic', messages: [] }, autoCfg), 'handoff')

  const built = buildHandoffGenerateOptions(
    { provider: 'anthropic', model: 'claude-sonnet', messages: [{ role: 'user', id: 'u0', content: [{ type: 'text', text: 'hi' }], source: { kind: 'user' } }] },
    { assistantHandoffText: 'draft', userSteerText: 'steer', signal: new AbortController().signal, steerCount: 1 },
  )
  assert.equal(built.messages.length, 3)
  assert.equal(built.messages[1].source.provider, 'anthropic')
})

console.log(`\nResult: ${passed} passed, ${failed} failed\n`)
if (failed > 0) process.exit(1)
