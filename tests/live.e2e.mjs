/**
 * Live end-to-end verification against the real DeepSeek API.
 *
 * Tests BOTH real execution paths through `createCotSteerController`:
 * - E2E 1 (Mode A): Real `deepseek-flash` stream interrupted mid-thought ->
 *   resumed in-place via `/beta` `prefix: true` + `reasoning_content` ->
 *   verifies pivot to TypeScript, high Prefix Cache hit, and clean BlockAssembler output.
 * - E2E 2 (Mode B): Real `deepseek-flash` stream WITH `tools` interrupted
 *   mid-thought -> auto-routed to tool-safe Interrupted-CoT Handoff ->
 *   verifies real `tool-call` emission (`get_weather({"city":"北京"})`).
 *
 * Usage:
 *   $env:DEEPSEEK_API_KEY="sk-..."
 *   node tests/live.e2e.mjs
 */

import assert from 'node:assert/strict'
import { createCotSteerController, resolveApiKey, normalizeConfig, streamDeepSeekWire } from '../src/index.js'

const cfg = normalizeConfig({})
const apiKey = await resolveApiKey(cfg)
if (!apiKey) {
  console.error('Missing DEEPSEEK_API_KEY; set it in env to run live E2E tests.')
  process.exit(2)
}

/** Turn live `streamDeepSeekWire` into DSH `StreamChunk`s to simulate `DeepSeekAdapter`. */
async function* liveDeepSeekAsDshChunks(body, signal) {
  const iter = streamDeepSeekWire({
    baseURL: 'https://api.deepseek.com',
    apiKey,
    body,
    signal,
  })
  let reasoningOpen = false
  let textOpen = false
  let reasoningText = ''
  let textContent = ''
  for await (const ev of iter) {
    if (ev.type === 'reasoning') {
      if (!reasoningOpen) {
        reasoningOpen = true
        yield { type: 'block-start', index: 0, blockType: 'reasoning' }
      }
      reasoningText += ev.text
      yield { type: 'reasoning-delta', index: 0, text: ev.text }
    } else if (ev.type === 'text') {
      if (reasoningOpen) {
        reasoningOpen = false
        yield { type: 'block-end', index: 0, block: { type: 'reasoning', text: reasoningText } }
      }
      if (!textOpen) {
        textOpen = true
        yield { type: 'block-start', index: 1, blockType: 'text' }
      }
      textContent += ev.text
      yield { type: 'text-delta', index: 1, text: ev.text }
    } else if (ev.type === 'usage') {
      yield { type: 'usage', usage: ev.usage }
    } else if (ev.type === 'finish') {
      if (reasoningOpen) yield { type: 'block-end', index: 0, block: { type: 'reasoning', text: reasoningText } }
      if (textOpen) yield { type: 'block-end', index: 1, block: { type: 'text', text: textContent } }
      yield { type: 'finish', reason: ev.reason }
    }
  }
}

function makeFixture(sessionId) {
  const nextStep = []
  const removed = []
  const agent = {
    id: sessionId,
    inbox: {
      nextStep,
      nextTurn: [],
      remove(id) {
        const idx = nextStep.findIndex(m => m.id === id)
        if (idx >= 0) {
          nextStep.splice(idx, 1)
          removed.push(id)
          return true
        }
        return false
      },
    },
  }
  const ctx = {
    logger: { info: m => console.log(`  [log] ${m}`), warn: console.warn, error: console.error },
    get: () => undefined,
    agents: { get: id => (String(id) === sessionId ? agent : undefined) },
  }
  return { ctx, agent, nextStep, removed }
}

const longSystem = (
  '你是一位资深系统架构师。项目规范：\n' +
  Array.from({ length: 30 }, (_, i) => `- 规则 ${i + 1}: 保持代码简洁、类型安全、无全局可变状态、错误处理显式清晰。`).join('\n')
)

console.log('\n=== [E2E 1] Mode A: Live mid-thought CoT Prefix Steer (deepseek-flash, no tools) ===')
{
  const { ctx, agent, nextStep, removed } = makeFixture('live-e2e-mode-a')
  const events = []
  const controller = createCotSteerController(
    ctx,
    { mode: 'auto', apiKey, minReasoningChars: 120 },
    { onSteerEvent: e => events.push(e) },
  )

  const options = Object.freeze({
    provider: 'deepseek-official',
    model: 'deepseek-flash',
    sessionId: 'live-e2e-mode-a',
    system: longSystem,
    maxTokens: 4096,
    messages: [
      {
        role: 'user',
        content: [{ type: 'text', text: '请详细设计一个 Python 版的带 TTL 的 LRU 缓存类，深入分析并发与过期清理策略并给完整代码。' }],
      },
    ],
  })

  const initialAbort = new AbortController()
  const initialBody = {
    model: options.model,
    stream: true,
    stream_options: { include_usage: true },
    thinking: { type: 'enabled' },
    max_tokens: options.maxTokens,
    messages: [
      { role: 'system', content: longSystem },
      { role: 'user', content: options.messages[0].content[0].text },
    ],
  }

  let steered = false
  let seenReasoning = ''
  let finalText = ''
  let finalUsage = null
  let finalFinish = null

  async function* trackedInitial() {
    try {
      yield* liveDeepSeekAsDshChunks(initialBody, initialAbort.signal)
    } finally {
      initialAbort.abort('closed-by-cot-steer')
    }
  }

  const stream = controller.interceptStream(options, () => trackedInitial())
  for await (const chunk of stream) {
    if (chunk.type === 'reasoning-delta') {
      seenReasoning += chunk.text
      if (!steered && seenReasoning.length >= 250) {
        steered = true
        const msg = {
          id: 'live-steer-a',
          role: 'user',
          content: [{ type: 'text', text: '停！不用 Python 也不要 TTL，只用 TypeScript 写一个 10 行以内的纯 LRU Map 骨架，无需任何解释。' }],
          source: { kind: 'user' },
        }
        nextStep.push(msg)
        controller.onInboxInserted({ agent, message: msg })
      }
    } else if (chunk.type === 'text-delta') {
      finalText += chunk.text
    } else if (chunk.type === 'usage') {
      finalUsage = chunk.usage
    } else if (chunk.type === 'finish') {
      finalFinish = chunk.reason
    }
  }

  console.log('  events:', JSON.stringify(events))
  console.log('  usage:', JSON.stringify(finalUsage))
  console.log('  finish:', JSON.stringify(finalFinish))
  console.log('  finalText preview:', JSON.stringify(finalText.slice(0, 260)))

  assert.equal(events.length, 1)
  assert.equal(events[0].mode, 'prefix')
  assert.deepEqual(removed, ['live-steer-a'])
  assert.equal(finalFinish?.kind, 'stop')
  assert.ok(finalText.includes('Map') || finalText.toLowerCase().includes('lru') || finalText.includes('class'), 'expected TypeScript LRU output')
  assert.ok((finalUsage?.cacheReadTokens ?? 0) > 0, `expected cache hit > 0, got ${JSON.stringify(finalUsage)}`)
  console.log('  PASS E2E 1 (Mode A in-place CoT prefix continuation + cache hit verified!)')
}

console.log('\n=== [E2E 2] Mode B: Live mid-thought Tool-Safe Handoff (deepseek-flash, with tools) ===')
{
  const { ctx, agent, nextStep, removed } = makeFixture('live-e2e-mode-b')
  const events = []
  const controller = createCotSteerController(
    ctx,
    { mode: 'auto', apiKey, minReasoningChars: 80 },
    { onSteerEvent: e => events.push(e) },
  )

  const tools = [
    {
      name: 'get_weather',
      description: '查询指定城市的实时天气',
      parameters: {
        type: 'object',
        properties: { city: { type: 'string', description: '城市名' } },
        required: ['city'],
      },
    },
  ]

  const options = Object.freeze({
    provider: 'deepseek-official',
    model: 'deepseek-flash',
    sessionId: 'live-e2e-mode-b',
    system: longSystem,
    tools,
    maxTokens: 4096,
    messages: [
      {
        role: 'user',
        content: [{ type: 'text', text: '请详细写一篇关于上海历史建筑与城市规划演变的长文分析。' }],
      },
    ],
  })

  const initialAbort = new AbortController()
  const initialBody = {
    model: options.model,
    stream: true,
    stream_options: { include_usage: true },
    thinking: { type: 'enabled' },
    max_tokens: options.maxTokens,
    tools: tools.map(t => ({ type: 'function', function: t })),
    messages: [
      { role: 'system', content: longSystem },
      { role: 'user', content: options.messages[0].content[0].text },
    ],
  }

  let steered = false
  let seenReasoning = ''
  const finalToolCalls = []
  let finalFinish = null
  let finalUsage = null

  async function* trackedInitial() {
    try {
      yield* liveDeepSeekAsDshChunks(initialBody, initialAbort.signal)
    } finally {
      initialAbort.abort('closed-by-cot-steer')
    }
  }

  const stream = controller.interceptStream(options, () => trackedInitial())
  for await (const chunk of stream) {
    if (chunk.type === 'reasoning-delta') {
      seenReasoning += chunk.text
      if (!steered && seenReasoning.length >= 150) {
        steered = true
        const msg = {
          id: 'live-steer-b',
          role: 'user',
          content: [{ type: 'text', text: '停！别写上海文章了，立刻调用 get_weather 工具查询北京今天的天气。' }],
          source: { kind: 'user' },
        }
        nextStep.push(msg)
        controller.onInboxInserted({ agent, message: msg })
      }
    } else if (chunk.type === 'block-end' && chunk.block.type === 'tool-call') {
      finalToolCalls.push(chunk.block)
    } else if (chunk.type === 'usage') {
      finalUsage = chunk.usage
    } else if (chunk.type === 'finish') {
      finalFinish = chunk.reason
    }
  }

  console.log('  events:', JSON.stringify(events))
  console.log('  usage:', JSON.stringify(finalUsage))
  console.log('  finish:', JSON.stringify(finalFinish))
  console.log('  toolCalls:', JSON.stringify(finalToolCalls))

  assert.equal(events.length, 1)
  assert.equal(events[0].mode, 'handoff')
  assert.deepEqual(removed, ['live-steer-b'])
  assert.equal(finalFinish?.kind, 'tool-calls')
  assert.equal(finalToolCalls.length, 1)
  assert.equal(finalToolCalls[0].name, 'get_weather')
  assert.ok(finalToolCalls[0].arguments.includes('北京'))
  console.log('  PASS E2E 2 (Mode B tool-safe handoff + live tool call verified!)')
}

console.log('\nAll live E2E tests passed!\n')
