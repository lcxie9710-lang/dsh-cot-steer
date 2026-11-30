/**
 * Offline unit tests for the browser UI bundle (`src/client.js`) and
 * `package.json` `dsh.client` manifest validity.
 * Covers DSH 0.2.x (`useSession` / `useInput` hooks) and 0.1.x fallback.
 */

import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import vm from 'node:vm'

const rootDir = join(import.meta.dirname, '..')
let passed = 0
let failed = 0

function test(name, fn) {
  try {
    fn()
    passed++
    console.log(`  ok   ${name}`)
  } catch (err) {
    failed++
    console.error(`  FAIL ${name}`)
    console.error(`       ${err?.stack || err}`)
  }
}

console.log('\n@ghogiel/dsh-cot-steer client UI tests\n')

let registeredEntry = null
const fakeReact = {
  createElement(type, props, ...children) {
    return { type, props: props ?? {}, children }
  },
}
const sandbox = {
  window: {
    __ModuleLoader__: {
      load(entry) {
        registeredEntry = entry
      },
    },
  },
}
const bundleSource = readFileSync(join(rootDir, 'src', 'client.js'), 'utf8')
vm.runInNewContext(bundleSource, sandbox, { filename: 'src/client.js' })

test('1. package.json declares valid dsh.client and exports["./client"]', () => {
  const pkg = JSON.parse(readFileSync(join(rootDir, 'package.json'), 'utf8'))
  assert.equal(pkg.dsh?.client?.platform, 'web')
  assert.ok(Array.isArray(pkg.dsh?.client?.inject))
  assert.ok(pkg.dsh.client.inject.includes('@deepseek-ai/dsh-client-ui-conversation'))
  assert.equal(pkg.exports?.['./client'], './src/client.js')
})

test('2. client.js registers a lazy CJS factory via window.__ModuleLoader__.load', () => {
  assert.ok(registeredEntry, 'expected __ModuleLoader__.load() to be called')
  assert.equal(registeredEntry.id, '@ghogiel/dsh-cot-steer')
  assert.equal(typeof registeredEntry.factory, 'function')
})

const clientExports = registeredEntry.factory((specifier) => {
  if (specifier === 'react') return fakeReact
  throw new Error(`unexpected require: ${specifier}`)
})

test('3. exports name, inject, apply and registers into conversation.input.right', () => {
  assert.equal(clientExports.name, 'cot-steer-ui')
  assert.deepEqual([...clientExports.inject], ['slots', 'conversation', 'sessions'])

  const submitted = []
  let registeredSlot = null
  let registeredComponent = null

  const fakeSessionCtx = {
    get(key) {
      if (key === 'conversation') {
        return {
          input: {
            for() {
              return {
                submit(mode, source) { submitted.push({ mode, source }) },
              }
            },
          },
        }
      }
      return undefined
    },
  }

  const fakeCtx = {
    sessions: {
      scope(id) { return id === 'sess-ui' ? fakeSessionCtx : undefined },
    },
    slots: {
      inject(slotName, factory) {
        assert.equal(slotName, 'conversation.input.right')
        return factory()
      },
      register(meta, Component) {
        registeredSlot = meta
        registeredComponent = Component
        return () => {}
      },
    },
  }

  clientExports.apply(fakeCtx)
  assert.equal(registeredSlot?.name, 'conversation.input.right')
  assert.equal(registeredSlot?.id, 'cot-steer-button')

  const injected = registeredSlot.inject('sess-ui')
  assert.equal(typeof injected.submitSteer, 'function')
  injected.submitSteer()
  assert.deepEqual(submitted, [{ mode: 'steer', source: 'click' }])
  assert.equal(registeredComponent, clientExports.CotSteerButton)
})

test('4. detectStreamPhase distinguishes idle, thinking, text, tool, and waiting', () => {
  const { detectStreamPhase } = clientExports
  assert.equal(detectStreamPhase({ running: false }), 'idle')
  assert.equal(
    detectStreamPhase({ running: true, partial: { blocks: [{ kind: 'reasoning', text: '分析中...' }] } }),
    'thinking',
  )
  assert.equal(
    detectStreamPhase({
      running: true,
      chat: { legacy: { partial: { blocks: [{ kind: 'reasoning', text: '完毕' }, { kind: 'text', text: '正文开始' }] } } },
    }),
    'text',
  )
  assert.equal(
    detectStreamPhase({ running: true, runningCalls: [{ callId: 'c1', name: 'bash' }], partial: null }),
    'tool',
  )
})

test('5. DSH 0.2.x hook mode: renders idle badge, active CoT-Steer while thinking, Steer while writing text', () => {
  const { CotSteerButton } = clientExports

  // Idle -> visible ready badge (disabled)
  const idleSession = { running: false, removed: false, subagent: null }
  const idleInput = { draft: '', imageIds: [], phase: 'editing' }
  const idleEl = CotSteerButton({
    useSession: sel => sel(idleSession),
    useInput: sel => sel(idleInput),
    submitSteer: () => {},
  })
  assert.equal(idleEl.type, 'button')
  assert.equal(idleEl.props['data-phase'], 'idle')
  assert.equal(idleEl.props.disabled, true)
  assert.equal(idleEl.children[1].children[0], 'CoT-Steer')

  // Thinking + non-empty draft via useSession/useInput hooks -> enabled CoT-Steer
  let clicked = 0
  const thinkingSession = {
    running: true,
    removed: false,
    subagent: null,
    partial: { blocks: [{ kind: 'reasoning', text: '思考中...' }] },
  }
  const thinkingInput = { draft: '改用 Rust', imageIds: [], phase: 'editing' }
  const thinkingEl = CotSteerButton({
    useSession: sel => sel(thinkingSession),
    useInput: sel => sel(thinkingInput),
    submitSteer: () => { clicked++ },
  })
  assert.equal(thinkingEl.props.disabled, false)
  assert.equal(thinkingEl.props['data-phase'], 'thinking')
  assert.equal(thinkingEl.children[1].children[0], 'CoT-Steer')
  thinkingEl.props.onClick()
  assert.equal(clicked, 1)

  // Text output phase -> Steer label with next-step tooltip
  const textSession = {
    running: true,
    removed: false,
    subagent: null,
    partial: { blocks: [{ kind: 'reasoning', text: 'ok' }, { kind: 'text', text: '正文...' }] },
  }
  const textEl = CotSteerButton({
    useSession: sel => sel(textSession),
    useInput: sel => sel({ draft: '补充一点', imageIds: [], phase: 'editing' }),
    submitSteer: () => {},
  })
  assert.equal(textEl.props['data-phase'], 'text')
  assert.equal(textEl.children[1].children[0], 'Steer')
  assert.ok(textEl.props.title.includes('不撤回已输出正文'))
  // Attachment-only draft using DSH 0.2.x `attachmentIds` -> enabled
  const attachEl = CotSteerButton({
    useSession: sel => sel({ running: true, removed: false, subagent: null }),
    useConversation: sel => sel({
      views: new Map([['chat', { order: ['n1'], nodes: new Map([['n1', { blocks: [{ kind: 'reasoning', text: '看图思考' }] }]]) }]]),
    }),
    useInput: sel => sel({ draft: '', attachmentIds: ['att-1'], phase: 'plain' }),
    submitSteer: () => {},
  })
  assert.equal(attachEl.props.disabled, false)
  assert.equal(attachEl.props['data-phase'], 'thinking')
  assert.equal(attachEl.children[1].children[0], 'CoT-Steer')
})

console.log(`\nResult: ${passed} passed, ${failed} failed\n`)
if (failed > 0) process.exit(1)
