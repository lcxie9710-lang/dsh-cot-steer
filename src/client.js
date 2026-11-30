/*
 * Browser client bundle for `@ghogiel/dsh-cot-steer`.
 *
 * Uses the DSH `ClientModuleLoader` lazy-CJS factory format so the plugin
 * requires zero external bundler step and installs directly into DSH Web/Desktop.
 *
 * Registers an explicit `CoT-Steer` button inside `conversation.input.right`
 * (next to the model selector & Stop button in the composer tool row).
 * Fully compatible with DSH 0.2.x (`useSession` / `useConversation` / `useInput`,
 * `attachmentIds`, `--dsw-alias-*` design tokens) as well as DSH 0.1.x fallback.
 */
window.__ModuleLoader__.load({
  id: '@ghogiel/dsh-cot-steer',
  factory: (require) => {
    var module = { exports: {} }
    var exports = module.exports
    Object.defineProperty(exports, Symbol.toStringTag, { value: 'Module' })

    const React = require('react')
    const h = React.createElement

    const PLUGIN_ID = '@ghogiel/dsh-cot-steer'
    const STYLE_ID = '@ghogiel/dsh-cot-steer/cot-steer-button.css'

    const CSS = `
.dsh-cot-steer-btn {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  height: 28px;
  padding: 0 10px;
  border-radius: var(--dsw-radius-md, 999px);
  border: 1px solid var(--dsw-alias-border-l3, rgba(128, 128, 128, 0.28));
  background: transparent;
  color: var(--dsw-alias-label-tertiary, inherit);
  font-size: 12px;
  font-weight: 500;
  line-height: 1;
  white-space: nowrap;
  cursor: pointer;
  transition: background-color 120ms ease, border-color 120ms ease, color 120ms ease, opacity 120ms ease, transform 80ms ease;
}
.dsh-cot-steer-btn:hover:not(:disabled) {
  background: var(--dsw-alias-interactive-bg-hover, rgba(128, 128, 128, 0.14));
  color: var(--dsw-alias-label-primary, inherit);
}
.dsh-cot-steer-btn:active:not(:disabled) {
  transform: scale(0.98);
}
.dsh-cot-steer-btn:disabled {
  opacity: 0.45;
  cursor: not-allowed;
}
.dsh-cot-steer-btn[data-phase="idle"] {
  opacity: 0.55;
}
.dsh-cot-steer-btn[data-phase="thinking"],
.dsh-cot-steer-btn[data-phase="running"] {
  background: color-mix(in srgb, var(--dsw-alias-state-business-primary, #2563eb) 12%, transparent);
  border-color: color-mix(in srgb, var(--dsw-alias-state-business-primary, #2563eb) 45%, transparent);
  color: var(--dsw-alias-state-business-primary, #2563eb);
}
.dsh-cot-steer-btn[data-phase="thinking"]:not(:disabled),
.dsh-cot-steer-btn[data-phase="running"]:not(:disabled) {
  opacity: 1;
  background: color-mix(in srgb, var(--dsw-alias-state-business-primary, #2563eb) 18%, transparent);
  border-color: color-mix(in srgb, var(--dsw-alias-state-business-primary, #2563eb) 65%, transparent);
}
.dsh-cot-steer-btn[data-phase="thinking"]:hover:not(:disabled),
.dsh-cot-steer-btn[data-phase="running"]:hover:not(:disabled) {
  background: color-mix(in srgb, var(--dsw-alias-state-business-primary, #2563eb) 26%, transparent);
}
.dsh-cot-steer-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: currentColor;
  flex: none;
}
.dsh-cot-steer-btn[data-phase="thinking"] .dsh-cot-steer-dot,
.dsh-cot-steer-btn[data-phase="running"] .dsh-cot-steer-dot {
  animation: dsh-cot-steer-pulse 1.3s ease-in-out infinite;
}
@keyframes dsh-cot-steer-pulse {
  0%, 100% { opacity: 1; transform: scale(1); }
  50% { opacity: 0.3; transform: scale(0.76); }
}
`

    function ensureStyleInjected() {
      if (typeof document === 'undefined') return
      if (document.querySelector('style[data-plugin-css="' + STYLE_ID + '"]') !== null) return
      const tag = document.createElement('style')
      tag.dataset.plugin = PLUGIN_ID
      tag.dataset.pluginCss = STYLE_ID
      tag.textContent = CSS
      document.head.appendChild(tag)
    }

    /**
     * Extract in-progress assistant blocks across DSH 0.1.x and 0.2.x snapshots.
     *
     * @param {any} session
     * @param {any} [conversation]
     * @returns {readonly any[]}
     */
    function partialBlocksOf(session, conversation) {
      if (session && session.partial && Array.isArray(session.partial.blocks)) {
        return session.partial.blocks
      }
      const legacy = session && session.chat && session.chat.legacy && session.chat.legacy.partial
      if (legacy && Array.isArray(legacy.blocks)) return legacy.blocks
      if (conversation && conversation.views && typeof conversation.views.get === 'function') {
        const chatView = conversation.views.get('chat')
        if (chatView) {
          if (chatView.legacy && chatView.legacy.partial && Array.isArray(chatView.legacy.partial.blocks)) {
            return chatView.legacy.partial.blocks
          }
          if (Array.isArray(chatView.order) && chatView.order.length > 0 && chatView.nodes && typeof chatView.nodes.get === 'function') {
            const tail = chatView.nodes.get(chatView.order[chatView.order.length - 1])
            if (tail && Array.isArray(tail.blocks)) return tail.blocks
          }
        }
      }
      return []
    }

    /**
     * Classify the live stream phase from `session` + `conversation` snapshots.
     *
     * @param {any} session
     * @param {any} [conversation]
     * @returns {'idle' | 'thinking' | 'text' | 'tool' | 'running'}
     */
    function detectStreamPhase(session, conversation) {
      if (!session || !session.running) return 'idle'
      const runningCalls = Array.isArray(session.runningCalls)
        ? session.runningCalls
        : (session.chat && session.chat.legacy && Array.isArray(session.chat.legacy.runningCalls)
          ? session.chat.legacy.runningCalls
          : [])
      if (runningCalls.length > 0) return 'tool'

      const blocks = partialBlocksOf(session, conversation)
      if (blocks.length === 0) return 'running'
      let hasReasoning = false
      let hasText = false
      let hasToolCall = false
      for (let i = 0; i < blocks.length; i++) {
        const b = blocks[i]
        const k = b && (b.kind || b.type)
        if (k === 'reasoning') hasReasoning = true
        else if (k === 'text') hasText = true
        else if (k === 'tool-call') hasToolCall = true
      }
      if (hasToolCall) return 'tool'
      if (hasText) return 'text'
      if (hasReasoning) return 'thinking'
      return 'running'
    }

    /**
     * Explicit `CoT-Steer` button rendered inside `conversation.input.right`.
     */
    function CotSteerButton(props) {
      const hookSession = typeof props.useSession === 'function'
        ? props.useSession((s) => s)
        : undefined
      const hookConversation = typeof props.useConversation === 'function'
        ? props.useConversation((s) => s)
        : undefined
      const hookInput = typeof props.useInput === 'function'
        ? props.useInput((s) => s)
        : undefined

      const session = hookSession !== undefined ? hookSession : props.session
      const input = hookInput !== undefined ? hookInput : props.input
      const submitSteer = props.submitSteer

      if (!session || session.removed) return null
      if (session.subagent != null && (!session.subagent.address || session.subagent.address.mode !== 'continuable')) {
        return null
      }

      const running = Boolean(session.running)
      const draft = (input && typeof input.draft === 'string') ? input.draft : ''
      // DSH 0.2.x uses `attachmentIds`; DSH 0.1.x used `imageIds`.
      const attachmentIds = (input && Array.isArray(input.attachmentIds))
        ? input.attachmentIds
        : ((input && Array.isArray(input.imageIds)) ? input.imageIds : [])
      const empty = draft.trim() === '' && attachmentIds.length === 0
      const busy = input && (input.phase === 'adjudicating' || input.phase === 'submitting')
      const disabled = !running || empty || busy || typeof submitSteer !== 'function'

      const phase = detectStreamPhase(session, hookConversation)
      const isThinkingLike = phase === 'thinking' || phase === 'running'
      const label = (phase === 'idle' || isThinkingLike) ? 'CoT-Steer' : 'Steer'
      const title = !running
        ? 'CoT-Steer 已挂载：模型思考或运行中输入内容后点此按钮，可在思考中途实时打断并原位续思'
        : disabled
          ? (isThinkingLike
            ? '运行/思考中：输入引导内容后点击 CoT-Steer，立即打断思考并原位续思'
            : '运行中：输入引导内容后点击即可发送运行期引导（Steer）')
          : (phase === 'thinking'
            ? '思考中：立即打断思考流并原位注入引导续思（不取消整轮）'
            : phase === 'text'
              ? '正在输出正文：不撤回已输出正文，本步完成后立即注入下一步引导'
              : phase === 'tool'
                ? '工具执行中：当前工具完成后立即在下一步注入引导'
                : '发送运行期引导（思考中将实时中断并原位续思；正文阶段将注入下一步）')

      return h(
        'button',
        {
          type: 'button',
          className: 'dsh-cot-steer-btn',
          'data-cot-steer-button': '',
          'data-phase': phase,
          disabled,
          title,
          'aria-label': label,
          onMouseDown: (e) => {
            if (e && typeof e.preventDefault === 'function') e.preventDefault()
          },
          onClick: () => {
            if (!disabled) submitSteer()
          },
        },
        h('span', { className: 'dsh-cot-steer-dot', 'aria-hidden': true }),
        h('span', null, label),
      )
    }

    exports.name = 'cot-steer-ui'
    exports.inject = ['slots', 'conversation', 'sessions']
    exports.detectStreamPhase = detectStreamPhase
    exports.CotSteerButton = CotSteerButton

    exports.apply = function apply(ctx) {
      ensureStyleInjected()

      ctx.slots.inject('conversation.input.right', () => ctx.slots.register({
        name: 'conversation.input.right',
        id: 'cot-steer-button',
        order: 10,
        inject: (sessionId) => {
          const actx = ctx.sessions.scope(sessionId)
          if (actx === undefined) {
            return { submitSteer: undefined }
          }
          const conversation = actx.get('conversation')
          if (conversation === undefined) {
            return { submitSteer: undefined }
          }
          return {
            submitSteer: () => {
              conversation.input.for(actx).submit('steer', 'click')
            },
          }
        },
      }, CotSteerButton))
    }

    return module.exports
  },
})
