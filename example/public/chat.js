import { createConsumer } from '/actioncable.js'
import { applyFrame } from './window.js'

const cable = createConsumer('/cable')
const status = document.querySelector('#status')
const list = document.querySelector('ol')
const guest = document.querySelector('#guest').textContent
const form = document.querySelector('form')
const input = form.querySelector('input')
const send = form.querySelector('button')
const error = form.querySelector('[role=alert]')
let state, subscription, retry
let attempts = 0
let sending = false

function render(label) {
  status.textContent = label
  status.classList.toggle('live', !!state)
  send.disabled = !state || sending
  document.querySelector('#empty').hidden = state?.rows.length !== 0
  const rows = state ? state.rows.toReversed() : []
  list.replaceChildren(...rows.map(([, author, body]) => {
    const item = document.createElement('li')
    item.classList.toggle('mine', author === guest)
    const name = document.createElement('strong')
    name.textContent = author
    const text = document.createElement('p')
    text.textContent = body
    item.append(name, text)
    return item
  }))
  list.parentElement.scrollTop = list.scrollHeight
}

function stop(label = 'Unavailable — reload to join') {
  clearTimeout(retry)
  subscription?.unsubscribe()
  subscription = state = null
  cable.disconnect()
  render(label)
}

function join() {
  subscription = cable.subscriptions.create({ channel: 'MessagesChannel', nonce: crypto.randomUUID() }, {
    received(frame) {
      if (this !== subscription) return
      if (frame?.stream !== 'default') return stop()
      if (frame?.type === 'error') return stop()
      try {
        state = applyFrame(state, frame)
      } catch {
        if (attempts >= 2) return stop()
        this.unsubscribe()
        subscription = state = null
        render('Reconnecting')
        retry = setTimeout(join, [250, 1000][attempts++])
        return
      }
      attempts = 0
      render('Live')
    },
    disconnected({ willAttemptReconnect }) {
      if (this !== subscription) return
      if (!willAttemptReconnect) return stop()
      state = null
      render('Reconnecting')
    },
    rejected() { if (this === subscription) stop() }
  })
}

form.addEventListener('submit', async event => {
  event.preventDefault()
  if (!state || sending || !input.value.trim()) return
  const body = input.value
  sending = send.disabled = true
  error.textContent = ''
  try {
    const response = await fetch('/messages', {
      method: 'POST', body: new URLSearchParams({ body }),
      headers: { 'X-CSRF-Token': document.querySelector('meta[name=csrf-token]').content }
    })
    if (!response.ok) throw new Error()
    if (input.value === body) input.value = ''
    input.focus()
  } catch {
    error.textContent = 'Send not confirmed. Check the chat before retrying.'
  } finally {
    sending = false
    send.disabled = !state
  }
})

window.addEventListener('offline', () => {
  if (subscription || state || status.textContent === 'Reconnecting') stop('Reconnecting')
})
window.addEventListener('online', () => {
  if (!subscription && status.textContent === 'Reconnecting') {
    clearTimeout(retry)
    join()
  }
})
join()
