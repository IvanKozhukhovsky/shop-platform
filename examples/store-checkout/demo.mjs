// Loopback-only stand-in for the public Gateway. No Stripe, JWT or real payments.
import { createServer } from 'node:http'
import { randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'
import { store } from './config.mjs'

const { application_id, shop_id } = store
const base = '/api/v2/applications/' + application_id + '/shops/' + shop_id
const prefix = base + '/orders'
const instruments = base + '/payments/instruments/'
const quote = {
  application_id, shop_id, amount_minor: 1980, currency: 'SGD',
  methods: [
    { method_id: 'card', capture_mode: 'manual', instrument_required: true },
    { method_id: 'qr', capture_mode: 'automatic', instrument_required: false },
  ],
}
const files = new Map([['/', 'text/html'], ['/style.css', 'text/css'],
  ...['app', 'checkout', 'config', 'stripe', 'qr', 'vendor/qrcode'].map(name => ['/' + name + '.mjs', 'text/javascript'])])
const orders = new Map()
const keys = new Map()
const setups = new Map()
const cards = new Map()

// In-memory, single-buyer provider simulator. No personal or card data.
function instrument(path, input, key, send) {
  const fields = (...names) => Object.keys(input).length === names.length && names.every(n => Object.hasOwn(input, n))
  if (path === instruments + 'list' && fields()) return send(200, { instruments: [...cards.values()] })
  if (path === instruments + 'setup' && fields('currency', 'consent') && key &&
    input.consent === true && input.currency === quote.currency) {
    let entry = [...setups.values()].find(s => s.key === key)
    if (entry?.savedID) return send(409)
    if (!entry) {
      const setup_id = randomUUID()
      entry = { key, data: { setup_id, client_secret: 'demo_' + randomUUID(), expires_at: new Date(Date.now() + 300000).toISOString() } }
      setups.set(setup_id, entry)
    }
    return send(200, entry.data)
  }
  if (path === '/demo/confirm-card' && fields('client_secret')) {
    const entry = [...setups.values()].find(s => s.data.client_secret === input.client_secret)
    if (!entry || Date.parse(entry.data.expires_at) <= Date.now()) return send(409)
    entry.confirmed = true
    return send(204)
  }
  if (path === instruments + 'confirm' && fields('setup_id')) {
    const entry = setups.get(input.setup_id)
    if (!entry) return send(404)
    if (!entry.confirmed || Date.parse(entry.data.expires_at) <= Date.now()) return send(409)
    if (!entry.savedID) {
      entry.savedID = randomUUID()
      cards.set(entry.savedID, { saved_instrument_id: entry.savedID, brand: 'visa', last4: '4242', exp_month: 12, exp_year: 2040 })
    }
    return cards.has(entry.savedID) ? send(200, cards.get(entry.savedID)) : send(404)
  }
  if (path === instruments + 'detach' && fields('saved_instrument_id')) return send(cards.delete(input.saved_instrument_id) ? 204 : 404)
  return send(400)
}

function current(id) {
  const order = orders.get(id)
  if (order?.status !== 'pending') return order
  if (Date.parse(order.reservation_expires_at) <= Date.now()) {
    Object.assign(order, { status: 'cancelled', can_retry: false })
    delete order.next_action
  } else if (order.next_action && Date.parse(order.next_action.expires_at) <= Date.now()) {
    Object.assign(order, { payment_status: 'voided', can_retry: true })
    delete order.next_action
  }
  return order
}

function pay(order, method, initial) {
  Object.assign(order, {
    method_id: method.method_id, capture_mode: method.capture_mode, latest_payment_id: randomUUID(),
    payment_status: 'processing', can_retry: false,
  })
  if (method.method_id === 'qr') {
    order.payment_status = 'requires_action'
    order.next_action = {
      type: 'qr',
      payload: ['SIMQR', 1, order.latest_payment_id, order.currency, order.total_cents].join(':'),
      expires_at: new Date(Math.min(Date.now() + 60000, Date.parse(order.reservation_expires_at))).toISOString(),
    }
    return
  }
  if (initial && process.env.DEMO_DECLINE_CARD === '1') {
    return Object.assign(order, { payment_status: 'failed', can_retry: true })
  }
  setTimeout(() => {
    if (current(order.id).status === 'pending') Object.assign(order, { status: 'confirmed', payment_status: 'captured' })
  }, 1800)
}

// Only the local stand-in accepts a simulated scan. Never forward it to a PSP.
function scan({ order_id, payment_id, result }) {
  const order = current(order_id)
  if (!order) return 404
  if (order.latest_payment_id !== payment_id || order.next_action?.type !== 'qr') return 409
  if (result === 'pay') Object.assign(order, { status: 'confirmed', payment_status: 'captured' })
  else if (result === 'decline') Object.assign(order, { payment_status: 'failed', can_retry: true })
  else return 400
  delete order.next_action
  return 204
}

export const demo = createServer(async (req, res) => {
  const path = new URL(req.url, 'http://127.0.0.1').pathname
  res.setHeader('Cache-Control', 'no-store')
  if (store.gateway === null) res.setHeader('Content-Security-Policy', "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
  function send(status, data) {
    res.writeHead(status, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify(data))
  }
  try {
    if (req.method === 'GET' && files.has(path)) {
      const file = path === '/' ? '/index.html' : path
      const data = await readFile(new URL('.' + file, import.meta.url))
      res.writeHead(200, { 'Content-Type': files.get(path) + '; charset=utf-8' })
      return res.end(data)
    }
    if (store.gateway !== null || req.headers.authorization !== 'Bearer local-demo') return send(401)
    if (req.method === 'GET' && path.startsWith(prefix + '/')) {
      const order = current(path.slice(prefix.length + 1))
      return order ? send(200, order) : send(404)
    }
    if (req.method !== 'POST') return send(404)
    let raw = ''
    for await (const chunk of req) {
      raw += chunk
      if (raw.length > 8192) return send(413)
    }
    const input = JSON.parse(raw)
    if (path === '/demo/scan') return send(scan(input))
    if (path === '/demo/confirm-card' || path.startsWith(instruments)) return instrument(path, input, req.headers['idempotency-key'], send)
    if (path === prefix + '/payment-methods') {
      if (input.order_id && !current(input.order_id)?.can_retry) return send(409)
      return send(200, quote)
    }
    const initial = path === prefix
    const retry = path.startsWith(prefix + '/') && path.endsWith('/payment-attempts')
    if (!initial && !retry) return send(404)
    const method = quote.methods.find(m => m.method_id === input.method_id)
    const key = req.headers['idempotency-key']
    const saved = input.saved_instrument_id
    if (!method || !key || (initial && (input.expected_amount_minor !== quote.amount_minor || input.currency !== quote.currency)) ||
        (saved !== undefined && method.method_id !== 'card') || 'owner_id' in input ||
        input.instrument_token !== (method.instrument_required && saved === undefined ? 'pm_demo' : undefined)) return send(400)
    const previous = keys.get(key)
    if (previous) {
      if (previous.path !== path || previous.method !== method.method_id || previous.saved !== saved) return send(409)
      return send(initial ? 201 : 200, current(previous.id))
    }
    if (saved !== undefined && !cards.has(saved)) return send(400)
    const order = initial ? {
      application_id, shop_id, id: randomUUID(), status: 'pending', currency: quote.currency, total_cents: quote.amount_minor,
      reservation_expires_at: new Date(Date.now() + 300000).toISOString(),
    } : current(path.slice(prefix.length + 1, -'/payment-attempts'.length))
    if (!order) return send(404)
    if (retry && !order.can_retry) return send(409)
    orders.set(order.id, order)
    keys.set(key, { id: order.id, method: method.method_id, path, saved })
    pay(order, method, initial)
    send(initial ? 201 : 200, order)
  } catch {
    send(400)
  }
})

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  demo.listen(4173, '127.0.0.1', () => console.log('Откройте http://127.0.0.1:4173/'))
}
