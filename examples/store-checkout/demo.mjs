// Loopback-only stand-in for the public Gateway. No Stripe, JWT or real payments.
import { createServer } from 'node:http'
import { randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { store } from './config.mjs'

const { application_id, shop_id } = store
const prefix = '/api/v2/applications/' + application_id + '/shops/' + shop_id + '/orders'
const quote = {
  application_id, shop_id, amount_minor: 1980, currency: 'SGD',
  methods: [
    { method_id: 'card', capture_mode: 'manual', instrument_required: true },
    { method_id: 'qr', capture_mode: 'automatic', instrument_required: false },
  ],
}
const files = new Map([['/', 'text/html'], ['/style.css', 'text/css'],
  ...['app', 'checkout', 'config'].map(name => ['/' + name + '.mjs', 'text/javascript'])])
const orders = new Map()
const keys = new Map()

function current(id) {
  const order = orders.get(id)
  if (order?.status === 'pending' && Date.parse(order.reservation_expires_at) <= Date.now()) {
    Object.assign(order, { status: 'cancelled', can_retry: false })
  }
  return order
}

function pay(order, method, initial) {
  Object.assign(order, {
    method_id: method.method_id, capture_mode: method.capture_mode, latest_payment_id: randomUUID(),
    payment_status: 'processing', can_retry: false,
  })
  const complete = () => Object.assign(order, { status: 'confirmed', payment_status: 'captured' })
  if (method.method_id === 'qr') return complete()
  if (initial && process.env.DEMO_DECLINE_CARD === '1') {
    return Object.assign(order, { payment_status: 'failed', can_retry: true })
  }
  setTimeout(complete, 1800)
}

createServer(async (req, res) => {
  const path = new URL(req.url, 'http://127.0.0.1').pathname
  res.setHeader('Cache-Control', 'no-store')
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
    if (path === prefix + '/payment-methods') {
      if (input.order_id && !current(input.order_id)?.can_retry) return send(409)
      return send(200, quote)
    }
    const initial = path === prefix
    const retry = path.startsWith(prefix + '/') && path.endsWith('/payment-attempts')
    if (!initial && !retry) return send(404)
    const method = quote.methods.find(m => m.method_id === input.method_id)
    const key = req.headers['idempotency-key']
    if (!method || !key || (initial && (input.expected_amount_minor !== quote.amount_minor || input.currency !== quote.currency)) ||
        input.instrument_token !== (method.instrument_required ? 'pm_demo' : undefined)) return send(400)
    const previous = keys.get(key)
    if (previous) {
      if (previous.path !== path || previous.method !== method.method_id) return send(409)
      return send(initial ? 201 : 200, current(previous.id))
    }
    const order = initial ? {
      application_id, shop_id, id: randomUUID(), status: 'pending', currency: quote.currency, total_cents: quote.amount_minor,
      reservation_expires_at: new Date(Date.now() + 300000).toISOString(),
    } : current(path.slice(prefix.length + 1, -'/payment-attempts'.length))
    if (!order) return send(404)
    if (retry && !order.can_retry) return send(409)
    orders.set(order.id, order)
    keys.set(key, { id: order.id, method: method.method_id, path })
    pay(order, method, initial)
    send(initial ? 201 : 200, order)
  } catch {
    send(400)
  }
}).listen(4173, '127.0.0.1', () => console.log('Откройте http://127.0.0.1:4173/'))
