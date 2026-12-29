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
      const order = orders.get(path.slice(prefix.length + 1))
      return order ? send(200, order) : send(404)
    }
    if (req.method !== 'POST') return send(404)
    let raw = ''
    for await (const chunk of req) {
      raw += chunk
      if (raw.length > 8192) return send(413)
    }
    const input = JSON.parse(raw)
    if (path === prefix + '/payment-methods') return send(200, quote)
    if (path !== prefix) return send(404)
    const method = quote.methods.find(m => m.method_id === input.method_id)
    const key = req.headers['idempotency-key']
    if (!method || !key || input.expected_amount_minor !== quote.amount_minor || input.currency !== quote.currency ||
        input.instrument_token !== (method.instrument_required ? 'pm_demo' : undefined)) return send(400)
    if (keys.has(key)) return send(201, orders.get(keys.get(key)))
    const order = {
      application_id, shop_id, id: randomUUID(), method_id: method.method_id, capture_mode: method.capture_mode,
      status: 'pending', payment_status: 'processing', currency: quote.currency, total_cents: quote.amount_minor,
    }
    orders.set(order.id, order)
    keys.set(key, order.id)
    const complete = () => Object.assign(order, { status: 'confirmed', payment_status: 'captured' })
    if (method.method_id === 'qr') complete()
    else setTimeout(complete, 1800)
    send(201, order)
  } catch {
    send(400)
  }
}).listen(4173, '127.0.0.1', () => console.log('Откройте http://127.0.0.1:4173/'))
