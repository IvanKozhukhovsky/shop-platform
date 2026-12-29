import assert from 'node:assert/strict'
import { webcrypto } from 'node:crypto'
import { once } from 'node:events'
import { test } from 'node:test'
import { checkout, canRetry } from './checkout.mjs'
import { store } from './config.mjs'
import { demo } from './demo.mjs'

globalThis.crypto ??= webcrypto

test('Локальная карта доступна после подтверждения, повторной оплаты и перезагрузки до её удаления', async t => {
  demo.listen(0, '127.0.0.1')
  await once(demo, 'listening')
  t.after(() => { demo.close(); demo.closeAllConnections() })
  const gateway = 'http://127.0.0.1:' + demo.address().port
  const data = new Map()
  const storage = { getItem: k => data.get(k), setItem: (k, v) => data.set(k, v), removeItem: k => data.delete(k) }
  const open = () => checkout({ ...store, gateway }, 'local-demo', storage)
  const local = (path, input) => fetch(gateway + path, {
    method: 'POST', headers: { Authorization: 'Bearer local-demo', 'Content-Type': 'application/json' },
    body: JSON.stringify(input),
  })
  const api = open()
  await api.methods()
  let signed = false
  const widget = await api.instruments.begin(true, {
    async setup(client_secret) {
      return {
        async confirm() {
          assert.deepEqual(await api.instruments.list(), [])
          assert.equal((await local('/demo/confirm-card', { client_secret })).status, 204)
          signed = true
        },
        destroy() {},
      }
    },
  })
  assert.equal(signed, false)
  const card = await widget.finish()
  widget.close()
  assert.equal(signed, true)
  assert.equal(card.last4, '4242')
  assert.deepEqual(await open().instruments.list(), [card])
  assert.equal(data.size, 0)
  await assert.rejects(api.submit('qr', {}, card.saved_instrument_id), /карту/)
  const qr = await api.submit('qr', {})
  await local('/demo/scan', { result: 'decline', order_id: qr.id, payment_id: qr.latest_payment_id })
  await api.methods(await api.status())
  const retry = await api.submit('card', {}, card.saved_instrument_id)
  assert.equal(retry.id, qr.id)
  assert.equal(retry.method_id, 'card')
  assert.deepEqual([...data.values()], [qr.id])
  await api.instruments.detach(card.saved_instrument_id)
  assert.deepEqual(await open().instruments.list(), [])
  api.reset()
  await api.methods()
  await assert.rejects(api.submit('card', {}, card.saved_instrument_id), error => error.status === 400)
  assert.equal(data.size, 0)
})

test('Сканирование QR на стенде, отказ, перезагрузка и повторная оплата без второго заказа', async t => {
  demo.listen(0, '127.0.0.1')
  await once(demo, 'listening')
  t.after(() => { demo.close(); demo.closeAllConnections() })
  const gateway = 'http://127.0.0.1:' + demo.address().port
  const data = new Map()
  const storage = { getItem: k => data.get(k), setItem: (k, v) => data.set(k, v), removeItem: k => data.delete(k) }
  const open = () => checkout({ ...store, gateway }, 'local-demo', storage)
  const scan = async (order, result) => {
    const response = await fetch(gateway + '/demo/scan', {
      method: 'POST', headers: { Authorization: 'Bearer local-demo', 'Content-Type': 'application/json' },
      body: JSON.stringify({ order_id: order.id, payment_id: order.latest_payment_id, result }),
    })
    return response.status
  }
  const script = await fetch(gateway + '/vendor/qrcode.mjs')
  assert.equal(script.status, 200)
  assert.match(script.headers.get('content-type'), /javascript/)
  await script.arrayBuffer()
  const api = open()
  await api.methods()
  const first = await api.submit('qr', {})
  assert.equal(first.next_action.type, 'qr')
  assert.equal(first.next_action.payload, 'SIMQR:1:' + first.latest_payment_id + ':SGD:1980')
  assert.equal(first.status, 'pending')
  assert.equal(await scan(first, 'decline'), 204)
  const reloaded = open()
  const rejected = await reloaded.status()
  assert.equal(rejected.next_action, undefined)
  assert.equal(canRetry(rejected), true)
  await reloaded.methods(rejected)
  const retry = await reloaded.submit('qr', {})
  assert.equal(retry.id, first.id)
  assert.notEqual(retry.next_action.payload, first.next_action.payload)
  assert.equal(await scan(first, 'pay'), 409)
  assert.equal((await api.status()).status, 'pending')
  assert.equal(await scan(retry, 'pay'), 204)
  assert.equal(await scan(retry, 'decline'), 409)
  const paid = await open().status()
  assert.equal(paid.status, 'confirmed')
  assert.equal(paid.payment_status, 'captured')
  assert.equal(paid.next_action, undefined)
  assert.deepEqual([...data.values()], [first.id])
})
