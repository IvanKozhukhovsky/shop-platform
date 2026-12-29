import { test } from 'node:test'
import assert from 'node:assert/strict'
import { randomUUID, webcrypto } from 'node:crypto'
import { checkout, paymentAction, canRetry } from './checkout.mjs'
import { store as sample } from './config.mjs'
import { stripeAdapter } from './stripe.mjs'

globalThis.crypto ??= webcrypto
const store = { ...sample, gateway: 'https://shop.example' }
const { application_id, shop_id } = store
const prefix = store.gateway + '/api/v2/applications/' + application_id + '/shops/' + shop_id + '/orders'
const pending = { application_id, shop_id, id: randomUUID(), status: 'pending', payment_status: 'requires_action' }
const methods = [
  { method_id: 'card', capture_mode: 'manual', instrument_required: true },
  { method_id: 'qr', capture_mode: 'automatic', instrument_required: false },
]
const offer = { application_id, shop_id, amount_minor: 1980, currency: 'SGD', methods }
const reply = (data, status = 200) => ({ status, json: async () => data })
function session() {
  const data = new Map()
  return { data, getItem: k => data.get(k), setItem: (k, v) => data.set(k, v), removeItem: k => data.delete(k) }
}

test('Согласие, Payment Element, повтор проверки сервером и отвязка без хранения секретов', async () => {
  const storage = session()
  const setup_id = randomUUID(), saved_instrument_id = randomUUID()
  const card = { saved_instrument_id, brand: 'visa', last4: '4242', exp_month: 12, exp_year: 2040 }
  const clientSecret = 'seti_demo_secret_local'
  const node = {}
  let sdkCalls = 0, setups = 0, checks = 0, closed = 0
  assert.throws(() => stripeAdapter('sk_test_abc'))
  assert.throws(() => stripeAdapter('pk_live_abc'))
  const stripe = stripeAdapter('pk_test_abc', async key => {
    assert.equal(key, 'pk_test_abc')
    const elements = {
      create(type) {
        assert.equal(type, 'payment')
        return { mount: target => assert.equal(target, node), destroy: () => closed++ }
      },
    }
    return {
      elements(options) { assert.deepEqual(options, { clientSecret }); return elements },
      async confirmSetup(options) {
        assert.deepEqual(options, { elements, redirect: 'if_required' })
        sdkCalls++
        return { setupIntent: { status: 'succeeded', payment_method: 'pm_only_at_provider' } }
      },
    }
  })
  const request = async (url, options) => {
    assert.equal(options.headers.Authorization, 'Bearer test-access')
    assert.equal(options.cache, 'no-store')
    assert.equal(options.redirect, 'error')
    assert.ok(!String(options.body).includes('secret'))
    if (url === prefix + '/payment-methods') return reply(offer)
    assert.ok(url.startsWith(prefix.slice(0, -7) + '/payments/instruments/'))
    const data = JSON.parse(options.body)
    switch (url.split('/').at(-1)) {
      case 'setup':
        setups++
        assert.deepEqual(data, { consent: true, currency: 'SGD' })
        assert.ok(options.headers['Idempotency-Key'])
        return reply({ setup_id, client_secret: clientSecret, expires_at: new Date(Date.now() + 60000).toISOString() })
      case 'confirm':
        assert.equal(sdkCalls, 1)
        assert.deepEqual(data, { setup_id })
        return ++checks === 1 ? reply({}, 409) : reply(card)
      case 'list':
        assert.deepEqual(data, {})
        return reply({ instruments: [card] })
      case 'detach':
        assert.deepEqual(data, { saved_instrument_id })
        return reply({}, 202)
      default: assert.fail('unexpected route')
    }
  }
  const api = checkout(store, 'test-access', storage, request)
  await api.methods()
  await assert.rejects(api.instruments.begin(false, stripe, node), /согласие/)
  assert.equal(setups, 0)
  const widget = await api.instruments.begin(true, stripe, node)
  await assert.rejects(widget.finish(), error => error.status === 409)
  assert.deepEqual(await widget.finish(), card)
  widget.close()
  assert.equal(closed, 1)
  assert.equal(sdkCalls, 1)
  assert.deepEqual(await api.instruments.list(), [card])
  await api.instruments.detach(saved_instrument_id)
  assert.equal(storage.data.size, 0)
})

test('Корзина без клиентской цены, выбор метода, повтор с тем же ключом и восстановление GET', async () => {
  const storage = session()
  const calls = []
  const items = [{ product_id: store.items[0].product_id, qty: 1 }]
  const request = async (url, options) => {
    calls.push({ url, ...options })
    assert.equal(options.redirect, 'error')
    assert.equal(options.credentials, 'omit')
    assert.equal(options.cache, 'no-store')
    if (url === prefix + '/payment-methods') return reply(offer)
    if (url === prefix && calls.length === 2) throw new TypeError('lost response')
    if (url === prefix) return reply(pending, 201)
    assert.equal(url, prefix + '/' + pending.id)
    return reply(pending)
  }
  const api = checkout(store, 'jwt-1', storage, request)
  await api.methods()
  assert.deepEqual(JSON.parse(calls[0].body), { items })
  await assert.rejects(api.submit('other', {}))
  const result = await api.submit('card', { tokenize: async () => 'wallet_session-opaque' })
  assert.equal(result.status, 'pending')
  assert.deepEqual(JSON.parse(calls[1].body), { items, method_id: 'card', currency: 'SGD', expected_amount_minor: 1980, instrument_token: 'wallet_session-opaque' })
  assert.ok(calls[1].headers['Idempotency-Key'])
  assert.deepEqual(calls[1].headers, calls[2].headers)
  assert.equal(calls[1].body, calls[2].body)
  assert.deepEqual([...storage.data.values()], [pending.id])
  const restored = checkout(store, 'jwt-2', storage, request)
  assert.equal((await restored.status()).id, pending.id)
  assert.deepEqual(calls.map(c => c.method), ['POST', 'POST', 'POST', 'GET', 'GET'])
  assert.equal(calls[4].headers.Authorization, 'Bearer jwt-2')
})

test('QR без токена и без вызова SDK. Номера и коды не отправляются', async () => {
  let created
  const api = checkout(store, 'jwt', session(), async (url, o) => {
    if (url === prefix + '/payment-methods') return reply(offer)
    if (url === prefix) { created = JSON.parse(o.body); return reply(pending, 201) }
    return reply(pending)
  })
  await api.methods()
  for (const token of ['', '123', '1234', '0000000000000000', '0000-0000-0000-0000', 'card token', null]) {
    await assert.rejects(api.submit('card', { tokenize: async () => token }))
    assert.equal(created, undefined)
  }
  await api.submit('qr', {})
  assert.equal(created.method_id, 'qr')
  assert.equal('instrument_token' in created, false)
})

test('Чужой магазин и подмена ID заказа блокируют результат', async () => {
  const storage = session()
  const api = checkout(store, 'jwt', storage, async () => reply({ ...offer, shop_id: randomUUID() }))
  await assert.rejects(api.methods())
  storage.setItem('checkout:' + application_id + ':' + shop_id, randomUUID())
  const other = checkout(store, 'jwt', storage, async () => reply(pending))
  await assert.rejects(other.status())
  assert.throws(() => checkout({ ...store, gateway: 'http://untrusted.example' }, 'jwt', session()))
})

test('SDK не подтверждает заказ. Срок и текущее состояние проверяются до показа и при нажатии', async () => {
  let now = 100
  const expires_at = new Date(200).toISOString()
  const order = { ...pending, next_action: { type: 'sdk', client_secret: 'one-time', expires_at } }
  let calls = 0
  const action = paymentAction(order, { handleSDK: async secret => {
    calls++
    assert.equal(secret, 'one-time')
    return { status: 'succeeded' }
  } }, () => now)
  assert.equal(await action.run(), undefined)
  assert.equal(order.status, 'pending')
  assert.equal(paymentAction({ ...order, cancellation_pending: true }, {}, () => now), null)
  assert.equal(paymentAction({ ...order, status: 'confirmed' }, {}, () => now), null)
  now = 200
  assert.equal(paymentAction(order, {}, () => now), null)
  await assert.rejects(action.run())
  assert.equal(calls, 1)
})

test('Переходы разрешены только на заданные HTTPS-сайты, QR остаётся данными', async () => {
  const expires_at = new Date(Date.now() + 60000).toISOString()
  const action = data => ({ ...pending, next_action: { expires_at, ...data } })
  const adapter = { redirectOrigins: ['https://bank.example'] }
  for (const url of ['http://bank.example', 'https://bank.example.other', 'https://user@bank.example', 'javascript:alert(1)']) {
    assert.throws(() => paymentAction(action({ type: 'redirect', url }), adapter))
  }
  assert.equal(paymentAction(action({ type: 'redirect', url: 'https://bank.example/pay' }), adapter).type, 'redirect')
  assert.throws(() => paymentAction(action({ type: 'sdk', client_secret: 's', payload: 'q' }), adapter))
  let rendered
  const qr = paymentAction(action({ type: 'qr', payload: 'opaque://payment' }), {
    renderQR: (value, holder) => { rendered = { value, holder } },
  })
  await qr.run('container')
  assert.deepEqual(rendered, { value: 'opaque://payment', holder: 'container' })
})

test('Потеря обоих ответов, 409, 503 и перезагрузка оставляют прежний ключ без токена и тела', async () => {
  const storage = session()
  const keys = []
  let code = 0
  const request = async (url, options) => {
    if (url === prefix + '/payment-methods') return reply(offer)
    if (url !== prefix) return reply(pending)
    keys.push(options.headers['Idempotency-Key'])
    assert.deepEqual([...storage.data.values()], [keys[0]])
    if (!code) throw new TypeError('lost')
    return reply(pending, code)
  }
  const adapter = { tokenize: async () => 'opaque_token' }
  const first = checkout(store, 'jwt', storage, request)
  await first.methods()
  await assert.rejects(first.submit('card', adapter))
  assert.equal(keys.length, 2)
  const reloaded = checkout(store, 'jwt', storage, request)
  await reloaded.methods()
  for (code of [409, 503, 400]) {
    await assert.rejects(reloaded.submit('card', adapter))
    assert.equal(reloaded.pending(), keys[0])
  }
  code = 201
  await reloaded.submit('card', adapter)
  assert.equal(new Set(keys).size, 1)
  assert.deepEqual([...storage.data.values()], [pending.id])
})

test('Однозначный отказ 400 при первой попытке разрешает сменить способ', async () => {
  const api = checkout(store, 'jwt', session(), async url =>
    url === prefix ? reply({}, 400) : reply(offer))
  await api.methods()
  await assert.rejects(api.submit('qr', {}))
  assert.ok(!api.pending())
})

function failedOrder() {
  return {
    ...pending, payment_status: 'failed', latest_payment_id: randomUUID(), can_retry: true,
    reservation_expires_at: new Date(Date.now() + 60000).toISOString(),
    currency: offer.currency, total_cents: offer.amount_minor,
  }
}

test('Повтор создаёт новую попытку того же заказа. После потери ответа и перезагрузки ключ сохраняется', async () => {
  const storage = session()
  let order = failedOrder()
  const keys = []
  const request = async (url, options) => {
    if (url === prefix + '/' + order.id) return reply(order)
    if (url === prefix + '/payment-methods') {
      assert.deepEqual(JSON.parse(options.body), { order_id: order.id })
      return reply(offer)
    }
    assert.equal(url, prefix + '/' + order.id + '/payment-attempts')
    assert.deepEqual(JSON.parse(options.body), { method_id: 'qr' })
    keys.push(options.headers['Idempotency-Key'])
    if (keys.length <= 2) throw new TypeError('lost response')
    order = { ...order, latest_payment_id: randomUUID(), can_retry: false, payment_status: 'processing' }
    return reply(order)
  }
  storage.setItem('checkout:' + application_id + ':' + shop_id, order.id)
  const first = checkout(store, 'jwt', storage, request)
  await first.methods(await first.status())
  const sending = first.submit('qr', {})
  await assert.rejects(first.submit('qr', {}), /выполняется/)
  await assert.rejects(sending)
  assert.equal(keys.length, 2)
  const restored = checkout(store, 'jwt', storage, request)
  await restored.methods(await restored.status())
  assert.equal(restored.pending(), keys[0])
  const state = await restored.submit('qr', {})
  assert.equal(new Set(keys).size, 1)
  assert.equal(state.id, order.id)
  assert.equal(state.payment_status, 'processing')
  assert.deepEqual([...storage.data.values()], [order.id])
  await assert.rejects(restored.methods(state))
})

test('Просроченный резерв, активная попытка, отмена и смена попытки во время токенизации блокируют повтор', async () => {
  const failed = failedOrder()
  assert.equal(canRetry(failed), true)
  for (const patch of [
    { can_retry: false }, { cancellation_pending: true }, { reservation_expires_at: 'invalid' },
    { reservation_expires_at: new Date(0).toISOString() }, { payment_status: 'processing' }, { status: 'confirmed' },
  ]) assert.equal(canRetry({ ...failed, ...patch }), false)
  const storage = session()
  storage.setItem('checkout:' + application_id + ':' + shop_id, failed.id)
  const changed = { ...failed, latest_payment_id: randomUUID() }
  let posts = 0
  const api = checkout(store, 'jwt', storage, async url => {
    if (url === prefix + '/payment-methods') return reply(offer)
    if (url === prefix + '/' + failed.id) return reply(changed)
    posts++
    return reply({}, 409)
  })
  await api.methods(failed)
  const result = await api.submit('card', { tokenize: async () => 'opaque_only' })
  assert.equal(result.latest_payment_id, changed.latest_payment_id)
  assert.equal(posts, 0)
  assert.deepEqual([...storage.data.values()], [failed.id])
  const action = { type: 'sdk', client_secret: 'temporary', expires_at: new Date(Date.now() + 5000).toISOString() }
  assert.equal(paymentAction({ ...pending, reservation_expires_at: new Date(0).toISOString(), next_action: action }, {}), null)
})
