const uuid = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/
const validID = id => uuid.test(id) && id !== '00000000-0000-0000-0000-000000000000'
const positive = n => Number.isSafeInteger(n) && n > 0

export class CheckoutError extends Error {
  constructor(message, status) {
    super(message)
    this.status = status
  }
}

export function canRetry(order, now = Date.now()) {
  return order?.can_retry === true && order.status === 'pending' && !order.cancellation_pending &&
    ['failed', 'voided'].includes(order.payment_status) && validID(order.latest_payment_id) &&
    Date.parse(order.reservation_expires_at) > now
}

// Only a pending key or order ID survives a refresh. Never persist credentials.
export function checkout(store, jwt, storage, request = fetch) {
  const { application_id: app, shop_id: shop } = store
  if (!validID(app) || !validID(shop) || !jwt || /\s/.test(jwt)) throw new CheckoutError('Проверьте магазин и токен доступа.')
  const origin = new URL(store.gateway ?? location.origin)
  if (origin.username || origin.password || origin.origin !== (store.gateway ?? location.origin) ||
    !(origin.protocol === 'https:' || (origin.protocol === 'http:' && ['localhost', '127.0.0.1'].includes(origin.hostname)))) {
    throw new CheckoutError('Проверьте адрес Gateway.')
  }
  const prefix = origin.origin + '/api/v2/applications/' + app + '/shops/' + shop
  const base = prefix + '/orders'
  const key = 'checkout:' + app + ':' + shop
  const pendingKey = key + ':pending'
  const items = store.items.map(({ product_id, qty }) => ({ product_id, qty }))
  let quote, retry, submitting = false

  async function instrument(operation, body, key) {
    const headers = { Authorization: 'Bearer ' + jwt, 'Content-Type': 'application/json' }
    if (key) headers['Idempotency-Key'] = key
    const res = await request(prefix + '/payments/instruments/' + operation, {
      method: 'POST', headers, body: JSON.stringify(body),
      credentials: 'omit', cache: 'no-store', redirect: 'error', referrerPolicy: 'no-referrer',
      signal: AbortSignal.timeout(15000),
    })
    if (operation === 'detach' && [202, 204].includes(res.status)) return
    if (res.status !== 200 || operation === 'detach') {
      throw new CheckoutError('Не удалось обновить сохранённые карты. Проверьте список.', res.status)
    }
    return res.json()
  }

  const instruments = {
    async list() {
      const { instruments } = await instrument('list', {})
      if (!Array.isArray(instruments) || instruments.some(c => !validID(c.saved_instrument_id) ||
        !/^[0-9]{4}$/.test(c.last4) || !/^[a-zA-Z][a-zA-Z _-]{0,31}$/.test(c.brand) ||
        !Number.isInteger(c.exp_month) || c.exp_month < 1 || c.exp_month > 12 || !Number.isInteger(c.exp_year))) {
        throw new CheckoutError('Не удалось проверить список карт.')
      }
      return instruments
    },
    async begin(consent, adapter, container) {
      if (consent !== true || !quote?.methods.some(m => m.method_id === 'card')) {
        throw new CheckoutError('Для сохранения карты требуется ваше согласие.')
      }
      const setup = await instrument('setup', { currency: quote.currency, consent }, crypto.randomUUID())
      const active = () => Date.parse(setup.expires_at) > Date.now()
      if (!active() || !validID(setup.setup_id) || !setup.client_secret) throw new CheckoutError('Начните сохранение карты заново.')
      const widget = await adapter.setup(setup.client_secret, container)
      let confirmed = false, closed = false
      return {
        async finish() {
          if (closed || !active()) throw new CheckoutError('Начните сохранение карты заново.')
          if (!confirmed) {
            await widget.confirm()
            confirmed = true
          }
          // Only Payments can verify the setup and identify the card.
          return instrument('confirm', { setup_id: setup.setup_id })
        },
        close() {
          closed = true
          widget.destroy()
        },
      }
    },
    async detach(id) {
      if (!validID(id)) throw new CheckoutError('Проверьте выбранную карту.')
      await instrument('detach', { saved_instrument_id: id })
    },
  }

  async function call(path, body, idempotencyKey) {
    const headers = { Authorization: 'Bearer ' + jwt }
    if (body) headers['Content-Type'] = 'application/json'
    if (idempotencyKey) headers['Idempotency-Key'] = idempotencyKey
    const res = await request(base + path, {
      method: body ? 'POST' : 'GET', headers, body: JSON.stringify(body),
      credentials: 'omit', cache: 'no-store', redirect: 'error', referrerPolicy: 'no-referrer',
      signal: AbortSignal.timeout(15000),
    })
    if (res.status === 401 || res.status === 403) throw new CheckoutError('Проверьте токен и доступ к магазину.')
    if (res.status === 400) throw new CheckoutError('Состав заказа или способ оплаты недоступен.', 400)
    if (idempotencyKey && [409, 503].includes(res.status)) {
      throw new CheckoutError('Исход оформления неизвестен. Проверьте заказ в магазине перед повтором.')
    }
    if (res.status === 404) throw new CheckoutError('Заказ недоступен этому покупателю.')
    if (res.status !== (path === '' ? 201 : 200)) throw new CheckoutError('Не удалось проверить состояние заказа.')
    const data = await res.json()
    if (data.application_id !== app || data.shop_id !== shop) throw new CheckoutError('Ответ относится к другому магазину.')
    return data
  }

  const orderID = () => storage.getItem(key)
  const attemptKey = id => key + ':attempt:' + id
  const pending = () => {
    if (!retry) return storage.getItem(pendingKey)
    const [previous, id] = (storage.getItem(attemptKey(retry.id)) || '').split(':')
    return previous === retry.latest_payment_id ? id : undefined
  }
  async function status() {
    const id = orderID()
    if (!validID(id)) throw new CheckoutError('Некорректный номер заказа.')
    const order = await call('/' + id)
    if (order.id !== id) throw new CheckoutError('Ответ относится к другому заказу.')
    const prior = storage.getItem(attemptKey(id))
    if (prior && validID(order.latest_payment_id) && prior.split(':')[0] !== order.latest_payment_id) {
      storage.removeItem(attemptKey(id))
    }
    return order
  }

  async function submit(methodID, adapter, savedID) {
    const method = quote?.methods.find(m => m.method_id === methodID)
    if (!method || (retry ? !canRetry(retry) : orderID())) throw new CheckoutError('Обновите доступные способы оплаты.')
    const body = retry ? { method_id: methodID } :
      { items, currency: quote.currency, method_id: methodID, expected_amount_minor: quote.amount_minor }
    if (savedID !== undefined) {
      if (!validID(savedID) || methodID !== 'card') throw new CheckoutError('Проверьте выбранную карту.')
      body.saved_instrument_id = savedID
    } else if (method.instrument_required) {
      const token = await adapter.tokenize(methodID)
      if (typeof token !== 'string' || new TextEncoder().encode(token).length > 1024 ||
          /[\s\p{Cc}]/u.test(token) || !/\p{L}/u.test(token)) {
        throw new CheckoutError('Виджет не вернул токен платёжного средства.')
      }
      body.instrument_token = token
    }
    if (retry) {
      // Tokenization may take longer than the reservation or another attempt.
      const current = await status()
      if (!canRetry(current) || current.latest_payment_id !== retry.latest_payment_id) return current
    }
    const previous = pending()
    const id = previous || crypto.randomUUID()
    const slot = retry ? attemptKey(retry.id) : pendingKey
    const path = retry ? '/' + retry.id + '/payment-attempts' : ''
    storage.setItem(slot, retry ? retry.latest_payment_id + ':' + id : id)
    // Retry a lost HTTP response once with the exact same body and key.
    let order
    try {
      order = await call(path, body, id)
    } catch (err) {
      // A 400 on a retry cannot disprove that the first POST succeeded.
      if (!previous && err.status === 400) storage.removeItem(slot)
      if (err instanceof CheckoutError) throw err
      order = await call(path, body, id)
    }
    if (!validID(order.id) || (retry && order.id !== retry.id)) throw new CheckoutError('Не удалось проверить номер заказа.')
    if (retry && (!validID(order.latest_payment_id) || order.latest_payment_id === retry.latest_payment_id)) {
      throw new CheckoutError('Проверьте состояние новой попытки в магазине.')
    }
    quote = undefined
    storage.setItem(key, order.id)
    storage.removeItem(slot)
    return status()
  }

  return {
    orderID, status, pending, instruments,
    reset() {
      if (orderID()) storage.removeItem(attemptKey(orderID()))
      storage.removeItem(key)
    },
    async methods(order) {
      if (submitting || (order ? !canRetry(order) || order.id !== orderID() : orderID())) {
        throw new CheckoutError('Проверьте статус заказа.')
      }
      quote = undefined
      retry = order
      const basket = order ? { order_id: order.id } : { items, currency: store.currency }
      const result = await call('/payment-methods', basket)
      if (!positive(result.amount_minor) || !/^[A-Z]{3}$/.test(result.currency) || !Array.isArray(result.methods) ||
          (order && (order.currency !== result.currency || order.total_cents !== result.amount_minor))) {
        throw new CheckoutError('Магазин вернул некорректную сумму или способы оплаты.')
      }
      quote = result
      return quote
    },
    async submit(methodID, adapter, savedID) {
      if (submitting) throw new CheckoutError('Запрос уже выполняется.')
      submitting = true
      try {
        return await submit(methodID, adapter, savedID)
      } finally {
        submitting = false
      }
    },
  }
}

export function paymentAction(order, adapter, now = Date.now) {
  const a = order.next_action
  if (!a || order.status !== 'pending' || order.payment_status !== 'requires_action' || order.cancellation_pending) return null
  const expires = Math.min(Date.parse(a.expires_at),
    order.reservation_expires_at ? Date.parse(order.reservation_expires_at) : Infinity)
  const valid = () => expires > now()
  if (!valid()) return null
  function action(run) {
    return {
      type: a.type, expires,
      async run(container) {
        if (!valid()) throw new CheckoutError('Время подтверждения истекло.')
        await run(container) // The SDK result cannot confirm an order. Read it from Orders.
      },
    }
  }
  if (a.type === 'sdk' && typeof a.client_secret === 'string' && a.client_secret && !a.url && !a.payload) {
    return action(() => adapter.handleSDK(a.client_secret))
  }
  if (a.type === 'qr' && typeof a.payload === 'string' && a.payload && !a.client_secret && !a.url) {
    return action(container => adapter.renderQR(a.payload, container))
  }
  if (a.type === 'redirect' && !a.client_secret && !a.payload && /^https:\/\//.test(a.url) && URL.canParse(a.url)) {
    const url = new URL(a.url)
    if (!url.username && !url.password && adapter.redirectOrigins.includes(url.origin)) {
      return action(() => location.assign(url.href))
    }
  }
  throw new CheckoutError('Действие недоступно. Проверьте подключение способа оплаты.')
}
