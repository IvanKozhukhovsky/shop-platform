const uuid = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/
const validID = id => uuid.test(id) && id !== '00000000-0000-0000-0000-000000000000'
const positive = n => Number.isSafeInteger(n) && n > 0

export class CheckoutError extends Error {
  constructor(message, status) {
    super(message)
    this.status = status
  }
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
  const base = origin.origin + '/api/v2/applications/' + app + '/shops/' + shop + '/orders'
  const key = 'checkout:' + app + ':' + shop
  const pendingKey = key + ':pending'
  const items = store.items.map(({ product_id, qty }) => ({ product_id, qty }))
  let quote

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
    if (res.status !== (idempotencyKey ? 201 : 200)) throw new CheckoutError('Не удалось проверить состояние заказа.')
    const data = await res.json()
    if (data.application_id !== app || data.shop_id !== shop) throw new CheckoutError('Ответ относится к другому магазину.')
    return data
  }

  const orderID = () => storage.getItem(key)
  const pending = () => storage.getItem(pendingKey)
  async function status() {
    const id = orderID()
    if (!validID(id)) throw new CheckoutError('Некорректный номер заказа.')
    const order = await call('/' + id)
    if (order.id !== id) throw new CheckoutError('Ответ относится к другому заказу.')
    return order
  }

  return {
    orderID, status, pending,
    reset: () => storage.removeItem(key),
    async methods() {
      quote = undefined
      const result = await call('/payment-methods', { items, currency: store.currency })
      if (!positive(result.amount_minor) || !/^[A-Z]{3}$/.test(result.currency) || !Array.isArray(result.methods)) {
        throw new CheckoutError('Магазин вернул некорректную сумму или способы оплаты.')
      }
      quote = result
      return quote
    },
    async submit(methodID, adapter) {
      const method = quote?.methods.find(m => m.method_id === methodID)
      if (!method || orderID()) throw new CheckoutError('Обновите доступные способы оплаты.')
      const body = { items, currency: quote.currency, method_id: methodID, expected_amount_minor: quote.amount_minor }
      if (method.instrument_required) {
        const token = await adapter.tokenize(methodID)
        if (typeof token !== 'string' || new TextEncoder().encode(token).length > 1024 ||
            /[\s\p{Cc}]/u.test(token) || !/\p{L}/u.test(token)) {
          throw new CheckoutError('Виджет не вернул токен платёжного средства.')
        }
        body.instrument_token = token
      }
      const previous = pending()
      const id = previous || crypto.randomUUID()
      storage.setItem(pendingKey, id)
      // Retry a lost HTTP response once with the exact same body and key.
      let order
      try {
        order = await call('', body, id)
      } catch (err) {
        // A 400 on a retry cannot disprove that the first POST succeeded.
        if (!previous && err.status === 400) storage.removeItem(pendingKey)
        if (err instanceof CheckoutError) throw err
        order = await call('', body, id)
      }
      if (!validID(order.id)) throw new CheckoutError('Не удалось получить номер заказа.')
      storage.setItem(key, order.id)
      storage.removeItem(pendingKey)
      return status()
    },
  }
}

export function paymentAction(order, adapter, now = Date.now) {
  const a = order.next_action
  if (!a || order.status !== 'pending' || order.payment_status !== 'requires_action' || order.cancellation_pending) return null
  const expires = Date.parse(a.expires_at)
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
