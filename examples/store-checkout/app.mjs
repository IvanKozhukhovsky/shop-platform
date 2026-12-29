import { checkout, CheckoutError, paymentAction, canRetry } from './checkout.mjs'
import { store, adapter } from './config.mjs'

const el = id => document.getElementById(id)
const names = { card: 'Банковская карта', qr: 'Оплата по QR' }
let api, timer, expiry, attempts = 0
let widget, cards = []

// Never consume a payment status, URL or secret from a return link.
if (location.search || location.hash) history.replaceState(null, '', location.pathname)
el('demo').hidden = store.gateway !== null
for (const { name, qty } of store.items) {
  const count = document.createElement('span')
  count.textContent = qty + ' шт.'
  el('items').append(name, count)
}

function amount(minor, currency) {
  const format = new Intl.NumberFormat('ru-RU', { style: 'currency', currency })
  el('amount').textContent = format.format(minor / 10 ** format.resolvedOptions().maximumFractionDigits)
}

function clearAction() {
  clearTimeout(expiry)
  el('action').hidden = true
  el('action').onclick = null
  el('simulate').hidden = true
  el('approve').onclick = el('decline').onclick = null
  el('qr').replaceChildren()
}

function showSimulator(order) {
  if (store.gateway !== null) return
  const scan = result => run(async () => {
    const response = await fetch('/demo/scan', {
      method: 'POST', credentials: 'omit', redirect: 'error', signal: AbortSignal.timeout(5000),
      headers: { Authorization: 'Bearer local-demo', 'Content-Type': 'application/json' },
      body: JSON.stringify({ result, order_id: order.id, payment_id: order.latest_payment_id }),
    })
    if (!response.ok && response.status !== 409) throw new CheckoutError('Проверьте состояние демонстрационного стенда.')
    await refresh()
  })
  el('approve').onclick = () => scan('pay')
  el('decline').onclick = () => scan('decline')
  el('simulate').hidden = false
}

// One operation at a time. Never include a server/SDK exception in the UI.
async function run(fn) {
  clearTimeout(timer)
  clearAction()
  closeWidget()
  el('cards').hidden = true
  const controls = document.querySelectorAll('button, input')
  controls.forEach(c => { c.disabled = true })
  try {
    await fn()
  } catch (err) {
    el('message').textContent = err instanceof CheckoutError ? err.message :
      'Не удалось завершить действие. Проверьте подключение и статус заказа.'
    if (api?.orderID()) {
      el('refresh').hidden = false
    } else if (el('methods').childElementCount) {
      el('choose').hidden = false
      el('cards').hidden = !adapter.setup && !cards.length
      if (api?.pending()) el('pay').textContent = 'Повторить тот же запрос'
    }
  } finally {
    controls.forEach(c => { c.disabled = false })
  }
}

async function display(order) {
  amount(order.total_cents, order.currency)
  el('number').hidden = false
  el('number').textContent = 'Заказ ' + order.id
  el('choose').hidden = true
  el('restart').hidden = true
  el('refresh').hidden = false
  const deadline = Date.parse(order.reservation_expires_at)
  const active = order.status === 'pending' && deadline > Date.now()
  el('reservation').hidden = !active
  if (active) el('reservation').textContent = 'Резерв до ' + new Date(deadline).toLocaleTimeString('ru-RU')
  el('title').textContent = 'Статус заказа'
  const paid = order.status === 'confirmed' && order.payment_status === 'captured'
  if (!order.cancellation_pending && (paid || ['failed', 'cancelled'].includes(order.status))) {
    el('message').textContent = paid ? 'Оплата получена. Заказ подтверждён.' :
      order.status === 'cancelled' ? 'Заказ отменён.' : 'Оплата не прошла.'
    el('restart').hidden = false
    if (cards.length) {
      el('cards').hidden = false
      el('save').hidden = true
    }
    return
  }
  if (canRetry(order)) {
    const quote = await api.methods(order)
    if (canRetry(order)) {
      el('title').textContent = 'Повторная оплата'
      showMethods(quote, true)
      expiry = setTimeout(() => {
        el('choose').hidden = true
        el('reservation').hidden = true
        el('message').textContent = 'Время резерва истекло. Обновите статус заказа.'
      }, Math.min(deadline - Date.now(), 2 ** 31 - 1))
      return
    }
  }
  const action = paymentAction(order, adapter)
  if (action) {
    expiry = setTimeout(() => {
      clearAction()
      el('message').textContent = 'Время подтверждения истекло. Обновите статус.'
    }, Math.min(action.expires - Date.now(), 2 ** 31 - 1))
    if (action.type === 'qr') {
      el('title').textContent = 'Оплата по QR'
      el('message').textContent = (store.gateway === null ? 'Тестовый код действует до ' : 'Отсканируйте код до ') +
        new Date(action.expires).toLocaleTimeString('ru-RU')
      await action.run(el('qr'))
      showSimulator(order)
    } else {
      el('message').textContent = 'Подтвердите оплату у платёжного провайдера.'
      el('action').hidden = false
      el('action').textContent = action.type === 'sdk' ? 'Подтвердить оплату' : 'Перейти к оплате'
      el('action').onclick = () => run(async () => {
        await action.run()
        await refresh()
      })
      return
    }
  } else {
    el('message').textContent = order.cancellation_pending ? 'Проверяем отмену…' : 'Ожидаем подтверждение магазина…'
  }
  if (++attempts <= 10) timer = setTimeout(() => run(refresh), 3000)
}

async function refresh() {
  await display(await api.status())
}

async function start(token) {
  api = checkout(store, token, sessionStorage)
  cards = []
  try {
    cards = await api.instruments.list()
    renderCards()
  } catch (err) {
    // Stores without saved cards can still offer one-time methods.
    if (![403, 404].includes(err.status)) el('card-status').textContent = 'Список карт временно недоступен.'
  }
  if (api.orderID()) {
    el('access').hidden = true
    return refresh()
  }
  const quote = await api.methods()
  el('access').hidden = true
  showMethods(quote, false)
}

function showMethods(quote, retry) {
  el('methods').replaceChildren()
  el('pay').textContent = retry ? 'Подтвердить оплату' : 'Подтвердить заказ'
  amount(quote.amount_minor, quote.currency)
  el('message').textContent = !quote.methods.length ? 'Для этой корзины пока нет способов оплаты.' :
    retry ? 'Оплата не прошла. Выберите способ для того же заказа.' : ''
  el('choose').hidden = quote.methods.length === 0
  if (api.pending() && quote.methods.length) {
    el('message').textContent = 'Предыдущий запрос не подтверждён. Проверьте заказ в магазине. Для повтора выберите тот же способ.'
    el('pay').textContent = 'Повторить тот же запрос'
  }
  const card = quote.methods.some(m => m.method_id === 'card')
  el('cards').hidden = !cards.length && (!adapter.setup || !card)
  el('save').hidden = !adapter.setup || !card
  for (const method of quote.methods) {
    if (method.method_id === 'card' && store.gateway && store.stripePublishableKey) continue
    const input = document.createElement('input')
    input.type = 'radio'
    input.name = 'method'
    input.value = method.method_id
    input.required = true
    const label = document.createElement('label')
    label.append(input, names[method.method_id] ?? method.method_id)
    el('methods').append(label)
  }
  renderCards(card)
  if (card && !el('methods').childElementCount && adapter.setup) {
    el('cards').open = true
    el('message').textContent = 'Добавьте карту, чтобы оплатить заказ.'
  }
}

function renderCards(offer = !el('save').hidden || !!el('methods').querySelector('[value="card"]')) {
  el('saved').replaceChildren()
  for (const label of el('methods').querySelectorAll('[data-card]')) label.remove()
  for (const card of cards) {
    const id = card.saved_instrument_id
    const title = card.brand.toUpperCase() + ' •••• ' + card.last4 + ' · ' +
      String(card.exp_month).padStart(2, '0') + '/' + String(card.exp_year).slice(-2)
    if (offer) {
      const label = document.createElement('label')
      const input = document.createElement('input')
      input.type = 'radio'
      input.name = 'method'
      input.value = 'card'
      input.required = true
      input.dataset.saved = id
      label.dataset.card = ''
      label.append(input, title)
      el('methods').append(label)
    }
    const row = document.createElement('div')
    const remove = document.createElement('button')
    remove.textContent = 'Удалить'
    remove.className = 'secondary'
    remove.setAttribute('aria-label', 'Удалить ' + title)
    remove.onclick = () => {
      if (!window.confirm('Удалить карту ' + title + '?')) return
      manage(async () => {
        await api.instruments.detach(id)
        cards = cards.filter(c => c.saved_instrument_id !== id)
        renderCards(offer)
        el('card-status').textContent = 'Карта удалена из списка.'
      })
    }
    row.append(title, remove)
    el('saved').append(row)
  }
  el('pay').hidden = !el('methods').childElementCount
}

function closeWidget() {
  widget?.close()
  widget = undefined
  el('widget').hidden = true
  el('save').hidden = !adapter.setup
  el('consent').checked = false
}

async function manage(fn) {
  const controls = document.querySelectorAll('button, input')
  controls.forEach(c => { c.disabled = true })
  el('card-status').textContent = ''
  try {
    await fn()
  } catch (err) {
    el('card-status').textContent = err instanceof CheckoutError ? err.message :
      'Не удалось завершить действие. Проверьте карту и повторите попытку.'
  } finally {
    controls.forEach(c => { c.disabled = false })
  }
}

el('save').onsubmit = event => {
  event.preventDefault()
  manage(async () => {
    el('widget').hidden = false
    widget = await api.instruments.begin(el('consent').checked, adapter, el('element'))
    el('save').hidden = true
  }).then(() => { el('widget').hidden = !widget })
}
el('discard').onclick = () => {
  closeWidget()
  el('card-status').textContent = ''
}
el('confirm-card').onclick = () => manage(async () => {
  await widget.finish()
  closeWidget()
  cards = await api.instruments.list()
  renderCards(true)
  el('card-status').textContent = 'Карта сохранена. Чтобы оплатить, выберите её в списке.'
})

el('choose').onsubmit = event => {
  event.preventDefault()
  const method = event.currentTarget.querySelector('input:checked')
  if (!method) return
  el('choose').hidden = true
  attempts = 0
  el('message').textContent = api.orderID() ? 'Проверяем оплату…' : 'Оформляем заказ…'
  run(async () => display(await api.submit(method.value, adapter, method.dataset.saved)))
}
el('refresh').onclick = () => run(refresh)
el('restart').onclick = () => { api.reset(); location.reload() }
el('access').onsubmit = event => {
  event.preventDefault()
  const input = el('jwt')
  const token = input.value.trim()
  input.value = ''
  run(() => start(token))
}

if (store.gateway === null) {
  run(() => start('local-demo'))
} else {
  el('message').textContent = 'После обновления страницы потребуется снова войти.'
  el('access').hidden = false
}
