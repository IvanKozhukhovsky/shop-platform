import { renderQR } from './qr.mjs'
import { stripeAdapter } from './stripe.mjs'

// null выбирает локальный стенд demo.mjs. Для Gateway укажите origin без пути.
export const store = {
  gateway: null,
  stripePublishableKey: '', // Только pk_test_… для подключённого Gateway.
  application_id: 'a1000000-0000-4000-8000-000000000001',
  shop_id: 'b1000000-0000-4000-8000-000000000001',
  items: [{ product_id: 'c1000000-0000-4000-8000-000000000001', qty: 1, name: 'Книга «Сады Сингапура»' }],
}

// Подключайте компоненты провайдера здесь. В исходниках не должно быть ключей
// сервиса. Не добавляйте полей для ввода номера карты или защитного кода.
const stripe = store.gateway && store.stripePublishableKey ? stripeAdapter(store.stripePublishableKey) : null

export const adapter = {
  redirectOrigins: [], // Точные HTTPS origins проверенных страниц оплаты.
  async tokenize(methodID) {
    if (store.gateway === null && methodID === 'card') return 'pm_demo'
    throw new Error('Подключите токенизацию в виджете провайдера')
  },
  async handleSDK(clientSecret) {
    if (!stripe) throw new Error('Подключите SDK для подтверждения')
    return stripe.handleSDK(clientSecret)
  },
  setup: store.gateway === null ? demoSetup : stripe?.setup,
  renderQR,
}

async function demoSetup(clientSecret, container) {
  container.textContent = 'Демо · тестовая Visa •••• 4242. Реквизиты не нужны.'
  return {
    async confirm() {
      const res = await fetch('/demo/confirm-card', {
        method: 'POST', credentials: 'omit', redirect: 'error', signal: AbortSignal.timeout(5000),
        headers: { Authorization: 'Bearer local-demo', 'Content-Type': 'application/json' },
        body: JSON.stringify({ client_secret: clientSecret }),
      })
      if (res.status !== 204) throw new Error('Не удалось подтвердить демонстрационную карту.')
    },
    destroy: () => container.replaceChildren(),
  }
}
