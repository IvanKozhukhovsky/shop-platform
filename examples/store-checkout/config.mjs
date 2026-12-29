// null выбирает локальный стенд demo.mjs. Для Gateway укажите origin без пути.
export const store = {
  gateway: null,
  application_id: 'a1000000-0000-4000-8000-000000000001',
  shop_id: 'b1000000-0000-4000-8000-000000000001',
  items: [{ product_id: 'c1000000-0000-4000-8000-000000000001', qty: 1, name: 'Книга «Сады Сингапура»' }],
}

// Подключайте компоненты провайдера здесь. В исходниках не должно быть ключей
// сервиса. Не добавляйте полей для ввода номера карты или защитного кода.
export const adapter = {
  redirectOrigins: [], // Точные HTTPS origins проверенных страниц оплаты.
  async tokenize(methodID) {
    if (store.gateway === null && methodID === 'card') return 'pm_demo'
    throw new Error('Подключите токенизацию в виджете провайдера')
  },
  async handleSDK(clientSecret) {
    throw new Error('Подключите SDK для подтверждения')
  },
  renderQR(payload, container) {
    throw new Error('Подключите локальное отображение QR')
  },
}
