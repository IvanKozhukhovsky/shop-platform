// Load Stripe.js directly from Stripe for the test adapter's first SDK call.
// Demo mode never invokes this loader.
async function loadStripe(key) {
  if (!window.Stripe) {
    await new Promise((resolve, reject) => {
      const script = document.createElement('script')
      script.src = 'https://js.stripe.com/endive/stripe.js'
      script.onload = resolve
      script.onerror = reject
      document.head.append(script)
    })
  }
  return window.Stripe(key)
}

export function stripeAdapter(key, load = loadStripe) {
  if (!/^pk_test_[a-zA-Z0-9]+$/.test(key)) throw new Error('Укажите публичный тестовый ключ Stripe.')
  let instance
  const stripe = () => instance ??= load(key)
  return {
    async setup(clientSecret, container) {
      const sdk = await stripe()
      const elements = sdk.elements({ clientSecret })
      const payment = elements.create('payment')
      payment.mount(container)
      return {
        async confirm() {
          const { error } = await sdk.confirmSetup({ elements, redirect: 'if_required' })
          if (error) throw new Error('Подтверждение карты не выполнено.')
        },
        destroy: () => payment.destroy(),
      }
    },
    async handleSDK(clientSecret) {
      const sdk = await stripe()
      const { error } = await sdk.handleNextAction({ clientSecret })
      if (error) throw new Error('Подтверждение оплаты не выполнено.')
    },
  }
}
