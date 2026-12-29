import qrcode from './vendor/qrcode.mjs'

// Payloads are opaque data. Never inject them into markup or a network request.
export function renderQR(payload, container) {
  if (typeof payload !== 'string' || !payload.trim() || /\p{Cc}/u.test(payload)) throw new Error('Некорректный QR')
  const bytes = new TextEncoder().encode(payload)
  if (bytes.length > 2953) throw new Error('Превышена ёмкость QR')
  const qr = qrcode(0, bytes.length <= 2331 ? 'M' : 'L')
  // The generator's Byte mode reads the low byte of each UTF-16 code unit.
  qr.addData(String.fromCharCode(...bytes), 'Byte')
  qr.make()

  const size = qr.getModuleCount()
  const margin = 4
  const scale = Math.max(3, Math.floor(280 / (size + 2 * margin)))
  const canvas = container.ownerDocument.createElement('canvas')
  canvas.width = canvas.height = (size + 2 * margin) * scale
  canvas.setAttribute('role', 'img')
  canvas.setAttribute('aria-label', 'QR-код для оплаты заказа')
  const ctx = canvas.getContext('2d')
  ctx.fillStyle = '#fff'
  ctx.fillRect(0, 0, canvas.width, canvas.height)
  ctx.fillStyle = '#000'
  for (let row = 0; row < size; row++) {
    for (let col = 0; col < size; col++) {
      if (qr.isDark(row, col)) ctx.fillRect((col + margin) * scale, (row + margin) * scale, scale, scale)
    }
  }
  container.replaceChildren(canvas)
}
