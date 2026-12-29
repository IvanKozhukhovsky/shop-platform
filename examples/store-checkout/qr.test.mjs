import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { renderQR } from './qr.mjs'

// A grayscale raster stand-in for Canvas2D. No browser or npm install required.
function raster(payload) {
  let result, pixels
  const canvas = {
    setAttribute(name, value) {
      assert.ok(['aria-label', 'role'].includes(name))
      assert.equal(value.includes(payload), false)
    },
    getContext(kind) {
      assert.equal(kind, '2d')
      const size = this.width
      pixels = Buffer.alloc(size * this.height)
      return {
        fillRect(x, y, width, height) {
          for (let i = y; i < y + height; i++) {
            pixels.fill(this.fillStyle === '#000' ? 0 : 255, i * size + x, i * size + x + width)
          }
        },
      }
    },
  }
  renderQR(payload, {
    ownerDocument: { createElement(tag) { assert.equal(tag, 'canvas'); return canvas } },
    replaceChildren(node) { result = node },
  })
  assert.equal(result, canvas)
  assert.equal(canvas.width, canvas.height)
  return pixels
}

test('QR в байтовом режиме сохраняет UTF-8 и остаётся локальным изображением', () => {
  const pixels = raster('demo:SGD:1980:Сады 🌱')
  // Reference pixels decoded independently using OpenCV.
  assert.equal(createHash('sha256').update(pixels).digest('hex'), '5f2b37d38ed679e844354dc3bca5376814265b4129ae87f62a80a632ce4c8436')
  assert.ok(raster('<img src="https://invalid.example">').length > 0)
})

test('QR поддерживает предельный размер и отклоняет некорректный ввод', () => {
  assert.ok(raster('x'.repeat(2953)).length > 0)
  for (const value of [null, '', '  ', 'abc\n', 'x'.repeat(2954), 'я'.repeat(1477)]) {
    assert.throws(() => renderQR(value, {}), /QR/)
  }
})
