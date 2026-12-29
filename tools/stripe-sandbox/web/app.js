"use strict";

const message = document.querySelector("#message");
const button = document.querySelector("button");
const payments = new Set(["pending", "requires_action", "processing", "authorized",
  "captured", "failed", "voided", "refund_pending", "refunded"]);
const orders = new Set(["pending", "confirmed", "cancelled", "failed"]);

// A redirect can include Stripe parameters. Never use them as proof of payment.
let waitUntil = 0;
if (location.search || location.hash) {
  history.replaceState(null, "", "/");
  waitUntil = Date.now() + 10000;
}

function show(text, tone = "", label = "", action = null) {
  message.textContent = text;
  message.dataset.tone = tone;
  button.disabled = !action;
  button.hidden = !action;
  button.textContent = label;
  button.onclick = action;
}

function stripeRedirect(value) {
  // URL normalizes :443 and empty credentials away. Check the raw authority too.
  if (typeof value !== "string" || /[\s\\\x00-\x1f\x7f]/.test(value)) return null;
  const authority = /^https:\/\/([^/?#]+)/i.exec(value)?.[1];
  if (!authority || !/^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)*stripe\.com$/i.test(authority)) {
    return null;
  }
  try {
    const url = new URL(value);
    if (url.protocol === "https:" && url.hostname === authority.toLowerCase() &&
        !url.username && !url.password && !url.port) return url.href;
  } catch {
    // Never expose a redirect URL in an error message.
  }
  return null;
}

function loadStripe() {
  if (window.Stripe) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const script = document.createElement("script");
    script.src = "https://js.stripe.com/clover/stripe.js";
    script.onload = resolve;
    script.onerror = reject;
    document.head.append(script);
  });
}

let timer;
let deadline = Date.now() + 180000;
let retry = false;

function poll() {
  if (Date.now() < deadline) {
    timer = setTimeout(refresh, 2500);
  } else {
    show("Статус ещё не обновился.", "", "Проверить снова", () => {
      deadline = Date.now() + 180000;
      refresh();
    });
  }
}

async function challenge(data) {
  show("Завершите проверку в тестовом окне Stripe…");
  retry = true;
  try {
    await loadStripe();
    const stripe = window.Stripe(data.publishable_key, {locale: "ru"});
    const result = await stripe.handleNextAction({clientSecret: data.client_secret});
    if (!result.error) {
      retry = false;
      waitUntil = Date.now() + 10000;
    }
  } catch {
    // Never display exceptions or Stripe responses containing payment details.
  }
  deadline = Date.now() + 180000;
  show("Сверяем результат с сервером…");
  await refresh();
}

async function refresh(confirm = false) {
  clearTimeout(timer);
  button.disabled = true;
  if (confirm) show("Проверяем готовность платежа…");

  let data;
  try {
    const response = await fetch("/sandbox/action", {
      cache: "no-store", credentials: "same-origin", redirect: "error",
      signal: AbortSignal.timeout(10000),
    });
    if (response.status === 401 || response.status === 403) {
      show("Сессия недействительна. Откройте страницу из запущенного стенда.", "error");
      return;
    }
    if (!response.ok) throw new Error();
    data = await response.json();
    if (data.status === "") data.status = "pending";
  } catch {
    show("Стенд не отвечает. Повторяем запрос статуса…", "error");
    poll();
    return;
  }

  const {status, order_status: order, amount_cents: amount, currency} = data || {};
  if (!payments.has(status) || !orders.has(order) || !Number.isSafeInteger(amount) ||
      amount < 0 || !/^[A-Z]{3}$/i.test(currency)) {
    show("Проверьте формат ответа стенда.", "error");
    return;
  }
  const format = new Intl.NumberFormat("ru-RU", {style: "currency", currency});
  document.querySelector("#amount").textContent =
    format.format(amount / 10 ** format.resolvedOptions().minimumFractionDigits);
  document.querySelector("#payment").textContent = status;
  document.querySelector("#order").textContent = order;

  if (status === "captured" && order === "confirmed") {
    show("Тестовый платёж списан. Заказ подтверждён.", "success");
    return;
  }
  if (order === "cancelled" || order === "failed" ||
      ["failed", "voided", "refunded"].includes(status)) {
    show("Платёж не завершён или отменён. Проверьте итог в стенде.", "error");
    return;
  }
  if (status === "requires_action" && Date.now() >= waitUntil) {
    if (data.next_action_url) {
      const redirect = stripeRedirect(data.next_action_url);
      if (!redirect) {
        show("Стенд вернул недопустимый адрес проверки Stripe.", "error");
        return;
      }
      if (confirm) {
        show("Переходим к проверке на странице Stripe…");
        location.assign(redirect);
        return;
      }
      show("Банк запрашивает подтверждение на странице Stripe.",
        "", "Перейти к проверке 3-D Secure", () => refresh(true));
      poll();
      return;
    }
    if (!/^pk_test_[a-zA-Z0-9_]+$/.test(data.publishable_key) ||
        !/^pi_[a-zA-Z0-9_]+_secret_[a-zA-Z0-9_]+$/.test(data.client_secret)) {
      show("Для проверки нужны тестовый ключ Stripe и секрет активного платежа.", "error");
      return;
    }
    if (confirm) return challenge(data);
    show(retry ? "Проверка не завершена. Попробуйте ещё раз." : "Банк запрашивает подтверждение.",
      retry ? "error" : "", "Пройти проверку 3-D Secure", () => refresh(true));
  } else {
    show("Ожидаем обновления статуса платежа и заказа…");
  }
  poll();
}

if (location.protocol === "https:") refresh();
else show("Откройте стенд по HTTPS.", "error");
