"use strict";

const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {join} = require("node:path");
const {test} = require("node:test");
const vm = require("node:vm");

const script = new vm.Script(readFileSync(join(__dirname, "web", "app.js"), "utf8"));
const pending = {status: "requires_action", order_status: "pending", amount_cents: 500, currency: "USD"};
const hosted = {...pending, next_action_url: "https://hooks.stripe.com/3d_secure/test?x=1"};
const sdk = {...pending, publishable_key: "pk_test_stub", client_secret: "pi_test_secret_stub"};

// No network, browser navigation or actual Stripe.js in these tests.
async function openPage(action) {
  const nodes = {};
  const page = {action, visits: [], challenges: [], scripts: [], requests: 0};
  const load = (script) => {
    page.scripts.push(script.src);
    window.Stripe = key => ({
      handleNextAction: async ({clientSecret}) => {
        page.challenges.push({key, clientSecret});
        return {};
      },
    });
    script.onload();
  };
  const window = {};
  const context = {
    window, URL, AbortSignal,
    location: {protocol: "https:", assign: url => page.visits.push(url)},
    document: {
      querySelector: selector => nodes[selector] ??= {dataset: {}},
      createElement: () => ({}),
      head: {append: load},
    },
    fetch: async (path, options) => {
      assert.equal(path, "/sandbox/action");
      assert.equal(options.redirect, "error");
      page.requests++;
      return {ok: true, status: 200, json: async () => page.action};
    },
    setTimeout: callback => { page.poll = callback; },
    clearTimeout: () => { page.poll = null; },
  };
  script.runInNewContext(context);
  await new Promise(resolve => setImmediate(resolve));
  page.button = nodes.button;
  page.message = nodes["#message"];
  return page;
}

test("hosted action needs a click and rechecks the current Stripe URL", async () => {
  const page = await openPage(hosted);
  assert.deepEqual(page.visits, []);
  const url = "https://stripe.com/new?state=abc#step";
  page.action = {...hosted, next_action_url: url};
  await page.button.onclick();
  assert.equal(page.requests, 2);
  assert.deepEqual(page.visits, [url]);
  assert.deepEqual(page.scripts, []);
  assert.equal(page.button.disabled, true);
});

test("a stale challenge cannot redirect an already captured payment", async () => {
  const page = await openPage(hosted);
  page.action = {...hosted, status: "captured", order_status: "confirmed"};
  await page.button.onclick();
  assert.deepEqual(page.visits, []);
  assert.equal(page.message.dataset.tone, "success");
});

test("reject unsafe redirects even on refresh, without a fallback to the SDK", async () => {
  for (const url of [
    "http://stripe.com/", "https://stripe.com.invalid/", "https://notstripe.com/",
    "https://stripe.com@invalid.test/", "https://user:pass@stripe.com/", "https://@stripe.com/",
    "https://hooks.stripe.com:443/a", "https://stripe.com:8443/", "https://stripe.com:/",
    "https://stripe.com\\@invalid.test/", "https://%73tripe.com/", "https://.stripe.com/",
    "//stripe.com/", "javascript:void(0)", "/relative-path",
  ]) {
    const page = await openPage(hosted);
    page.action = {...sdk, next_action_url: url};
    await page.button.onclick();
    assert.equal(page.message.dataset.tone, "error", url);
    assert.deepEqual(page.visits, []);
    assert.deepEqual(page.scripts, []);
  }
});

test("SDK action uses only a test key and waits for server confirmation", async () => {
  const page = await openPage(sdk);
  assert.deepEqual(page.scripts, []);
  await page.button.onclick();
  assert.deepEqual(page.challenges, [{key: sdk.publishable_key, clientSecret: sdk.client_secret}]);
  assert.deepEqual(page.visits, []);
  assert.notEqual(page.message.dataset.tone, "success");
  page.action = {...pending, status: "captured", order_status: "confirmed"};
  await page.poll();
  assert.equal(page.message.dataset.tone, "success");

  const live = await openPage({...sdk, publishable_key: "pk_live_stub"});
  assert.equal(live.button.hidden, true);
  assert.equal(live.message.dataset.tone, "error");
  assert.deepEqual(live.scripts, []);
});
