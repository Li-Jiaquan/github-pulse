const assert = require("node:assert/strict");
const fs = require("node:fs");
const test = require("node:test");
const vm = require("node:vm");

test("switching tabs discards the previous dashboard response", async () => {
  const elements = new Map();
  function element(id) {
    if (!elements.has(id)) {
      elements.set(id, {
        classList: { add() {}, remove() {} },
        style: {},
        addEventListener(type, listener) { this.listener = listener; },
        removeAttribute() {},
        setAttribute() {},
      });
    }
    return elements.get(id);
  }

  const weeklyTab = { ...element("weekly-tab"), dataset: { period: "weekly" } };
  const pending = [];
  const context = {
    AbortController,
    URL,
    document: {
      getElementById: element,
      querySelectorAll: () => [weeklyTab],
    },
    fetch(url, { signal }) {
      return new Promise(resolve => pending.push({ url, signal, resolve }));
    },
    setInterval() {},
  };
  vm.runInNewContext(fs.readFileSync("static/app.js", "utf8"), context);
  assert.match(pending[0].url, /period=daily/);
  weeklyTab.listener();
  assert.match(pending[1].url, /period=weekly/);
  assert.equal(pending[0].signal.aborted, true);

  function respond(request, period) {
    request.resolve({ ok: true, json: async () => ({
      meta: { period, period_label: period },
    }) });
    return new Promise(resolve => setImmediate(resolve));
  }

  await respond(pending[1], "weekly");
  assert.equal(element("ranking-title").textContent, "weekly");
  await respond(pending[0], "daily");
  assert.equal(element("ranking-title").textContent, "weekly");
});
