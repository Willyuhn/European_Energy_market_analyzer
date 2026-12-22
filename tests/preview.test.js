const test = require("node:test");
const assert = require("node:assert/strict");
const createPreview = require("../preview.js");

test("V4 only forwards dashboard queries to the fixed production origin", async t => {
  const calls = [];
  const server = createPreview(async (url, opts) => {
    calls.push([url.origin, opts.redirect, opts.headers]);
    return Response.json({data:[42]});
  });
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  const get = (path, opts) => fetch("http://127.0.0.1:" + server.address().port + path, opts);
  const home = await get("/");
  assert.match(await home.text(), /<title>\[V4\]/);
  assert.match(home.headers.get("x-robots-tag"), /noindex/);
  for (const route of ["summary/years", "summary/yearly?year=2025", "summary/monthly?year=2025",
    "summary/daily?country=DE-LU&month=1&year=2025", "hourly/day?country=AT&month=1&day=2&year=2025"]) {
    const res = await get("/api/" + route, {headers:{cookie:"test=123"}});
    assert.deepEqual(await res.json(), {data:[42]});
  }
  assert.equal((await get("/api/summary/years", {method:"POST"})).status, 405);
  for (const p of ["/.env", "/server.js", "/api/cron/status", "/api/summary/total"])
    assert.equal((await get(p)).status, 404);
  for (const p of ["years?url=x", "monthly?year=2025&year=2026", "daily?month=12"])
    assert.equal((await get("/api/summary/" + p)).status, 400);
  assert.deepEqual(calls, Array(5).fill(["https://www.enerlyzer.org", "error", undefined]));
});

test('pilot UI is available and arbitrary upstream weeks are refused', async t => {
  const server = createPreview();
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  const get = path => fetch("http://127.0.0.1:" + server.address().port + path);
  assert.match(await (await get("/")).text(), /href="\/residual"/);
  assert.match(await (await get("/residual")).text(), /Residual load &amp; storage/);
  assert.equal((await get("/api/residual?week=2029-01-01")).status,400);
  assert.equal((await get("/residual.py")).status,404);
});
