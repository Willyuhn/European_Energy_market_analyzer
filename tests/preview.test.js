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
  assert.match(await (await get("/residual")).text(), /Residual load &amp; BESS/);
  assert.equal((await get("/api/residual?week=2029-01-01")).status,400);
  assert.equal((await get("/residual.py")).status,404);
});

test('gap endpoint serves only the selected precomputed series',async t=>{
  const table={'2025/all/all':{codes:['BE','AT'],values:[100,0],last:'12-31'},
               '2025/1/AT':{values:[null,8],last:'01-31'}};
  const server=createPreview(()=>assert.fail('no upstream request'),async(y,m,z)=>table[[y,m,z].join('/')]);
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  t.after(()=>server.close());
  const get=query=>fetch('http://127.0.0.1:'+server.address().port+'/api/gap-bars?'+query);
  const res=await get('year=2025&zone=all&month=all');
  assert.match(res.headers.get('cache-control'),/max-age=60/);
  assert.deepEqual(await res.json(),{year:2025,...table['2025/all/all']});
  assert.deepEqual((await (await get('year=2025&zone=AT&month=1')).json()).values,[null,8]);
  for(const q of ['year=2025&zone=DE-LU&month=0','year=2025&zone=AT&month=1&year=2026','year=2025&month=1&zone=../'])
    assert.equal((await get(q)).status,400);
});

test('MySQL chart ordering keeps zeros, missing days and period boundaries',()=>{
  const series=new Map([['BE',new Map([['2026',0],['2026-03',0]])],
    ['AT',new Map([['2026',20],['2026-03',11],['2026-03-01',6]])]]);
  const rows=m=>Object.fromEntries(createPreview.gapPeriods(2026,m,['BE','AT','FR'],series,'2026-03-22')
    .map(([y,month,z,s])=>[z,JSON.parse(s)]));
  assert.deepEqual(rows(0).all,{year:2026,last:'03-21',codes:['AT','BE'],values:[20,0]});
  assert.equal(rows(0).AT.values[2],11);
  assert.deepEqual(rows(3).AT.values.slice(0,2),[6,null]);
  assert.equal(rows(4).all.last,null);
  assert.equal(rows(2).all.last,'02-28');
});
