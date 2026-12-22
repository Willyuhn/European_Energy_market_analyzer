// Staging entry point only. Never import server.js (shared ETL settings and cron).
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");

const {execFile} = require("node:child_process");
const weeks = ["2025-01-13","2025-04-14","2025-07-14","2025-10-20"];
const cache = new Map();
function pilot(week) {
  if (!cache.has(week)) {
    const result = new Promise(resolve => {
      execFile("python3", [path.join(__dirname, "residual.py"), week],
        {timeout: 45000, maxBuffer: 2000000, env:{HOME:process.env.HOME, PATH:process.env.PATH}},
        (err, output) => {
          let data;
          try { data = JSON.parse(output); } catch { data = {error:"Importer unavailable"}; }
          if (week === "capacity") {
            console.log("DE-LU pilot · A68 MW", JSON.stringify(data));
            return resolve(data);
          }
          if (err || !data.series) {
            console.warn("DE-LU pilot", week, err?.code || data.error, data.status);
            setTimeout(() => cache.delete(week), 900000).unref();
            return resolve({error:"ENTSO-E data unavailable for this week"});
          }
          const missing = Object.entries(data.series).filter(([,xs])=>xs.includes(null)).map(([k])=>k);
          const fossil = Object.entries(data.series).filter(([k])=>/^B0[2-8]$/.test(k));
          const total = fossil.some(([,xs])=>xs.includes(null)) ? "incomplete" :
            (fossil.reduce((sum,[,xs])=>sum+xs.reduce((a,b)=>a+b,0),0)/4000).toFixed(2);
          console.log("DE-LU pilot", week, data.series.load.length, "slots; incomplete:",missing.join(",")||"none","fossil GWh:",total);
          resolve(data);
        });
    });
    cache.set(week,result);
  }
  return cache.get(week);
}

const routes = new Map([
  ["/api/summary/years", []],
  ["/api/summary/yearly", ["year"]],
  ["/api/summary/monthly", ["year"]],
  ["/api/summary/daily", ["country", "month", "year"]],
  ["/api/hourly/day", ["country", "month", "day", "year"]]
]);
const valid = {
  year: /^20\d\d$/, month: /^(?:[1-9]|1[0-2])$/,
  day: /^(?:[1-9]|[12]\d|3[01])$/, country: /^[a-zA-Z0-9_-]{1,32}$/
};

function createPreview(request = fetch) {
  const page = fs.readFileSync(path.join(__dirname, "public/index.html"), "utf8")
    .replace("<title>", "<title>[V4] ")
    .replace('<div class="sub">', '<div style="margin:14px 0"><a style="color:#00f5d4" href="/residual">Residual load &amp; storage ↗</a></div><div class="sub">');
  const lab = fs.readFileSync(path.join(__dirname, "public/residual.html"));
  return http.createServer(async (req, res) => {
    res.setHeader("X-Robots-Tag", "noindex, nofollow");
    res.setHeader("Cache-Control", "no-store");
    res.setHeader("X-Enerlyzer-Preview", "V4");
    if (!["GET", "HEAD"].includes(req.method)) return res.writeHead(405).end();
    try {
      const url = new URL(req.url, "https://test.enerlyzer.org");
      if (["/", "/index.html"].includes(url.pathname)) {
        return res.writeHead(200, {"Content-Type":"text/html; charset=utf-8"}).end(page);
      }
      if (url.pathname === "/250509_PGB9975_1.jpg") {
        return res.writeHead(302, {Location:"https://www.enerlyzer.org/250509_PGB9975_1.jpg"}).end();
      }
      if (url.pathname === "/residual") {
        return res.writeHead(200, {"Content-Type":"text/html; charset=utf-8"}).end(lab);
      }
      if (url.pathname === "/api/capacity") {
        return res.writeHead(200, {"Content-Type":"application/json"}).end(JSON.stringify(await pilot("capacity")));
      }
      if (url.pathname === "/api/residual") {
        const week = url.searchParams.get("week");
        if (!weeks.includes(week)) return res.writeHead(400).end();
        const data = await pilot(week);
        return res.writeHead(data.error ? 503 : 200, {"Content-Type":"application/json"}).end(JSON.stringify(data));
      }
      const fields = routes.get(url.pathname);
      if (!fields) return res.writeHead(404).end();
      const target = new URL("https://www.enerlyzer.org");
      target.pathname = url.pathname;
      for (const key of fields) {
        const values = url.searchParams.getAll(key);
        if (values.length !== 1 || !valid[key].test(values[0])) return res.writeHead(400).end();
        target.searchParams.set(key, values[0]);
      }
      if ([...url.searchParams].length !== fields.length) return res.writeHead(400).end();
      const response = await request(target, {redirect:"error", signal:AbortSignal.timeout(15000)});
      if (!response.ok) throw new Error("Upstream unavailable");
      const data = await response.json();
      res.writeHead(200, {"Content-Type":"application/json"}).end(JSON.stringify(data));
    } catch {
      res.writeHead(502, {"Content-Type":"application/json"}).end('{"error":"Preview data unavailable"}');
    }
  });
}

// Hostinger loads the entry point via require(). Only the Node test runner skips binding.
if (!process.env.NODE_TEST_CONTEXT) {
  createPreview().listen(Number(process.env.PORT || 8080), "0.0.0.0", async () => {
    pilot("capacity");
    // At most four fixed historical weeks. The importer reuses persisted SQLite rows.
    for (const week of weeks) {
      const row = await pilot(week);
      if (row.error) break;
    }
  });
}
module.exports = createPreview;
