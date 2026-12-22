// Staging entry point only. Never import server.js (shared ETL settings and cron).
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");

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
    .replace("<title>", "<title>[V4] ");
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
if (!process.env.NODE_TEST_CONTEXT) createPreview().listen(Number(process.env.PORT || 8080), "0.0.0.0");
module.exports = createPreview;
