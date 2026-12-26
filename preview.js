// Staging entry point only. Never import server.js (shared ETL settings and cron).
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");

const {execFile} = require("node:child_process");
const weeks = ["2025-01-13","2025-04-14","2025-07-14","2025-10-20"];
const {fleet,decode,dispatch} = require("./public/storage.js");
const previous = week=>new Date(Date.parse(week)-7*86400000).toISOString().slice(0,10);

async function checkWeek(week, current, prior){
  const annual=await pilot("capacity");
  const history=decode(prior), rows=decode(current);
  if([...history,...rows].some(r=>r.missing))return console.warn("DE-LU pilot: incomplete dispatch inputs",week);
  for(const year of [2025,2026]){
    const cfg={power:200,capacity:2000,eff:92,solar:0,wind:0,base:fleet(annual[year]),historical:fleet(annual[2025])};
    if(!cfg.base||!cfg.historical)continue;
    const r=dispatch(rows,cfg,history);
    const full=dispatch(rows,cfg,[],true);
    const round=n=>+n.toFixed(2);
    // Sensitivity only. Fill reservoir gaps with the largest observed output
    // of the two weeks. Keep both the cached data and the dashboard unchanged.
    const maxHydro=Math.max(...[prior,current].flatMap(d=>d.series.B12||[]).filter(Number.isFinite));
    if(week===weeks[0] && Number.isFinite(maxHydro) && current.series.B12){
      const adjusted=decode({...current,series:{...current.series,B12:current.series.B12.map(x=>x??maxHydro)}});
      const test=dispatch(adjusted,cfg,history);
      console.log("DE-LU pilot B12 sensitivity",year,maxHydro,"MW",round(test.surplus),"GWh surplus");
    }
    console.log("DE-LU pilot 200 GW",week,year,JSON.stringify({
      start:round(r.start),surplus:round(r.surplus),out:round(r.discharged),left:round(r.left),
      fullLeft:round(full.left),peak:round(Math.max(...rows.map(x=>x.fossil))),
      holes:rows.filter(r=>r.gap==null).length,historyHoles:history.filter(r=>r.gap==null).length
    }));
  }
}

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


// V4 regression check on the same historical data as the browser.
// Log aggregate diagnostics only. No additional imports or SQL queries.
async function validateMarket(year){
  const {yearRows,calibrateMarket,marketDispatch}=require('./public/storage.js');
  const [annual,grid]=await Promise.all([pilot('capacity'),prices()]);
  if(!grid||grid.start!==year.start)return;
  const date=new Intl.DateTimeFormat('en-GB',{timeZone:'Europe/Berlin',month:'2-digit',day:'2-digit'});
  const slots=yearRows(year.rows).map((x,i)=>{
    const [day,month]=date.format((year.start+i*900)*1000).split('/').map(Number);
    return {...x,day,month,price:grid.values[i]};
  }).filter(x=>!x.missing);
  const model=calibrateMarket(slots,annual,year.demonstratedMW);
  console.log('V4 merit validation',JSON.stringify(model.validation),'GW',Object.values(model.limits).map(x=>x.available.toFixed(2)).join(','));
  const {scenario}=require('./public/storage.js');
  const begin=Date.now();
  const r=scenario(slots,{solar:430.08,wind:353.81,historical:model.monthly[11],
    power:364.41,capacity:3834.75,eff:92},model);
  let charge=0,delivery=0,early=0,late=0,peak=0,actualPeak=0,remaining=0,actual=0,violations=0;
  let input=0,output=0;
  slots.forEach((x,i)=>{
    const q=(r.net[i]-r.profile[i])/4;
    if(x.day!==slots[i-1]?.day)input=output=0;
    input+=Math.max(0,q)*.92;output+=Math.max(0,-q);
    if(!(r.soc[i+1]>=-1e-6&&Math.max(input,output,r.soc[i+1])<=3834.750001&&
      Math.abs(q)*4<=364.410001&&r.shortfall[i]<1e-6&&Number.isFinite(r.fossil[i])))violations++;
    if(x.month!==11)return;
    peak=Math.max(peak,r.fossil[i]);actualPeak=Math.max(actualPeak,x.fossil);
    actual+=x.fossil/4;remaining+=r.fossil[i]/4;
    if(x.day<22||x.day>28)return;
    charge+=Math.max(0,q);delivery+=Math.max(0,-q);
    if(x.day<=24)early+=Math.max(0,q);
    if(x.day===25||x.day===26)late+=Math.max(0,-q);
  });
  console.log('V4 rolling',JSON.stringify({ms:Date.now()-begin,slots:slots.length,charge,delivery,
    early,late,peak,actualPeak,remaining,actual,violations}));
  const all=marketDispatch(slots.map(x=>x.residual),slots,500,750,.92,model);
  for(const month of [6,11,0]){
    const rows=slots.filter(x=>!month||x.month===month);
    const profile=rows.map(x=>x.residual);
    const start=slots.indexOf(rows[0]);
    const result=Object.fromEntries(Object.entries(all).map(([k,v])=>[k,v.slice(start,start+rows.length+1)]));
    let before=0,after=0,charge=0,fossilCharge=0,maxCharge=0,violations=0;
    rows.forEach((x,i)=>{
      const flow=result.net[i]-profile[i],value=result.fossil[i];
      before=Math.max(before,x.fossil);after=Math.max(after,value);
      charge+=Math.max(0,flow)/4;maxCharge=Math.max(maxCharge,flow);
      fossilCharge+=Math.max(0,value-x.fossil)/4;
      if(!Number.isFinite(value)||value>Math.max(x.fossil,model.limits[x.month].available)+1e-6||
         result.shortfall[i]>1e-6||result.soc[i]<-1e-6||result.soc[i]>750.000001||
         (flow<0&&result.net[i]<-1e-6))violations++;
    });
    console.log('V4 merit 500x750',month,JSON.stringify({before,after,charge,fossilCharge,maxCharge,violations}));
  }
}
// Fixed read-only price snapshot. No SQL input from the client, ETL or scheduler.
function priceGrid(rows){
  const start=Date.UTC(2024,11,31,23);
  const values=Array(35040).fill(null),width=new Uint8Array(35040);
  for(const {dt,price,res} of rows){
    if(price==null||String(price).trim()===''||!Number.isFinite(Number(price)))continue;
    const steps=({PT60M:4,PT1H:4,PT30M:2,PT15M:1})[String(res).trim().toUpperCase()];
    const slot=(Date.parse(dt.replace(' ','T')+'Z')-start)/900000;
    if(!steps||!Number.isInteger(slot)||slot<0||slot>=values.length)continue;
    for(let i=slot;i<Math.min(slot+steps,values.length);i++){
      if(width[i]&&width[i]<steps)continue;
      if(width[i]===steps&&values[i]!==Number(price)){values[i]=null;continue}
      values[i]=Number(price);width[i]=steps;
    }
  }
  return {start:start/1000,values};
}
function configPath(){
  const roots=[require('node:os').userInfo().homedir,process.env.HOME];
  for(let dir=__dirname;dir!==path.dirname(dir);dir=path.dirname(dir))roots.push(dir);
  const file=roots.filter(Boolean).map(d=>path.join(d,'enerlyzer-etl','.env')).find(f=>fs.existsSync(f));
  if(!file)throw Error('configuration');
  return file;
}
function databaseOptions(){
  const db={};
  for(const line of fs.readFileSync(configPath(),'utf8').split(/\r?\n/)){
    const match=line.match(/^\s*(?:export\s+)?DB_(HOST|PORT|USER|PASSWORD|NAME)\s*=\s*(.*?)\s*$/);
    if(match)db[match[1]]=match[2].replace(/^(['"])(.*)\1$/,'$2');
  }
  if(!db.HOST||!db.USER||!db.PASSWORD)throw Error('configuration');
  return {
    host:db.HOST,user:db.USER,password:db.PASSWORD,port:Number(db.PORT||3306),
    database:db.NAME||'energy_market',dateStrings:true,timezone:'Z',connectTimeout:10000
  };
}
async function priceSnapshot(){
  const conn=await require('mysql2/promise').createConnection(databaseOptions());
  try{
    const [rows]=await conn.query({timeout:30000,sql:
      "SELECT `DateTime(UTC)` AS dt, `Price[Currency/MWh]` AS price, ResolutionCode AS res "+
      "FROM energy_prices WHERE AreaDisplayName='DE-LU' AND `Sequence`='1' "+
      "AND `DateTime(UTC)` >= '2024-12-31 23:00:00' AND `DateTime(UTC)` < '2025-12-31 23:00:00' ORDER BY `DateTime(UTC)`"});
    const grid=priceGrid(rows);
    const count=grid.values.filter(Number.isFinite).length;
    console.log('V4 price coverage',count,'slots from',rows.length,'price rows', [...new Set(rows.map(r=>r.res))].filter(x=>/^PT\d+[MH]$/.test(x)).join(','));
    if(!count)throw Error('no prices');
    return grid;
  }finally{await conn.end()}
}
let snapshot;
function prices(){
  if(!snapshot)snapshot=priceSnapshot().catch(err=>{
    console.warn('V4 prices unavailable',/^\w+$/.test(err.code||'')?err.code:'empty or configuration');
    setTimeout(()=>{snapshot=null},300000).unref();
    return null;
  });
  return snapshot;
}

let operatingYear;
function prepareYear(){
  if(operatingYear)return;
  operatingYear={pending:true};
  const job=execFile("python3",[path.join(__dirname,"operating_year.py")],
    {timeout:720000, maxBuffer:6000000,env:{HOME:process.env.HOME,PATH:process.env.PATH}},
    (err,out)=>{
      try{
        const year=JSON.parse(out);
        if(err||year.rows?.length!==35040)throw Error();
        operatingYear=year;
        console.log("Operating year ready",year.rows.length,"incomplete",year.rows.filter(row=>row.includes(null)).length);
        if(process.env.V4_VALIDATE==='1')validateMarket(year).catch(()=>console.warn("V4 merit validation unavailable"));
      }catch{operatingYear={error:"Annual data unavailable"};console.warn("Operating year unavailable");}
    });
  job.stderr.on("data",chunk=>{
    for(const line of String(chunk).split("\n"))if(/^year import [0-9]+ A[0-9]+ \w+ \w+$/.test(line))console.warn(line);
  });
}

// Exactly one indexed row per selection, shared by simultaneous visitors.
function withCoverage(data,records,month,zone){
  const m=month==='all'?0:Number(month);
  const items=records.map(r=>({zone:r.zone,...JSON.parse(r.payload)}));
  if(!items.length)return data;
  if(zone!=='all'){
    if(m===0){
      const p=items[0].preview;
      data.values=data.values.map((x,i)=>x??(p[i+1].n&&p[i+1].n>=.99*p[i+1].expected?p[i+1].gap:null));
    }
    return data;
  }
  const scores=new Map(data.codes.map((z,i)=>[z,data.values[i]]));
  const coverage=items.map(({zone,through,preview})=>{
    const row=preview[m];
    if(row.n&&row.n>=.99*row.expected&&!scores.has(zone)&&(!data.last||through.slice(5)>=data.last))scores.set(zone,row.gap);
    return {zone,...row,through};
  });
  const ranked=[...scores].sort((a,b)=>b[1]-a[1]||a[0].localeCompare(b[0]));
  return {...data,codes:ranked.map(x=>x[0]),values:ranked.map(x=>x[1]),coverage};
}
function chartReader(){
  let pool;
  const memo=new Map();
  return async (year,month,zone)=>{
    const key=year+'/'+month+'/'+zone;
    const cached=memo.get(key);
    if(cached&&cached.until>Date.now())return cached.data;
    if(!pool)pool=require('mysql2/promise').createPool({...databaseOptions(),
      connectionLimit:3,maxIdle:1,idleTimeout:30000,queueLimit:50});
    const data=pool.execute({sql:'SELECT payload FROM enerlyzer_gap_charts_v1 WHERE year_id=? AND month_id=? AND zone=?',timeout:8000},
      [+year,month==='all'?0:+month,zone]).then(async ([rows])=>{
        if(!rows.length){memo.delete(key);return null}
        const result=JSON.parse(rows[0].payload);
        if(zone!=='all'&&month!=='all')return result;
        try{
          const [coverage]=await pool.execute("SELECT zone,payload FROM enerlyzer_zone_preview_v1 WHERE year_id=? AND (?='all' OR zone=?) ORDER BY zone",[+year,zone,zone]);
          return withCoverage(result,coverage,month,zone);
        }catch(e){if(e.code!=='ER_NO_SUCH_TABLE')throw e;return result}
      }).catch(e=>{memo.delete(key);throw e});
    memo.set(key,{data,until:Date.now()+60000});
    return data;
  };
}

const comparison={2025:{},2026:{}};
let reading=null,refreshAt=0;
function prepareComparison(){
  if(process.env.NODE_TEST_CONTEXT||Date.now()<refreshAt)return;
  if(reading)return reading;
  reading=new Promise(resolve=>{
    execFile('python3',[path.join(__dirname,'zone_gap.py'),'--snapshot'],
      {timeout:15000,maxBuffer:6000000,env:{HOME:process.env.HOME,PATH:process.env.PATH}},
      (error,out)=>{
        try{
          if(error)throw error;
          const fresh={2025:{},2026:{}};
          for(const line of out.trim().split('\n').filter(Boolean)){
            const [year,zone,record]=JSON.parse(line);
            fresh[year][zone]=record;
          }
          Object.assign(comparison,fresh);
          refreshAt=Date.now()+60000;
        }catch{
          refreshAt=Date.now()+10000;
          console.warn('V4 zone snapshot unavailable');
        }
        reading=null;
        resolve();
      });
  });
  return reading;
}

function simReader(read){
  const cache=new Map();
  return async (code,year=2025)=>{
    const key=year+'/'+(code||'');
    const current=cache.get(key);
    if(current&&current.until>Date.now())return current.promise;
    if(cache.size>=48)cache.delete(cache.keys().next().value);
    const item={until:Date.now()+120000};
    item.promise=read(code,year).then(result=>{
      if(!result)cache.delete(key);
      return result;
    }).catch(e=>{cache.delete(key);throw e});
    cache.set(key,item);
    return item.promise;
  };
}
let simPool;
const simulation=simReader(async (zone,year)=>{
  simPool??=require('mysql2/promise').createPool({...databaseOptions(),connectionLimit:3,queueLimit:50,maxIdle:1,idleTimeout:30000});
  if(!zone){
    const [rows]=await simPool.query('SELECT zone,months FROM enerlyzer_sim_v1 WHERE year_id=? ORDER BY zone',[year]);
    return Buffer.from(JSON.stringify(rows.map(r=>({zone:r.zone,months:r.months.split(',').map(Number)}))));
  }
  const [rows]=await simPool.execute('SELECT payload FROM enerlyzer_sim_v1 WHERE zone=? AND year_id=?',[zone,year]);
  return rows[0]?.payload;
});

const residualProfile=simReader(async (zone,year)=>{
  simPool??=require('mysql2/promise').createPool({...databaseOptions(),connectionLimit:3,queueLimit:50,maxIdle:1,idleTimeout:30000});
  if(!zone){
    const [rows]=await simPool.query('SELECT r.zone,r.months,s.months bess FROM enerlyzer_residual_v1 r LEFT JOIN enerlyzer_sim_v1 s USING(zone,year_id) WHERE r.year_id=? ORDER BY r.zone',[year]);
    return Buffer.from(JSON.stringify(rows.map(r=>({zone:r.zone,months:r.months.split(',').map(Number),bess:r.bess?r.bess.split(',').map(Number):[]}))));
  }
  const [rows]=await simPool.execute('SELECT payload FROM enerlyzer_residual_v1 WHERE zone=? AND year_id=?',[zone,year]);
  return rows[0]?.payload;
});

function createPreview(request = fetch, getBars = chartReader(), getSim = simulation, getResidual = residualProfile) {
  const page = fs.readFileSync(path.join(__dirname, "public/index.html"), "utf8")
    .replace("<title>", "<title>[V4] ")
    .replace('<div class="sub">', '<div style="margin:14px 0"><a style="color:#00f5d4" href="/residual">Residual load &amp; BESS ↗</a></div><div class="sub">');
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
      if (url.pathname === "/storage.js") {
        return res.writeHead(200, {"Content-Type":"text/javascript; charset=utf-8"}).end(fs.readFileSync(path.join(__dirname,"public/storage.js")));
      }
      if (url.pathname === "/residual") {

        return res.writeHead(200, {"Content-Type":"text/html; charset=utf-8"}).end(lab);
      }
      if(url.pathname==='/api/simulation'||url.pathname==='/api/residual-profile'){
        const zone=url.searchParams.get('zone');
        const year=url.searchParams.get('year')??'2025';
        if(!['2025','2026'].includes(year)||url.searchParams.size!==(zone===null?0:1)+Number(url.searchParams.has('year'))||zone!==null&&(!/^[A-Za-z0-9-]{2,32}$/.test(zone)||!page.includes('value="'+zone+'"')))return res.writeHead(400).end();
        const data=await (url.pathname==='/api/simulation'?getSim:getResidual)(zone,+year);
        if(!data)return res.writeHead(404).end();
        const headers={'Content-Type':'application/json','Cache-Control':'public, max-age=120','Vary':'Accept-Encoding'};
        if(zone&&/\bgzip\b/.test(req.headers['accept-encoding']||''))headers['Content-Encoding']='gzip';
        else if(zone)return res.writeHead(200,headers).end(require('node:zlib').gunzipSync(data));
        return res.writeHead(200,headers).end(data);
      }
      if (url.pathname === "/api/zone-gap"){
        const year=url.searchParams.get("year");
        if(!["2025","2026"].includes(year))return res.writeHead(400).end();
        await prepareComparison();
        return res.writeHead(200, {"Content-Type":"application/json"}).end(JSON.stringify({
          year:Number(year),pending:false,zones:comparison[year]
        }));
      }
      if (url.pathname === "/api/gap-bars"){
        const year=url.searchParams.get("year"),month=url.searchParams.get("month"),zone=url.searchParams.get("zone");
        if([...url.searchParams].length!==3||!["2025","2026"].includes(year)||
           !(month==="all"||valid.month.test(month))||!zone||!valid.country.test(zone)||!(zone==="all"||page.includes('value="'+zone+'"')))return res.writeHead(400).end();
        const row=await getBars(year,month,zone);
        if(!row)return res.writeHead(400).end();
        return res.writeHead(200, {"Content-Type":"application/json","Cache-Control":"public, max-age=60"})
          .end(JSON.stringify({year:Number(year),...row}));
      }
      if (url.pathname === "/api/operating-year") {
        if(operatingYear?.rows && url.searchParams.get("prices")==="1"){
          const grid=await prices();
          return res.writeHead(200, {"Content-Type":"application/json"}).end(JSON.stringify({
            ...operatingYear,prices:grid?.start===operatingYear.start?grid.values:null
          }));
        }
        const year=operatingYear||{pending:true};
        return res.writeHead(year.pending?202:year.error?503:200, {"Content-Type":"application/json"}).end(JSON.stringify(year));
      }
      if (url.pathname === "/api/capacity") {
        return res.writeHead(200, {"Content-Type":"application/json"}).end(JSON.stringify(await pilot("capacity")));
      }
      if (url.pathname === "/api/residual") {
        const week = url.searchParams.get("week");
        if (!weeks.includes(week)) return res.writeHead(400).end();
        const data = await pilot(url.searchParams.get("prior")==="1" ? previous(week) : week);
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

// GAP_PUBLISH_CLI: one writer across cron and web workers. Only gap tables
// are written. All periods become visible together at commit.
function gapPeriods(year,month,zoneList,rows,today){
  const prefix=year+'-'+String(month).padStart(2,'0');
  const end=month?Date.UTC(year,month,1):Date.UTC(year+1,0,1);
  const last=new Date(Math.min(end,Date.parse(today))-86400000).toISOString().slice(0,10);
  const start=month?prefix+'-01':year+'-01-01';
  const date=last>=start?last.slice(5):null;
  const count=month?new Date(end-1).getUTCDate():12;
  const ranked=[],out=[];
  for(const zone of zoneList){
    const map=rows.get(zone)||new Map();
    const value=map.get(month?prefix:String(year));
    if(Number.isFinite(value))ranked.push([zone,value]);
    const values=Array.from({length:count},(_,i)=>map.get((month?prefix:year)+'-'+String(i+1).padStart(2,'0'))??null);
    out.push([year,month,zone,JSON.stringify({year,last:date,values})]);
  }
  ranked.sort((a,b)=>b[1]-a[1]||a[0].localeCompare(b[0]));
  out.push([year,month,'all',JSON.stringify({year,last:date,codes:ranked.map(x=>x[0]),values:ranked.map(x=>x[1])})]);
  return out;
}

// Hold the comparison during the staggered midnight refresh. A measured
// coverage shortfall still counts once the date is present for every zone.
function waitForDailyRows(previous,next,present){
  if(!previous||!next.last)return false;
  const prior=JSON.parse(previous);
  if(!prior.last||!prior.codes?.length||prior.last>=next.last)return false;
  const days=(Date.parse(next.year+'-'+next.last)-Date.parse(next.year+'-'+prior.last))/86400000;
  return days===1 && prior.codes.some(z=>!present.has(z));
}

async function publishGap(){
  const cfg=databaseOptions();
  const conn=await require('mysql2/promise').createConnection(cfg);
  let stage='lock';
  try{
    const [[lock]]=await conn.query("SELECT GET_LOCK('enerlyzer_gap_publish_v1',0) AS held");
    if(!Number(lock.held))return false;
    stage='source';
    await prepareComparison();
    const today=new Intl.DateTimeFormat('sv-SE',{timeZone:'Europe/Berlin'}).format(new Date());
    stage='zone-list';
    const zones=Object.keys(JSON.parse(fs.readFileSync(path.join(__dirname,'public/index.html'),'utf8').split('const ZONE_NAMES = ')[1].split(';')[0]));
    const days=[];
    const previous={};
    for(const year of [2025,2026])for(const [z,r] of Object.entries(comparison[year])){
      stage='days-'+year+'-'+z;
      if(!zones.includes(z)||![2025,2026].includes(year))continue;
      previous[year]??={};
      let total=0,n=0,expected=0;
      for(const [d,[g,v,t]] of Object.entries(r.days||{})){
        const date=year+'-'+d;
        if(date>=today)continue;
        if(!/^\d{4}-\d{2}-\d{2}$/.test(date)||!Number.isFinite(g)||g<0||![92,96,100].includes(t)||!Number.isInteger(v)||v<0||v>t)throw Error('invalid day');
        days.push([z,date,g,v,t]);total+=g;n+=v;expected+=t;
      }
      if(expected&&n>=expected*.99)previous[year][z]=Math.round(total*10)/10;
    }
    stage='counts';
    if(!days.length)throw Error('empty');
    stage='schema';
    await conn.query('SELECT 1 FROM energy_prices LIMIT 1');
    await conn.query(`CREATE TABLE IF NOT EXISTS enerlyzer_gap_daily_v1 (
      zone VARCHAR(32) NOT NULL,day_date DATE NOT NULL,gap_gwh DECIMAL(14,4) NOT NULL,
      valid_slots SMALLINT UNSIGNED NOT NULL,expected_slots SMALLINT UNSIGNED NOT NULL,
      PRIMARY KEY(zone,day_date)) ENGINE=InnoDB`);
    await conn.query(`CREATE TABLE IF NOT EXISTS enerlyzer_gap_charts_v1 (
      year_id SMALLINT UNSIGNED NOT NULL,month_id TINYINT UNSIGNED NOT NULL,
      zone VARCHAR(32) NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(year_id,month_id,zone)) ENGINE=InnoDB`);
    stage='daily';
    await conn.beginTransaction();
    const [existing]=await conn.query('SELECT * FROM enerlyzer_gap_daily_v1');
    const old=new Map(existing.map(r=>[r.zone+r.day_date,r]));
    const changed=days.filter(([z,d,g,v,t])=>{
      const r=old.get(z+d);
      return !r||(v>=r.valid_slots&&(Number(r.gap_gwh)!==g||v!==r.valid_slots||t!==r.expected_slots));
    });
    for(let i=0;i<changed.length;i+=500)await conn.query(`INSERT INTO enerlyzer_gap_daily_v1
      (zone,day_date,gap_gwh,valid_slots,expected_slots) VALUES ?
      ON DUPLICATE KEY UPDATE gap_gwh=VALUES(gap_gwh),valid_slots=VALUES(valid_slots),expected_slots=VALUES(expected_slots)`,[changed.slice(i,i+500)]);
    stage='aggregate';
    const series=new Map();
    for(const width of [4,7,10]){
      const [rows]=await conn.execute(`SELECT zone,LEFT(day_date,${width}) AS period_key,COUNT(*) AS n,
        ROUND(SUM(gap_gwh),1) AS gwh FROM enerlyzer_gap_daily_v1 WHERE day_date<?
        GROUP BY zone,period_key HAVING SUM(valid_slots)*100>=SUM(expected_slots)*99`,[today]);
      for(const {zone,period_key:k,n,gwh} of rows){
        const y=+k.slice(0,4),m=+k.slice(5,7);
        const first=Date.parse(k+(width===4?'-01-01':width===7?'-01':''));
        const end=width===4?Date.UTC(y+1,0,1):width===7?Date.UTC(y,m,1):first+86400000;
        if(Number(n)!==(Math.min(end,Date.parse(today))-first)/86400000)continue;
        if(!series.has(zone))series.set(zone,new Map());
        series.get(zone).set(k,Number(gwh));
      }
    }
    stage='publish';
    const [prior]=await conn.query('SELECT * FROM enerlyzer_gap_charts_v1');
    const oldBars=new Map(prior.map(r=>[[r.year_id,r.month_id,r.zone].join('/'),r.payload]));
    const completed=new Date(Date.parse(today)-86400000).toISOString().slice(0,10);
    const present=new Set(days.filter(row=>row[1]===completed).map(row=>row[0]));
    const held=new Set();
    const pending=[];
    for(const year of [2025,2026])for(let month=0;month<=12;month++){
      const group=gapPeriods(year,month,zones,series,today);
      const priorAll=oldBars.get([year,month,'all'].join('/'));
      const next=JSON.parse(group[group.length-1][3]);
      if(year+'-'+next.last===completed && waitForDailyRows(priorAll,next,present)){
        if(!month)held.add(year);
        continue;
      }
      for(const row of group){
        if(oldBars.get(row.slice(0,3).join('/'))!==row[3])pending.push(row);
      }
    }
    for(let i=0;i<pending.length;i+=150)await conn.query(`INSERT INTO enerlyzer_gap_charts_v1
      (year_id,month_id,zone,payload) VALUES ? ON DUPLICATE KEY UPDATE payload=VALUES(payload)`,[pending.slice(i,i+150)]);
    stage='verify';
    const [annual]=await conn.query("SELECT year_id,payload FROM enerlyzer_gap_charts_v1 WHERE month_id=0 AND zone='all'");
    if(annual.length!==2)throw Error('years');
    const stats=annual.map(({year_id:y,payload})=>{
      const {codes,values}=JSON.parse(payload);
      if(y===2025&&!codes.includes('DE-LU'))throw Error('reference');
      const mismatches=codes.filter((z,i)=>Math.abs(values[i]-(previous[y]?.[z]??-1))>.10001);
      if(!held.has(Number(y))&&mismatches.length)throw Error('difference');
      return [y,codes.length,Buffer.byteLength(payload),values[codes.indexOf('DE-LU')]];
    });
    await conn.commit();
    console.log('V4 MySQL gap verified',days.length,changed.length,pending.length,JSON.stringify(stats));
    return true;
  }catch(e){
    await conn.rollback().catch(()=>{});
    console.warn('V4 MySQL gap error',stage,e.code||e.name,String(e.stack).match(/preview[.]js:\d+/)?.[0]);
    throw e;
  }finally{await conn.end()}
}
async function syncGap(){
  try{
    const folder=path.join(path.dirname(path.dirname(configPath())),'.enerlyzer-preview','zones-v1');
    const marker=path.join(folder,'mysql-sync-v2');
    const started=new Date();
    const previous=await fs.promises.stat(marker).catch(()=>null);
    if(previous){
      const files=(await fs.promises.readdir(folder)).filter(f=>/-202[56][.]json$/.test(f));
      const info=await Promise.all(files.map(f=>fs.promises.stat(path.join(folder,f))));
      if(info.length&&info.every(f=>f.mtimeMs<=previous.mtimeMs))return true;
    }
    refreshAt=0;
    if(!await publishGap())return false;
    await fs.promises.writeFile(marker,'ok');
    await fs.promises.utimes(marker,started,started);
    return true;
  }catch(e){console.warn('V4 gap deferred',e.code||'validation');return false}
}

// CLI only. Slots are MW in UTC, indexed from start_utc at 900 seconds.
// Preserve reported zeros and leave unreported intervals null.
async function inputStore(){
 const {zone,year,first,end,updates}=JSON.parse(fs.readFileSync(0,'utf8'));
 if(!/^[A-Za-z0-9-]{2,32}$/.test(zone)||![2025,2026].includes(year)||
    !Number.isSafeInteger(first)||!Number.isSafeInteger(end)||end<=first||
    (end-first)%900||end-first>366*86400)throw Error('bounds');
 const conn=await require('mysql2/promise').createConnection(databaseOptions());
 try{
  await conn.beginTransaction();
  const [rows]=await conn.execute('SELECT series_code,start_utc,values_mw FROM enerlyzer_gap_inputs_v1 WHERE zone=? AND year_id=? FOR UPDATE',[zone,year]);
  const result={};
  for(const row of rows){
   if(Number(row.start_utc)!==first)throw Error('start');
   result[row.series_code]=JSON.parse(row.values_mw);
  }
  for(const [code,[start,values]] of Object.entries(updates)){
   const offset=(start-first)/900;
   if(!['load','B16','B18','B19'].includes(code)||!Number.isInteger(offset)||offset<0||
     !Array.isArray(values)||offset+values.length>(end-first)/900)throw Error('range');
   const merged=result[code]??=[];
   while(merged.length<(end-first)/900)merged.push(null);
   values.forEach((v,i)=>{
    if(v===null)return;
    if(!Number.isFinite(v)||v<0)throw Error('measurement');
    merged[offset+i]=v;
   });
   await conn.execute('INSERT INTO enerlyzer_gap_inputs_v1 (zone,year_id,series_code,start_utc,end_utc,valid_slots,values_mw) VALUES (?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE end_utc=VALUES(end_utc),valid_slots=VALUES(valid_slots),values_mw=VALUES(values_mw)',[zone,year,code,first,first+900*merged.length,merged.filter(v=>v!==null).length,JSON.stringify(merged)]);
  }
  await conn.commit();
  process.stdout.write(JSON.stringify(result));
 }finally{await conn.end()}
}

// Hostinger loads the entry point via require(). Only the Node test runner skips binding.
if(require.main===module&&process.argv[2]==='--gap-inputs'){
  inputStore().catch(()=>{process.exitCode=1});
}else if (require.main===module&&process.argv[2]==='--publish-gap'){
  syncGap().then(ok=>{process.exitCode=ok?0:1});
}else if (!process.env.NODE_TEST_CONTEXT) {
  createPreview().listen(Number(process.env.PORT || 8080), "0.0.0.0", async () => {
    prepareYear();
    void syncGap();
    setInterval(syncGap,300000).unref();
    if(process.env.V4_VALIDATE!=='1')return;
    void prices();
    pilot("capacity");
    // One cached lead-in for each of the four pilot weeks.
    for (const week of weeks) {
      const row = await pilot(week);
      if (row.error) continue;
      const prior=await pilot(previous(week));
      if(!prior.error)await checkWeek(week,row,prior);
    }
  });
}
module.exports = createPreview;
module.exports.simReader=simReader;
module.exports.priceGrid=priceGrid;

module.exports.gapPeriods=gapPeriods;

module.exports.withCoverage=withCoverage;
