'use strict';
const fs=require('node:fs'),path=require('node:path'),zlib=require('node:zlib');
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
function injection(s,k,i){
 const measured=s[k]?.[i];
 if(Number.isFinite(measured))return measured;
 // Only an explicit withdrawal indicates zero positive injection. Keep the raw gap.
 return /^B(0[2-8]|16|18|19)$/.test(k)&&s['C'+k.slice(1)]?.[i]>0?0:null;
}
async function main(c,job){
 if(job.init){
  await c.query('CREATE TABLE IF NOT EXISTS enerlyzer_generation_v1(zone VARCHAR(32),day_date DATE,series_code VARCHAR(8),start_utc BIGINT NOT NULL,mw TEXT NOT NULL,valid_slots SMALLINT NOT NULL,PRIMARY KEY(zone,day_date,series_code)) ENGINE=InnoDB');
  await c.query('CREATE TABLE IF NOT EXISTS enerlyzer_sim_v1(zone VARCHAR(32),year_id SMALLINT,months VARCHAR(64) NOT NULL,payload MEDIUMBLOB NOT NULL,updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,PRIMARY KEY(zone,year_id)) ENGINE=InnoDB');
  await c.query('CREATE TABLE IF NOT EXISTS enerlyzer_fleet_v1(zone VARCHAR(32),year_id SMALLINT,mw TEXT NOT NULL,PRIMARY KEY(zone,year_id)) ENGINE=InnoDB');
  return;
 }
 const {zone,days,annual}=job;
 if(!/^[A-Za-z0-9-]{2,32}$/.test(zone))throw Error('zone');
 if(job.fillFleet){
  for(const [year,v] of Object.entries(annual)){
   await c.execute('INSERT INTO enerlyzer_fleet_v1 VALUES (?,?,?) ON DUPLICATE KEY UPDATE mw=JSON_MERGE_PATCH(VALUES(mw),mw)',[zone,year,JSON.stringify(v)]);
   const [[check]]=await c.execute('SELECT mw FROM enerlyzer_fleet_v1 WHERE zone=? AND year_id=?',[zone,year]);
   const stored=JSON.parse(check.mw);
   console.log(zone,year,'verified',Object.keys(v).filter(k=>stored[k]===v[k]).length,'of',Object.keys(v).length);
  }
 }else if(annual)for(const [year,v] of Object.entries(annual))await c.execute('INSERT INTO enerlyzer_fleet_v1 VALUES (?,?,?) ON DUPLICATE KEY UPDATE mw=VALUES(mw)',[zone,year,JSON.stringify(v)]);
 if(days?.length){
  await c.beginTransaction();
  const [prior]=await c.execute('SELECT day_date,series_code,mw FROM enerlyzer_generation_v1 WHERE zone=? AND day_date BETWEEN ? AND ? FOR UPDATE',[zone,days[0][0],days.at(-1)[0]]);
  const old=new Map(prior.map(r=>[r.day_date+r.series_code,JSON.parse(r.mw)])),rows=[];
  for(const [d,t,series] of days)for(const [k,v] of Object.entries(series)){
   if(![92,96,100].includes(v.length)||v.some(x=>x!=null&&(!Number.isFinite(x)||x<0)))throw Error('slot');
   const prev=old.get(d+k);
   const a=v.map((x,i)=>job.fillOnly?(prev?.[i]??x??null):(x??prev?.[i]??null));
   rows.push([zone,d,k,t,JSON.stringify(a),a.filter(Number.isFinite).length]);
  }
  for(let i=0;i<rows.length;i+=200)await c.query('INSERT INTO enerlyzer_generation_v1 VALUES ? ON DUPLICATE KEY UPDATE mw=VALUES(mw),valid_slots=VALUES(valid_slots)',[rows.slice(i,i+200)]);
  await c.commit();
 }
 if(!job.build)return;
 const [caps]=await c.execute('SELECT * FROM enerlyzer_fleet_v1 WHERE zone=?',[zone]);
 const fleet=Object.fromEntries(caps.map(r=>[r.year_id,JSON.parse(r.mw)]));
 // Measured generation and prices suffice for battery dispatch.
 // Missing nameplate data only disables scaling the renewable fleet.
 for(const year of [2025,2026])fleet[year]??={};
 const [raw]=await c.execute("SELECT * FROM enerlyzer_generation_v1 WHERE zone=? AND day_date BETWEEN '2025-01-01' AND '2025-12-31' ORDER BY day_date",[zone]);
 const [prices]=await c.execute("SELECT `DateTime(UTC)` dt,`Price[Currency/MWh]` price,ResolutionCode res FROM energy_prices WHERE AreaDisplayName=? AND `Sequence`='1' AND `DateTime(UTC)` >= '2024-12-31 23:00:00' AND `DateTime(UTC)` < '2025-12-31 23:00:00'",[zone]);
 const {start,values}=priceGrid(prices);
 const data=new Map(),types={},seen={},months=[],rows=Array.from({length:35040},()=>[null,null,null,null,null]);
 for(const r of raw){
  const m=+r.day_date.slice(5,7),k=r.series_code;
  if(!data.has(r.day_date))data.set(r.day_date,{m,offset:(r.start_utc-start)/900,s:{}});
  data.get(r.day_date).s[k]=JSON.parse(r.mw);
  if(/^[BC]0[2-8]$/.test(k)&&r.valid_slots>0)(types[m]??=new Set()).add('B'+k.slice(1));
 }
 for(let m=1;m<=12;m++){
  const fuels=[...(types[m]||[])],offshore=fleet[2025].B18>0||fleet[2026].B18>0||raw.some(r=>+r.day_date.slice(5,7)===m&&/^[BC]18$/.test(r.series_code)&&r.valid_slots>0);
  if(!fuels.length)continue;
  const first=job.edges[m-1],end=job.edges[m];
  let valid=0;
  seen[m]={};
  for(const x of data.values()){
   if(x.m!==m)continue;
   const s=x.s;
   for(let i=0;i<(s.load?.length||0);i++){
    const j=x.offset+i;
    if(j<first||j>=end)throw Error('alignment');
    const wind=injection(s,'B19',i),sea=offshore?injection(s,'B18',i):0,solar=injection(s,'B16',i);
    const mw=fuels.map(k=>injection(s,k,i));
    if(![s.load[i],solar,wind,sea,...mw].every(Number.isFinite))continue;
    fuels.forEach((k,f)=>seen[m][k]=Math.max(seen[m][k]||0,mw[f]));
    rows[j]=[s.load[i],solar,wind+sea,null,mw.reduce((a,b)=>a+b,0)];
    if(Number.isFinite(values[j]))valid++;
   }
  }
  if(valid>=.99*(end-first)&&Object.values(seen[m]).some(x=>x>0))months.push(m);
  else for(let j=first;j<end;j++)rows[j]=[null,null,null,null,null];
 }
 if(!months.length)return;
 const [previous]=await c.execute('SELECT months FROM enerlyzer_sim_v1 WHERE zone=? AND year_id=2025',[zone]);
 if(previous.some(r=>r.months.split(',').some(m=>!months.includes(+m)))){console.log('kept previous months',zone);return}
 const payload=zlib.gzipSync(JSON.stringify({zone,year:2025,start,annual:fleet,demonstratedMW:seen,months,rows,prices:values}));
 await c.execute('INSERT INTO enerlyzer_sim_v1(zone,year_id,months,payload) VALUES (?,2025,?,?) ON DUPLICATE KEY UPDATE months=VALUES(months),payload=VALUES(payload)',[zone,months.join(','),payload]);
 console.log('published',zone,months.join(','),payload.length);
}
module.exports={injection};
if(require.main===module)(async()=>{const c=await require(path.resolve('node_modules/mysql2/promise')).createConnection(databaseOptions());try{await main(c,JSON.parse(fs.readFileSync(0,'utf8')))}finally{await c.end()}})().catch(e=>{console.error(e.code||e.name);process.exitCode=1});
