const {test}=require('node:test');
const assert=require('node:assert/strict');
const zlib=require('node:zlib');
const server=require('../preview.js');
const {fleet,scenarioWindow}=require('../public/storage.js');
test('100 simultaneous HTTP requests share two profile reads and preserve zone identity',async t=>{
 let count=0;
 const read=server.simReader(async zone=>{
   ++count;
   await new Promise(resolve=>setTimeout(resolve,35));
   return zlib.gzipSync(JSON.stringify({zone,values:[0,null,3]}));
 });
 const app=server(fetch,null,read);
 await new Promise(resolve=>app.listen(0,'127.0.0.1',resolve));
 t.after(()=>app.close());
 const url='http://127.0.0.1:'+app.address().port+'/api/simulation?zone=';
 await Promise.all(Array.from({length:100},async(_,i)=>{
   const zone=i%2?'PL':'DE-LU';
   const response=await fetch(url+zone);
   assert.deepEqual(await response.json(),{zone,values:[0,null,3]});
 }));
 assert.equal((await fetch(url+'ZZZ')).status,400);
 assert.equal((await fetch(url+'PL&zone=DE-LU')).status,400);
 assert.equal(count,2);
});
test('failed SQL loads retry and do not poison a zone',async()=>{
 let n=0;
 const read=server.simReader(async()=>{if(!n++)throw Error('offline');return 'ok'});
 await assert.rejects(read('AT'));
 assert.equal(await read('AT'),'ok');
});
test('onshore-only markets retain measured wind',()=>{
 assert.deepEqual(fleet({B16:3000,B19:4000}),{solar:3,wind:4,storage:null});
});
test('an isolated month cannot receive energy from an earlier month',()=>{
 const slots=[1,3].map(month=>({month,day:1,residual:month===1?-10:10,solar:0,wind:0,fossil:month===1?0:10,price:month===1?-100:200}));
 const cfg={solar:0,wind:0,historical:{solar:0,wind:0},power:10,capacity:10,eff:90};
 const market={limits:{1:{available:10},3:{available:10}},curve:v=>v};
 const r=scenarioWindow(slots,cfg,market,1,2,true);
 assert.deepEqual([...r.net],[10]);
});
test('zonal A75 output supports battery trading without A68 nameplate data',()=>{
 const {calibrateMarket,scenario}=require('../public/storage.js');
 const rows=Array.from({length:96},(_,i)=>({month:1,day:1,residual:i<48?12:19,solar:2,wind:1,fossil:i<48?5:12,price:i<48?10:140}));
 const market=calibrateMarket(rows,{2025:{},2026:{}},{1:{B04:12000}});
 assert.equal(market.limits[1].available,12);
 const result=scenario(rows,{solar:0,wind:0,historical:{solar:0,wind:0},power:1,capacity:2,eff:92},market);
 assert.ok(result.solar.every(x=>x===2)&&result.wind.every(x=>x===1));
 assert.ok(result.net.some((x,i)=>x>rows[i].residual));
 assert.ok(result.net.some((x,i)=>x<rows[i].residual));
 assert.ok(result.fossil.every(Number.isFinite));
});
test('simulation cache separates 2025 and 2026 and rejects other years',async t=>{
 const app=server(fetch,null,server.simReader(async (zone,year)=>zlib.gzipSync(JSON.stringify({zone,year}))));
 await new Promise(resolve=>app.listen(0,'127.0.0.1',resolve));
 t.after(()=>app.close());
 const url='http://127.0.0.1:'+app.address().port+'/api/simulation?zone=DE-LU';
 for(const year of [2026,2025,2026]){
  assert.deepEqual(await (await fetch(url+'&year='+year)).json(),{year,zone:'DE-LU'});
 }
 assert.equal((await fetch(url+'&year=2027')).status,400);
 assert.equal((await fetch(url+'&year=2026&year=2025')).status,400);
});
test('preview distinguishes unreported solar, partial coverage and actual zero',()=>{
 const record=(zone,n,gap)=>({zone,payload:JSON.stringify({through:'2026-12-24',preview:[{n,expected:100,gap}]})});
 const view=server.withCoverage({codes:['DE-LU'],values:[100],last:'12-24'},[record('DE-LU',100,100),record('BE',99,0),record('DK1',80,70),record('NO4',0,null)],'all','all');
 assert.deepEqual(view.codes,['DE-LU','BE']);
 assert.deepEqual(view.values,[100,0]);
 assert.equal(view.coverage.length,4);
 assert.equal(view.coverage[3].gap,null);
});
test('partial year BESS dispatch matches month drilldown across a missing month',()=>{
 const slots=[1,3].flatMap(month=>Array.from({length:96},(_,i)=>({month,day:1,residual:i<48?-2:8,solar:3,wind:2,fossil:6,price:i<48?-5:100})));
 const cfg={solar:0,wind:0,historical:{solar:0,wind:0},power:1,capacity:4,eff:92};
 const market={limits:{1:{available:10},3:{available:10}},curve:v=>v};
 const yearly=scenarioWindow(slots,cfg,market,0,192,true);
 const march=scenarioWindow(slots,cfg,market,96,192,true);
 assert.deepEqual(yearly.net.slice(96),march.net);
 assert.ok(yearly.fossil.every(Number.isFinite));
});
