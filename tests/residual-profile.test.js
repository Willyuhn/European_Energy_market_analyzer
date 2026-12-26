const {test}=require('node:test');
const assert=require('node:assert/strict');
const zlib=require('node:zlib');
const server=require('../preview.js');
test('residual profile needs no trading data and keeps null gaps and negative loads',async t=>{
  const profile={zone:'CH',year:2025,residual:[[5000,2000,1000,2000],null,[5000,4000,3000,-2000]]};
  const read=server.simReader(async (zone,year)=>{
    assert.equal(year,2025);
    if(!zone)return Buffer.from(JSON.stringify([{zone:'CH',months:[1],bess:[]}]));
    if(zone==='CH')return zlib.gzipSync(JSON.stringify(profile));
  });
  const app=server(fetch,null,()=>{throw Error('unexpected trading lookup')},read);
  await new Promise(resolve=>app.listen(0,'127.0.0.1',resolve));
  t.after(()=>app.close());
  const url='http://127.0.0.1:'+app.address().port+'/api/residual-profile?year=2025';
  assert.deepEqual(await (await fetch(url)).json(),[{zone:'CH',months:[1],bess:[]}]);
  for(const encoding of ['gzip','identity']){
    const r=await fetch(url+'&zone=CH',{headers:{'accept-encoding':encoding}});
    assert.deepEqual(await r.json(),profile);
  }
  assert.equal((await fetch(url+'&zone=NO2')).status,404);
  assert.equal((await fetch(url+'&zone=CH&zone=CH')).status,400);
});
test('Polish offshore commissioning affects only the pre-reporting interval',()=>{
 const {offshoreMW}=require('../market_db.js');
 const t=Date.UTC(2026,6,5,22)/1000;
 assert.equal(offshoreMW('PL',t-900,true,{},0),0);
 assert.equal(offshoreMW('PL',t,true,{},0),null);
 assert.equal(offshoreMW('PL',t-900,true,{B18:[3]},0),3);
 assert.equal(offshoreMW('DK1',t-900,true,{},0),null);
});
