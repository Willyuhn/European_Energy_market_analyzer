const test = require('node:test');
const assert = require('node:assert/strict');
const html = require('node:fs').readFileSync(require.resolve('../public/residual.html'),'utf8');
const js = html.split('<script>')[1].split('</script>')[0];
new Function(js);
const {simulate,decode,sample}=new Function(js.split('const el=id')[0]+';return {simulate,decode,sample}')();
const defaults={power:20,capacity:10,initial:0,eff:90,solar:0,wind:0};
const period=(gap,fossil,solar=0)=>({gap,fossil,solar,wind:0});
test('700 GWh example, actual power constraint and no daily reset',()=>{
  const rows=Array(40).fill(period(70,70));
  for (const [power,expected] of [[350,700],[70,700],[20,200],[0,0]]) {
    const r=simulate(rows,{...defaults,initial:100,capacity:700,power});
    assert.equal(r.discharged,expected);
    assert.equal(r.base,700);
  }
  assert.equal(simulate([...rows,...rows],{...defaults,initial:100}).discharged,10);
});
test('energy balance, no future charging and no simultaneous discharge',()=>{
  const r=simulate([period(30,40),period(-20,10),period(30,40)],defaults);
  assert.equal(r.charged,5);
  assert.equal(r.discharged,4.5);
  assert.equal(r.trace[0].soc,0);
  assert.equal(r.trace[1].after,10);
  assert.equal(r.trace[2].soc,0);
  assert.equal(r.base,r.left+r.discharged);
});
test('new solar replaces fossil first and charges only excess',()=>{
  const r=simulate([period(10,20,20)],{...defaults,solar:100});
  assert.equal(r.direct,2.5);
  assert.equal(r.charged,2.5);
  assert.equal(r.left,2.5);
});
test('renewable and fossil categories, missing intervals and pumped storage',()=>{
  const [r,missing]=decode({start:0,series:{load:[50000,50000],B10:[4000,0],B14:[8000,0],
    B01:[1000,0],B16:[5000,null],B19:[10000,0],B04:[15000,0],B05:[2000,0]}});
  assert.equal(r.gap,34);
  assert.equal(r.residual,35);
  assert.equal(r.fossil,17);
  assert.ok(missing.missing);
});
test('storage stays bounded under a range of scenarios',()=>{
  for(const capacity of [0,5,50,700]) for(const initial of [0,50,100]){
    const r=simulate(sample(),{...defaults,capacity,initial,solar:50,wind:25});
    assert.ok(r.trace.every(x=>x.soc>=0&&x.soc<=capacity&&x.after>=0));
    assert.ok(Math.abs(r.base-r.left-r.direct-r.discharged)<1e-8);
    assert.ok(Math.abs(initial*capacity/100+r.charged*.9-r.discharged-r.trace.at(-1).soc)<1e-8);
  }
});
