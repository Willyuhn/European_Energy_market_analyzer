const test = require('node:test');
const assert = require('node:assert/strict');
const html = require('node:fs').readFileSync(require.resolve('../public/residual.html'),'utf8');
const js = html.split('<script>')[1].split('</script>')[0];
new Function(js);
const {simulate,decode,sample}=new Function(js.split('const el=id')[0]+';return {simulate,decode,sample}')();
const defaults={base:{solar:100,wind:80},historical:{solar:100,wind:80},power:20,capacity:10,initial:0,eff:90,solar:0,wind:0};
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

test('dashboard renders, updates controls and switches from a week to a single day',async()=>{
  const nodes={}, plots={};
  function insert(text){
    for(const [,tag,id,attrs] of text.matchAll(/<(\w+)[^>]* id="([^"]+)"([^>]*)>/g)){
      assert.ok(!nodes[id], 'duplicate id '+id);
      nodes[id]={id,tag,insertAdjacentHTML:(_,html)=>insert(html),add(){},
        value:attrs.match(/value="([^"]+)"/)?.[1],selectedOptions:[{textContent:"Fossil generation"}]};
    }
  }
  insert(html.split('<script>')[0]);
  nodes.week.value='2025-01-13';
  nodes.metric.value='fossil';
  const pending=[];
  nodes.base.value='2025';
  nodes.week.options=[{value:'2025-01-13'},{value:'2025-04-14'}];
  const context={
    URLSearchParams,location:{search:'?metric=residual&week=2025-04-14'},
    requestAnimationFrame:fn=>pending.push(fn),
    document:{getElementById:id=>nodes[id]},Option:class {},
    Chart:class {
      constructor(node,config){assert.equal(node.tag,'canvas'); plots[node.id]=this;this.data=config.data}
      update(){}
    },
    fetch:async url=>({ok:true,json:async()=>url==='/api/capacity'?{
      2025:{B16:100000,B18:10000,B19:70000},2026:{B16:110000,B18:11000,B19:75000,B25:14000}
    }:({start:Date.UTC(2025,0,12,23)/1000,
      series:{load:Array(672).fill(50000),B16:Array(672).fill(20000),B04:Array(672).fill(10000)}})})
  };
  await require('node:vm').runInNewContext(js,context);
  assert.match(nodes.status.textContent,/168 hours/);
  assert.equal(nodes.week.value,'2025-04-14');
  assert.equal(nodes.metric.value,'residual');
  assert.match(nodes.limit.textContent,/Empty/);
  nodes.solar.value='5'; nodes.solar.oninput();
  nodes.solar.value='10'; nodes.solar.oninput();
  assert.equal(pending.length,1);
  pending.shift()();
  assert.equal(plots.powerPlot.data.datasets[1].data[0],28);
  assert.match(nodes.solarTotal.textContent,/110.00 GW/);
  nodes.base.value='2026';nodes.base.onchange();
  assert.match(nodes.solarTotal.textContent,/120.00 GW/);
  assert.match(nodes.source.textContent,/14.00 GW/);
  assert.equal(plots.powerPlot.data.datasets[1].data[0],26);
  nodes.reset.onclick();nodes.base.value='2025';
  assert.equal(plots.powerPlot.data.labels.length,672);
  nodes.day.value=new Intl.DateTimeFormat('en-GB',{timeZone:'Europe/Berlin',weekday:'short',day:'2-digit',month:'short'}).format(Date.UTC(2025,0,13));
  nodes.day.onchange();
  assert.equal(plots.energy.data.labels.length,96);
  nodes.initial.value='100';
  nodes.initial.oninput();pending.shift()();
  assert.equal(plots.energy.data.datasets[0].data[0],77.5);
  nodes.reset.onclick();
  assert.equal(plots.energy.data.datasets[0].data[0],0);
  nodes.week.value='demo';
  await nodes.week.onchange();
  assert.match(nodes.status.textContent,/Synthetic/);
});

test('incomplete reservoir generation does not invent charge or erase fossil output',()=>{
  const rows=decode({start:0,series:{load:[5000],B04:[1000],B16:[12000],B12:[null]}});
  const result=simulate(rows,{...defaults,solar:100});
  assert.equal(rows[0].gap,null);
  assert.equal(result.base,.25);
  assert.equal(result.direct+result.charged,0);
});
