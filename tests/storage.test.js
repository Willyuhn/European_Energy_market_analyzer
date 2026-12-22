const test = require('node:test');
const assert = require('node:assert/strict');
const html = require('node:fs').readFileSync(require.resolve('../public/residual.html'),'utf8');
const js = html.split('<script>')[1].split('</script>')[0];
new Function(js);
const engine=require('../public/storage.js');
const {simulate,decode,sample,dispatch}=engine;
const defaults={base:{solar:100,wind:80},historical:{solar:100,wind:80},power:20,capacity:10,eff:90,solar:0,wind:0};
const period=(gap,fossil,solar=0)=>({gap,fossil,solar,wind:0});
test('700 GWh example, actual power constraint and no daily reset',()=>{
  const rows=Array(40).fill(period(70,70));
  for (const [power,expected] of [[350,700],[70,700],[20,200],[0,0]]) {
    const r=simulate(rows,{...defaults,capacity:700,power},700);
    assert.equal(r.discharged,expected);
    assert.equal(r.base,700);
  }
  assert.equal(simulate([...rows,...rows],defaults,10).discharged,10);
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
    const r=simulate(sample(),{...defaults,capacity,solar:50,wind:25},initial*capacity/100);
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
  nodes.automatic.checked=true;
  nodes.metric.value='fossil';
  const pending=[];
  nodes.base.value='2025';
  nodes.week.options=[{value:'2025-01-13'},{value:'2025-04-14'}];
  const context={...engine,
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
  assert.match(nodes.limit.textContent,/empty/);
  nodes.deMode.value='event';
  nodes.deMode.onchange();
  assert.match(nodes.recovery.textContent,/20 GWh captured/);
  assert.match(nodes.comparison.textContent,/Illustrative DE event/);
  nodes.deMode.value='off';
  nodes.deMode.onchange();
  assert.equal(nodes.recovery.textContent,'');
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
  assert.equal(nodes.initial,undefined);
  nodes.mode.value='reserve'; nodes.mode.onchange();
  assert.equal(plots.energy.data.datasets[0].data[0],77.5);
  nodes.reset.onclick();
  assert.equal(plots.energy.data.datasets[0].data[0],0);
  nodes.power.value='200';nodes.capacity.value='2000';nodes.power.onchange();
  assert.equal(nodes.factor.value,'58%');
  assert.match(nodes.firm.textContent,/116 GW/);
  const remaining=nodes.remaining.textContent;
  nodes.automatic.checked=false;nodes.rating.value='80';nodes.rating.oninput();
  assert.match(nodes.firm.textContent,/160 GW/);
  assert.equal(nodes.remaining.textContent,remaining);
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

test('lead-in energy carries across midnight without double credit',()=>{
  const past=[period(-20,0),period(2,2)];
  const now=[period(10,10),period(10,10)];
  const r=dispatch(now,defaults,past);
  assert.equal(r.start,4);
  assert.equal(r.base,5);
  assert.equal(r.left,1);
  assert.equal(r.discharged,4);
  assert.equal(r.charged,0);
  assert.equal(r.trace.at(-1).soc,0);
});
test('200 GW cannot supply a deficit without energy',()=>{
  const week=Array(672).fill(period(40,30));
  const cfg={...defaults,power:200,capacity:2000};
  assert.equal(dispatch(week,cfg,week).discharged,0);
  assert.equal(dispatch(week,cfg,week,true).discharged,2000);
});

test('German curtailment can charge during deficit without increasing grid demand',()=>{
  const rows=Array.from({length:24},(_,t)=>({...period(40,30),t}));
  const cfg={...defaults,eff:92,power:200,capacity:2000,access:100,
    curtailment:new Map(rows.slice(0,16).map(row=>[row.t,5]))};
  const r=dispatch(rows,cfg);
  assert.equal(r.surplus,0);
  assert.equal(r.recovered,20);
  assert.equal(r.trace[0].shift,0);
  assert.equal(r.trace[0].after,30);
  assert.ok(Math.abs(r.discharged-18.4)<1e-8);
  assert.ok(Math.abs(r.left-(r.base-18.4))<1e-8);
  assert.equal(dispatch(rows,{...cfg,access:50}).recovered,10);
  assert.equal(dispatch(rows,{...cfg,access:0}).recovered,0);
  assert.ok(Math.abs(dispatch(rows.slice(16),cfg,rows.slice(0,16)).left-(r.left-120))<1e-8);
});
test('grid surplus uses shared charge power and space first',()=>{
  const cfg={...defaults,access:100,curtailment:new Map([[0,15]])};
  const rows=[{...period(-16,0),t:0}];
  const r=dispatch(rows,cfg);
  assert.equal(r.recovered,1);
  assert.equal(r.charged,5);
  assert.equal(r.trace[0].shift,16);
  assert.equal(dispatch(rows,cfg,[],true).recovered,0);
});
test('UTC curtailment CSV separates the two autumn hours and rejects invalid observations',()=>{
  const csv='utc,curtailed_mw\n2025-10-26T00:15:00Z,1000\n2025-10-26T01:15:00Z,2000';
  assert.deepEqual([...engine.parseCurtailment(csv).values()],[1,2]);
  for(const input of [csv.replace('01:15','00:15'),csv.replace('01:15','01:16'),csv.replace('2000','-1')])
    assert.throws(()=>engine.parseCurtailment(input));
});
