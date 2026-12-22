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

test('dashboard renders, updates controls and switches from annual to daily totals with continuous charge',async()=>{
  const nodes={}, plots={};
  function insert(text){
    for(const [,tag,id,attrs] of text.matchAll(/<(\w+)[^>]* id="([^"]+)"([^>]*)>/g)){
      assert.ok(!nodes[id], 'duplicate id '+id);
      nodes[id]={id,tag,style:{},insertAdjacentHTML:(_,html)=>insert(html),add(){},
        value:attrs.match(/value="([^"]+)"/)?.[1],selectedOptions:[{textContent:"Fossil generation"}]};
    }
  }
  insert(html.split('<script>')[0]);
  nodes.month.value='all';
  nodes.mode.value='peak';
  nodes.metric.value='fossil';
  const pending=[];
  nodes.base.value='2025';
  const rows=Array(35040).fill([50000,20000,0,500,10000]);
  rows[31*96-1]=[0,20000,0,0,0];
  const context={...engine,setTimeout:fn=>{fn();return 1},clearTimeout(){},
    URLSearchParams,location:{search:'?metric=residual'},
    requestAnimationFrame:fn=>pending.push(fn),
    document:{getElementById:id=>nodes[id]},Option:class {},
    Chart:class {
      constructor(node,config){assert.equal(node.tag,'canvas'); plots[node.id]=this;this.data=config.data}
      update(){}
    },
    fetch:async url=>({ok:true,json:async()=>url==='/api/operating-year'?{year:2025,start:Date.UTC(2024,11,31,23)/1000,rows}:url==='/api/capacity'?{
      2025:{B16:100000,B18:10000,B19:70000},2026:{B16:110000,B18:11000,B19:75000,B25:14000}
    }:null})
  };
  await require('node:vm').runInNewContext(js,context);
  assert.equal(nodes.status.textContent,'ENTSO-E · DE-LU · 2025');
  assert.equal(nodes.peakView.hidden,false);
  assert.equal(nodes.metrics.hidden,true);
  assert.equal(plots.peakCurve.data.datasets.length,4);
  assert.equal(plots.peakProfile.data.labels.length,12);
  assert.equal(nodes.peakHistory.textContent,'30.00 GW');
  assert.match(nodes.bandRows.innerHTML,/20–30/);
  const old=nodes.peakLeft.textContent;
  nodes.rating.value='65';nodes.rating.oninput();
  assert.equal(nodes.factor.value,'65%');
  assert.equal(nodes.peakLeft.textContent,old);
  nodes.month.value='2';nodes.month.onchange();
  assert.equal(plots.peakProfile.data.labels.length,28);
  nodes.bandMode.value='full';nodes.bandMode.onchange();
  assert.match(nodes.bandRows.innerHTML,/672 h/);
  nodes.power.value='0';nodes.power.onchange();
  assert.equal(nodes.computed.textContent,'—');
  nodes.month.value='all';nodes.reset.onclick();
  nodes.mode.value='fossil';nodes.mode.onchange();
  assert.equal(nodes.peakView.hidden,true);
  assert.equal(nodes.metrics.hidden,false);
  assert.doesNotMatch(html,/ELCC|reliability guarantee|StromVKG|Annex 4|id="week"/i);
  assert.equal(plots.powerPlot.data.labels.length,12);
  assert.equal(nodes.hoursOn.textContent,'8,759.5 h');
  assert.equal(nodes.thresholdHours.textContent,'0 h');
  nodes.threshold.value='9';nodes.threshold.oninput();
  assert.equal(nodes.thresholdHours.textContent,'8,759.25 h');
  nodes.largeCase.onclick();
  assert.equal(nodes.duration.textContent,'10 h at rated power');
  const remaining=nodes.remaining.textContent;
  for(const factor of [0,40,100]){
    nodes.rating.value=factor;nodes.rating.oninput();
    assert.equal(nodes.firm.textContent,'400 GW × '+factor+'% = '+factor*4+' GW credited');
    assert.equal(nodes.remaining.textContent,remaining);
  }
  nodes.reset.onclick();
  assert.equal(nodes.metric.value,'residual');
  const feb=plots.powerPlot.data.datasets[1].data[1];
  nodes.month.value='2';nodes.month.onchange();
  assert.equal(plots.powerPlot.data.labels.length,28);
  assert.match(nodes.cycles.textContent,/4.6 GWh at start/);
  assert.equal(plots.powerPlot.data.datasets[1].data.reduce((a,b)=>a+b),feb);
  nodes.month.value='3';nodes.month.onchange();
  assert.equal(plots.powerPlot.data.datasets[0].data.reduce((a,b)=>a+b),30*743);
  nodes.month.value='10';nodes.month.onchange();
  assert.equal(plots.powerPlot.data.datasets[0].data.reduce((a,b)=>a+b),30*745);
  nodes.solar.value='5'; nodes.solar.oninput();
  nodes.solar.value='10'; nodes.solar.oninput();
  assert.equal(pending.length,1);
  pending.shift()();
  assert.equal(plots.powerPlot.data.datasets[1].data[0],28*24);
  assert.match(nodes.solarTotal.textContent,/110.00 GW/);
  nodes.base.value='2026';nodes.base.onchange();
  assert.match(nodes.solarTotal.textContent,/120.00 GW/);
  assert.match(nodes.source.textContent,/14.00 GW/);
  assert.equal(plots.powerPlot.data.datasets[1].data[0],26*24);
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

test('peak shaving needs recharge and respects power, capacity and losses',()=>{
  const peak=engine.backupPeak;
  const close=(a,b)=>assert.ok(Math.abs(a-b)<1e-6);
  close(peak([10,10],200,2000,.92),10);
  close(peak([0,10],10,10,1),5);
  close(peak([10,0],10,10,1),5);
  close(peak([10,0],10,10,.92),10/1.92);
  close(peak([10,0],2,10,1),8);
  close(peak([10,0],10,.25,1),9);
  close(peak([10,0],10,0,1),10);
});

test('annual hours measure duration, peak and energy separately',()=>{
  const {hours,peak,energy,equivalent,top,covered}=engine.yearStats([0,5,10,5].map(v=>period(v,v)),defaults);
  assert.equal(covered,1);
  assert.equal(hours(),.75);
  assert.equal(hours(5),.25);
  assert.equal(top,.25);
  assert.equal(peak,10);
  assert.equal(energy,5);
  assert.equal(equivalent,.5);
});
test('annual series excludes gaps and keeps charge between months',()=>{
  const rows=engine.yearRows([[0,10000,0,0,0],[null,0,0,0,null],[5000,0,0,0,5000],[5000,0,0,null,5000]]);
  const r=engine.yearStats(rows,{...defaults,eff:100});
  assert.equal(r.unknown,1);
  assert.equal(r.partial,1);
  assert.equal(r.hours(),0);
  assert.equal(r.equivalent,0);
  assert.equal(r.covered,.75);
});
test('no free battery refill for the 400 GW / 4 TWh example',()=>{
  const r=engine.yearStats(Array(35040).fill(period(10,10)),{...defaults,power:400,capacity:4000});
  assert.equal(r.hours(),8760);
  assert.equal(r.energy,87600);
});

test('grid charging cuts peak with positive load in every interval, including across year end',()=>{
  const r=engine.peakDispatch([60,20],20,5,1);
  assert.ok(Math.abs(r.peak-40)<1e-7);
  assert.ok(Math.abs(r.factor-100)<1e-7);
  assert.deepEqual([...r.soc],[5,0,5]);
  assert.deepEqual([...r.net],[40,40]);
  assert.equal(engine.peakDispatch([10,10],400,4000,.92).reduction,0);
  assert.equal(engine.peakDispatch([-10,-5],5,5,.9).factor,0);
  assert.equal(engine.peakDispatch([60,20],0,5,.9).factor,null);
  assert.equal(engine.peakDispatch([60,20],20,0,.9).factor,0);
});
test('cyclic energy balance, minimum discharge, losses, power and inventory limits',()=>{
  for(const [p,c,e] of [[400,4000,.92],[2,8,.7],[50,3,1],[25,45,.85]]){
    const load=Array.from({length:35040},(_,i)=>22+27*Math.cos(i/17)+15*Math.sin(i/610));
    const r=engine.peakDispatch(load,p,c,e);
    let charged=0,delivered=0;
    for(let i=0;i<load.length;i++){
      const delta=r.net[i]-load[i];
      charged+=Math.max(0,delta)/4;
      delivered+=Math.max(0,-delta)/4;
      assert.ok(Math.abs(delta)<=p+1e-7);
      assert.ok(r.soc[i]>=0&&r.soc[i]<=c);
      assert.ok(Math.abs(Math.max(0,-delta)-Math.max(0,load[i]-r.peak))<1e-7);
    }
    assert.ok(Math.abs(r.soc[0]-r.soc.at(-1))<1e-7);
    assert.ok(Math.abs(charged*e-delivered)<1e-6);
    assert.ok(r.factor>=0&&r.factor<=100+1e-6);
  }
});
test('band boundaries count strict exceedance and partial utilisation separately',()=>{
  const bands=engine.capacityBands([[-2,0,10,15,20]]);
  assert.equal(bands.length,2);
  assert.deepEqual(bands[0].values[0],{hours:.75,fullHours:.75});
  assert.deepEqual(bands[1].values[0],{hours:.5,fullHours:.375});
});
