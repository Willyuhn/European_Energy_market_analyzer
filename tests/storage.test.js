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

test('dashboard renders, updates controls and switches from annual to daily totals with one shared dispatch',async()=>{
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

  const pending=[];

  const rows=Array(35040).fill([50000,20000,0,500,10000]);
  rows[31*96+48]=[50000,12000,8000,500,10000];
  rows[80]=[80000,20000,0,500,10000];
  rows[31*96-1]=[0,20000,0,0,0];
  const prices=Array(35040).fill(100);
  prices[80]=120;prices[31*96+49]=120;
  const fuel={B02:8000,B04:9000,B05:3000};
  const demonstratedMW=Object.fromEntries(Array.from({length:12},(_,i)=>[i+1,fuel]));
  const context={...engine,setTimeout:fn=>{fn();return 1},clearTimeout(){},
    URLSearchParams,location:{search:'?metric=residual'},
    requestAnimationFrame:fn=>pending.push(fn),
    document:{getElementById:id=>nodes[id]},Option:class {},
    Chart:class {
      constructor(node,config){assert.equal(node.tag,'canvas'); plots[node.id]=this;this.data=config.data;this.type=config.type;this.options=config.options}
      update(){}
    },
    fetch:async url=>({ok:true,json:async()=>url==='/api/operating-year?prices=1'?{year:2025,demonstratedMW,prices,start:Date.UTC(2024,11,31,23)/1000,rows}:url==='/api/capacity'?{
      2025:{...fuel,B16:100000,B18:10000,B19:70000,B25:14000},2026:{...fuel,B16:100000,B18:10000,B19:70000,B25:20000}
    }:null})
  };
  await require('node:vm').runInNewContext(js,context);
  assert.equal(nodes.status.textContent,'ENTSO-E · DE-LU · 2025');
  assert.doesNotMatch(html,/id="mode"|Stored at start|Average stored energy/);
  assert.doesNotMatch(html,/Gross trading margin|id="peakCards"|id="bessSaving"/);
  assert.equal(nodes.backupBefore.textContent,'10.00 GW');
  assert.equal(+nodes.capacity.value,40);
  assert.doesNotMatch(html,/Highest fossil output in each month|Up to one cycle per day|hoursLink|2 h assumption|id="source"|at rated power/);
  assert.equal(nodes.powerTotal,undefined);
  assert.equal(+nodes.offline.value,33);
  assert.match(nodes.online.textContent,/67% of the installed fleet available for day-ahead trading/);
  assert.equal(nodes.availablePower.textContent,'13.4 GW / 26.8 GWh available');
  nodes.capacity.value='80';
  for(const [offline,online] of [
    [20,'16 GW / 64 GWh available'],
    [100,'0 GW / 0 GWh available'],
    [0,'20 GW / 80 GWh available']
  ]){
    nodes.offline.value=String(offline);nodes.offline.oninput();pending.shift()();
    assert.equal(nodes.availablePower.textContent,online);
    assert.ok(nodes.online.textContent.startsWith((100-offline)+'%'));
    assert.equal(nodes.backupBefore.textContent,'10.00 GW');
    assert.equal(nodes.backupAfter.textContent,nodes.yearPeak.textContent);
    if(offline===100)assert.equal(nodes.backupAfter.textContent,'10.00 GW');
  }
  assert.doesNotMatch(html,/Capacity market comparison|Capacity credit factor|ratingBox|compareCredit/);
  nodes.month.value='2';nodes.month.onchange();
  assert.deepEqual(Object.keys(plots).sort(),['backupChart','durationCurve','timeline']);
  assert.doesNotMatch(html,/pricePlot|peakCurve|peakProfile|bandMode|#bands|bandRows/);
  assert.equal(nodes.timePanel.hidden,false);
  assert.equal(nodes.backupPanel.hidden,true);
  const t=plots.timeline.data;
  assert.equal(t.labels.length,28*96);
  assert.equal(t.datasets[2].fill.target,1);
  assert.notEqual(t.datasets[2].fill.above,t.datasets[2].fill.below);
  assert.equal(t.datasets[1].fill,0);
  nodes.focusDay.value='w8';nodes.focusDay.onchange();
  assert.equal(t.labels.length,7*96);
  nodes.focusDay.value='all';nodes.focusDay.onchange();
  const shift=t.datasets[2].data.map((v,i)=>v-t.datasets[1].data[i]);
  for(const [key,sign] of [['chargeKey',1],['dischargeKey',-1]]){
    const value=shift.reduce((sum,v)=>sum+Math.max(0,v*sign)/4,0);
    assert.ok(nodes[key].textContent.endsWith(new Intl.NumberFormat('en-GB',{maximumFractionDigits:1}).format(value)+' GWh'));
  }
  assert.equal(t.datasets[0].data[48],30);
  nodes.solar.value='200';nodes.solar.oninput();pending.shift()();
  assert.equal(t.datasets[1].data[48],18);
  nodes.wind.value='160';nodes.wind.oninput();pending.shift()();
  assert.equal(t.datasets[1].data[48],10);
  assert.equal(t.datasets[0].data[48],30);
  nodes.solar.value='100';nodes.solar.oninput();pending.shift()();
  assert.ok(t.datasets[2].data[48]>=22);
  assert.ok(t.datasets[2].data[49]<30);
  nodes.wind.value='400';nodes.wind.oninput();pending.shift()();
  assert.equal(t.datasets[1].data[48],-2);
  assert.ok(t.datasets[2].data[48]>=-2);
  assert.ok(t.datasets[2].data[49]<30);
  nodes.reset.onclick();
  for(const [month,day,count] of [['3','30',92],['10','26',100]]){
    nodes.month.value=month;nodes.month.onchange();
    nodes.focusDay.value=day;nodes.focusDay.onchange();
    assert.equal(t.labels.length,count);
    assert.equal(new Set(t.labels).size,count);
  }
  nodes.month.value='2';nodes.month.onchange();
  assert.equal(t.labels.length,28*96);
  nodes.power.value='0';nodes.power.onchange();
  assert.equal(nodes.capacityTotal.textContent,'—');
  nodes.month.value='all';nodes.reset.onclick();
  assert.ok(plots.durationCurve);
  assert.equal(nodes.timePanel.hidden,true);
  assert.equal(nodes.backupPanel.hidden,false);
  assert.equal(plots.backupChart.type,'bar');
  const bars=plots.backupChart.data;
  assert.equal(bars.labels.length,12);
  for(const [i,id] of ['backupBefore','backupAfter'].entries()){
    assert.equal(nodes[id].textContent,Math.max(...bars.datasets[i].data).toFixed(2)+' GW');
  }
  context.plotBackup([{month:1,index:3,fossil:20},{month:1,index:4,fossil:12},
    {month:2,index:5,fossil:9},{month:3,index:6,fossil:42}],{start:3,fossil:[4,15,0,NaN]});
  assert.deepEqual([...bars.datasets[0].data.slice(0,3)],[20,9,null]);
  assert.deepEqual([...bars.datasets[1].data.slice(0,3)],[15,0,null]);
  nodes.solar.value='500';nodes.solar.onchange();
  assert.equal(bars.datasets[0].data[2],10);
  assert.equal(bars.datasets[1].data[2],0);
  assert.doesNotMatch(html,/peakFlow|Avg\. buy|Avg\. sell/);
  assert.match(nodes.totalSaving.textContent,/GWh/);
  assert.match(nodes.remaining.textContent,/GWh/);
  nodes.threshold.value='9';nodes.threshold.oninput();
  assert.match(nodes.thresholdHours.textContent,/ h$/);
  assert.doesNotMatch(html,/largeCase|400 GW × 10 h|Offline units/);
  nodes.power.value='100';nodes.capacity.value='200';nodes.capacity.onchange();
  assert.equal(nodes.capacityTotal.textContent,'2 h');
  const expected=bars.datasets[1].data[1].toFixed(2)+' GW';
  plots.backupChart.options.onClick(null,[{index:1}]);
  assert.equal(nodes.month.value,'2');
  assert.equal(nodes.timePanel.hidden,false);
  assert.equal(nodes.backupPanel.hidden,true);
  assert.equal(nodes.backupAfter.textContent,expected);
  assert.equal(nodes.solar.value,'500');
  assert.equal(nodes.power.value,'100');
  assert.equal(nodes.capacity.value,'200');
  nodes.month.value='all';
  nodes.offline.value='0';
  nodes.reset.onclick();
  assert.equal(+nodes.offline.value,33);
  assert.equal(nodes.availablePower.textContent,'13.4 GW / 26.8 GWh available');
  nodes.month.value='3';nodes.month.onchange();
  assert.equal(t.labels.length,743*4);
  nodes.month.value='10';nodes.month.onchange();
  assert.equal(t.labels.length,745*4);
  nodes.solar.value='5'; nodes.solar.oninput();
  nodes.solar.value='110'; nodes.solar.oninput();
  assert.equal(pending.length,1);
  pending.shift()();
  assert.equal(t.datasets[1].data[0],28);
  assert.match(nodes.solarTotal.textContent,/\+10.00 GW/);
  nodes.month.value='6';nodes.month.onchange();
  const values=()=>['solar','wind','power','capacity'].map(k=>+nodes[k].value);
  assert.deepEqual(values(),[100,80,17,34]);
  assert.equal(t.datasets[1].data[0],t.datasets[0].data[0]);
  for(const k of ['solar','wind','power']){
    assert.match(html,new RegExp("'"+k+"','Total [^']+','GW',0,500,"));
    nodes[k].value='500';
  }
  nodes.capacity.value='5000';nodes.capacity.onchange();
  assert.equal(nodes.capacityTotal.textContent,'10 h');
  nodes.reset.onclick();
  assert.deepEqual(values(),[100,80,17,34]);
  nodes.month.value='all';nodes.month.onchange();
  assert.deepEqual(values(),[100,80,20,40]);
  require('node:vm').runInNewContext('startFleet=fleet({B16:86951.58,B18:9215,B19:63403.17,B25:11009});endFleet=fleet({B16:104029.51,B18:9226.42,B19:67922.93,B25:14025.81})',context);
  nodes.month.value='6';nodes.month.onchange();
  assert.deepEqual(values(),[95.49,74.88,12.52,25.04]);
  nodes.month.value='12';nodes.month.onchange();
  assert.deepEqual(values(),[104.03,77.15,14.03,28.06]);
  const draw=(rows,net)=>context.renderFossil(rows,{start:0,fossil:rows.map((r,i)=>engine.fossilEstimate(r,net[i]))},'Jun 2025');
  const input=[{index:0,fossil:20,residual:70,gap:50},{index:1,fossil:8,residual:30,gap:25},
    {index:2,fossil:99,residual:100,gap:null}];
  draw(input,[55,34,100]);
  assert.equal(nodes.backupBefore.textContent,'20.00 GW');
  assert.equal(nodes.backupAfter.textContent,'12.00 GW');
  assert.equal(nodes.totalSaving.textContent,'2.8 GWh');
  assert.equal(nodes.remaining.textContent,'4.3 GWh');
  draw(input,[80,30,100]);
  assert.equal(nodes.totalSaving.textContent,'-2.5 GWh');
  assert.equal(nodes.backupAfter.textContent,'30.00 GW');
  draw([],[]);
  for(const id of ['backupBefore','backupAfter','totalSaving','remaining'])assert.equal(nodes[id].textContent,'—');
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

test('one daily cycle, balanced energy, no borrowing or discharge into surplus',()=>{
  const sizes=[96,92,100,96];
  const slots=sizes.flatMap((n,day)=>Array.from({length:n},()=>({day})));
  const load=slots.map((_,i)=>15+40*Math.cos(i/6));
  for(const [p,c,e] of [[20,4,.9],[400,4000,.92],[0,30,1],[10,0,.8]]){
    const {net,soc}=engine.levelDispatch(load,slots,p,c,e);
    let i=0;
    for(const n of sizes){
      let delivered=0;
      for(let j=0;j<n;j++,i++){
        const d=net[i]-load[i];
        delivered+=Math.max(0,-d)/4;
        assert.ok(Math.abs(d)<=p+1e-7);
        assert.ok(soc[i]>=-1e-7&&soc[i]<=c+1e-7);
        assert.ok(Math.abs(soc[i]+d*(d>0?e:1)/4-soc[i+1])<1e-7);
        assert.ok(net[i]>=Math.min(0,load[i])-1e-7);
      }
      assert.ok(soc[i]<1e-6&&delivered<=c+1e-6);
    }
  }
});
test('midday surplus shifts to evening even below annual peak, flat days stay idle',()=>{
  const run=a=>engine.levelDispatch(a,a.map(()=>({day:1})),40,5,1);
  assert.deepEqual([...run([4,4,4]).net],[4,4,4]);
  assert.deepEqual([...run([30,0]).net],[30,0]);
  const {net}=run([-20,-20,30,30]);
  for(let i=0;i<4;i++)assert.ok(Math.abs(net[i]-[-10,-10,20,20][i])<1e-6);
});
test('fossil balance counts charging, surplus absorption and bounded displacement',()=>{
  const r={fossil:6,residual:10,gap:5};
  assert.equal(engine.fossilEstimate(r,13),9);
  assert.equal(engine.fossilEstimate(r,7),3);
  assert.equal(engine.fossilEstimate({...r,gap:-5},13),6);
  assert.equal(engine.fossilEstimate({...r,fossil:1},0),0);
  assert.equal(engine.fossilEstimate({...r,gap:null},0),null);
});

test('day-ahead arbitrage respects chronology, efficiency, missing and negative prices',()=>{
  const run=(prices,eff=.9,load=[-10,10])=>engine.priceDispatch(load,prices.map(price=>({price,day:1})),4,1,eff);
  for(const prices of [[100,105],[200,10],[null,200],[-30,null]])
    assert.deepEqual([...run(prices).net],[-10,10]);
  const r=run([-30,120]);
  assert.deepEqual([...r.net],[-6,6.4]);
  assert.ok(Math.abs(r.cash[0]+r.cash[1]-138000)<1e-6);
  assert.deepEqual([...run([0,0,120],1,[-10,-10,10]).net],[-8,-8,6]);
  assert.deepEqual([...run([10,90,0,50],1,[-10,10,-10,10]).net],[-6,6,-10,10]);
});
test('500 GW cannot charge from positive load or cross zero even at negative prices',()=>{
  const run=(load,prices,c=5000)=>engine.priceDispatch(load,prices.map(price=>({price,day:1})),500,c,1);
  assert.deepEqual([...run([10,0,50],[-90,-50,120]).net],[10,0,50]);
  assert.deepEqual([...run([1,-3,-9,40],[-200,0,0,80]).net],[1,0,0,28]);
  assert.deepEqual([...run([-3,-9,40],[0,0,80],1.5).net],[-1.5,-4.5,34]);
  assert.deepEqual([...run([-2,-7,40],[5,-5,80],1).net],[-2,-3,36]);
});
test('price dispatch respects quarter-hourly surplus, power, losses and one daily cycle',()=>{
  const rows=Array.from({length:35040},(_,i)=>({day:Math.floor(i/96),price:45+85*Math.sin(i/8)}));
  for(const [p,c,e] of [[500,750,.92],[20,80,.92],[400,4000,.92],[5,1,.6],[0,2,1]]){
    const load=rows.map((_,i)=>20+65*Math.cos(i/15));
    const r=engine.priceDispatch(load,rows,p,c,e);
    assert.ok(r.peak<=r.before);
    let sum=0;
    for(let i=0;i<rows.length;i++){
      const delta=r.net[i]-load[i];
      if(delta>0)assert.ok(load[i]<0&&r.net[i]<=0);
      assert.ok(Math.abs(r.soc[i+1]-r.soc[i]-delta*(delta>0?e:1)/4)<1e-7);
      assert.ok(Math.abs(delta)<=p+1e-8);
      assert.ok(r.soc[i]>=-1e-7&&r.soc[i]<=c+1e-7);
      sum+=Math.max(0,-delta)/4;
      if(i%96===95){
        assert.ok(sum<=c+1e-7&&Math.abs(r.soc[i+1])<1e-7);
        sum=0;
      }
    }
  }
});
test('DE-LU grid uses UTC timestamps, preserves zero and leaves price gaps empty',()=>{
  const {priceGrid}=require('../preview.js');
  const grid=priceGrid([
    {dt:'2024-12-31 23:00:00',price:'-14.4',res:'PT60M'},
    {dt:'2024-12-31 23:15:00',price:'0',res:'PT15M'},
    {dt:'2025-01-01 00:00:00',price:null,res:'PT15M'},
    {dt:'2025-01-01 00:30:00',price:'42.01',res:'PT15M'}]);
  assert.deepEqual(grid.values.slice(0,7),[-14.4,0,-14.4,-14.4,null,null,42.01]);
});

test('500 GW / 750 GWh buys only the 30 GW surplus and sells at the highest later price',()=>{
  const profile=[15,-30,20,45];
  const slots=[-200,-10,50,150].map(price=>({day:1,month:6,price}));
  const r=engine.priceDispatch(profile,slots,500,750,.92);
  assert.deepEqual([...r.net].slice(0,3),[15,0,20]);
  assert.ok(Math.abs(r.net[3]-17.4)<1e-8);
  assert.ok(Math.abs(r.soc[2]-6.9)<1e-8);
  for(const [i,residual] of profile.entries()){
    const row={residual,gap:residual-4,fossil:Math.max(0,residual-4)};
    assert.ok(engine.fossilEstimate(row,r.net[i])<=row.fossil);
  }
  slots[2].price=160;
  const shifted=engine.priceDispatch([15,-30,40,45],slots,500,750,.92);
  assert.ok(Math.abs(shifted.net[2]-12.4)<1e-8);
  assert.equal(shifted.net[3],45);
});

test('thermal envelope caps each monthly fuel by interpolated A68 nameplate',()=>{
  const annual={2025:{B02:11000,B04:12000,B05:8000},2026:{B02:11000,B04:9600,B05:8000}};
  const x=engine.fleetEnvelope(annual,{1:{B02:8000,B04:13000,B05:6000}});
  assert.equal(x[1].available,25.9);
  assert.equal(x[1].installed,30.9);
  assert.equal(x[2],undefined);
});

test('isotonic stack pools inversions, anchors actual prices and excludes holdout days',()=>{
  const rows=[0,5,10,15].map((residual,i)=>({residual,price:[0,70,50,100][i],month:1,day:1,fossil:10}));
  const val={month:1,day:18,residual:10,price:160,fossil:8};
  const v=engine.calibrateMarket([...rows,val],{},{}).validation;
  assert.equal(v.n,1);
  assert.equal(v.mae,100);
  const curve=engine.fitStack(rows);
  for(const x of rows){
    assert.equal(engine.marginalPrice(curve,x,x.residual),x.price);
    for(let i=-5;i<25;i++)assert.ok(engine.marginalPrice(curve,x,i)<=engine.marginalPrice(curve,x,i+1));
  }
});

test('winter trade permits thermal charging, price feedback stops it before the physical ceiling',()=>{
  const slots=[{day:1,month:11,residual:30,fossil:15,price:60},{day:1,month:11,residual:60,fossil:45,price:120}];
  const run=(slope,power=500,capacity=750)=>engine.marketDispatch([30,60],slots,power,capacity,.92,
    {limits:{11:{available:50}},curve:q=>q*slope});
  const r=run(2);
  assert.ok(r.fossil[0]>15&&r.fossil[0]<30);
  assert.ok(r.fossil[1]<45&&r.net[1]>0);
  assert.ok(r.price[0]>60&&r.price[1]<120&&r.price[0]<=.92*r.price[1]);
  assert.ok(r.fossil[0]+r.fossil[1]>60);
  assert.ok(Math.abs(r.soc[2])<1e-8);
  assert.ok(run(4).net[0]<r.net[0]);
  assert.equal(run(2,0).net[0],30);
  assert.ok(run(2,500,1).soc[1]<=1.000001);
  slots[0].price=null;
  assert.deepEqual([...run(2).net],[30,60]);
});

test('absorb surplus before fuel, bound thermal generation and surface shortfalls',()=>{
  const slots=[{day:1,month:1,residual:-10,fossil:4,price:-50},{day:1,month:1,residual:50,fossil:25,price:200}];
  const run=(profile,power)=>engine.marketDispatch(profile,slots,power,750,.92,{limits:{1:{available:27}},curve:()=>80});
  assert.equal(run([-10,50],5).fossil[0],4);
  const large=run([-10,50],500);
  assert.ok(large.fossil[0]<=25.00001&&large.net[1]>=0);
  const shortage=run([-10,70],0);
  assert.equal(shortage.fossil[1],27);
  assert.equal(shortage.shortfall[1],18);
});

test('large BESS respects daily peaks, thermal envelope, price spreads and energy conservation',()=>{
  for(const count of [92,96,100]){
    const slots=Array.from({length:count},(_,i)=>({month:3,day:1,residual:30+20*Math.sin(i/8),fossil:20+14*Math.cos(i/6),price:80+110*Math.sin(i/7)}));
    const profile=slots.map((x,i)=>x.residual-40*Math.abs(Math.sin(i/10)));
    const need=slots.map((x,i)=>Math.max(0,x.fossil+profile[i]-x.residual));
    const r=engine.marketDispatch(profile,slots,500,750,.92,{limits:{3:{available:35}},curve:q=>2*q+20});
    assert.ok(Math.max(...r.net)<=Math.max(...profile)+1e-8);
    assert.ok(Math.max(...r.fossil)<=Math.max(...need)+1e-8);
    const buy=[],sell=[];
    let energy=0;
    for(const [i,v] of r.net.entries()){
      const d=v-profile[i];
      if(d>1e-7){buy.push(r.price[i]/.92)}
      if(d< -1e-7){assert.ok(v>=-1e-8);sell.push(r.price[i])}
      energy+=d*(d>0?.92:1)/4;
      assert.ok(Math.abs(energy-r.soc[i+1])<1e-6&&energy>=-1e-6&&energy<=750.000001);
    }
    assert.ok(buy.length&&sell.length&&r.cash.reduce((a,b)=>a+b,0)>0);
    assert.ok(Math.abs(energy)<1e-6);
  }
});

test('browser worker returns the selected month only and returns transferable series',()=>{
  const fs=require('node:fs'),vm=require('node:vm');
  class WorkerGlobalScope{}
  const self=new WorkerGlobalScope();
  let output;
  self.postMessage=(data,transfer)=>{output=structuredClone(data,{transfer})};
  vm.runInNewContext(fs.readFileSync(require.resolve('../public/storage.js'),'utf8'),{WorkerGlobalScope,self});
  const fuel={B02:10000,B04:30000,B05:10000};
  const slots=[1,2,3].flatMap(month=>[10,40].map(residual=>({
    day:1,month,residual,solar:0,wind:0,price:2*residual,fossil:residual
  })));
  const cfg={power:500,capacity:750,eff:92,solar:1,wind:1,historical:{solar:1,wind:1}};
  self.onmessage({data:{slots,annual:{2025:fuel,2026:fuel},demonstrated:{1:fuel,2:fuel,3:fuel}}});
  self.onmessage({data:{cfg,start:2,end:4}});
  assert.equal(output.net.length,2);
  assert.ok(output.net[0]>10&&output.net[1]<40);
  assert.equal(output.soc,undefined);
  self.onmessage({data:{cfg:{...cfg,power:0},start:0,end:6}});
  assert.deepEqual([...output.net],[10,40,10,40,10,40]);
});

test('rolling plan banks surplus across months, defers sales and respects seven-day horizon',()=>{
  const market={limits:{1:{available:40},2:{available:40}},curve:(q,m)=>m===1?0:q>40?250:10};
  const rows=Array.from({length:8},(_,i)=>({month:i?2:1,day:i||31,wind:0,solar:0,
    residual:i===7?80:i?40:-40,fossil:i?6:0,price:i===0?-10:i===4?160:i===7?250:0}));
  const cfg={power:40,capacity:8,eff:80,solar:1,wind:1,historical:{solar:1,wind:1}};
  const r=engine.scenario(rows,cfg,market);
  assert.ok(Math.abs(r.soc[1]-8)<1e-8);
  assert.ok(Math.abs(r.soc[4]-8)<1e-8);
  assert.ok(Math.abs(r.net[7]-48)<1e-8);
  assert.equal(r.fossil[7],0);
  assert.ok(Math.abs(r.soc[8])<1e-8);
  const feb=engine.scenarioWindow(rows,cfg,market,1,8);
  assert.deepEqual(feb.net,r.net.slice(1));
  assert.deepEqual(feb.fossil,r.fossil.slice(1));
  assert.equal(feb.soc,undefined);
  rows.slice(1,7).forEach(x=>x.price=null);
  assert.equal(engine.scenario(rows,cfg,market).soc[1],0);
});

test('month-specific denominators preserve actual output and scale to absolute GW',()=>{
  const fuel={B02:10000,B04:30000,B05:10000,B18:10000,B19:40000,B16:90000};
  const slots=[1,12].map(month=>({month,day:1,residual:20,solar:10,wind:10,fossil:8,price:50}));
  const market=engine.calibrateMarket(slots,{2025:fuel,2026:{...fuel,B16:102000,B19:52000}},{1:fuel,12:fuel});
  const cfg={power:0,capacity:0,eff:92,solar:102,wind:62,historical:{solar:102,wind:62}};
  const base=engine.scenario(slots,cfg,market);
  assert.deepEqual([...base.profile],[20,20]);
  assert.deepEqual([...base.fossil],[8,8]);
  const r=engine.scenario(slots,{...cfg,solar:500,wind:300},market);
  assert.deepEqual([...r.solar],[5000/91,5000/102]);
  assert.deepEqual([...r.wind],[3000/51,3000/62]);
  assert.deepEqual([...r.fossil],[0,0]);
});

test('rolling trades conserve energy and limit both daily throughputs on short and long days',()=>{
  const market={limits:{3:{available:50}},curve:q=>q};
  for(const capacity of [2,35,750,4000]){
    const slots=[92,96,100,96,96,96,96,96,96].flatMap((n,day)=>Array.from({length:n},(_,i)=>({
      day,month:3,residual:25+50*Math.cos(i/6+day),fossil:25,price:50+120*Math.sin(i/4+day)
    })));
    const r=engine.marketDispatch(slots.map(x=>x.residual),slots,500,capacity,.92,market);
    let buy=0,sell=0;
    for(const [i,x] of slots.entries()){
      if(x.day!==slots[i-1]?.day)buy=sell=0;
      const delta=r.net[i]-x.residual;
      buy+=Math.max(0,delta)*.92/4;sell+=Math.max(0,-delta)/4;
      assert.ok(Math.max(buy,sell)<=capacity+1e-6);
      assert.ok(r.soc[i+1]>=-1e-6&&r.soc[i+1]<=capacity+1e-6);
      assert.ok(Math.abs(r.soc[i+1]-r.soc[i]-delta*(delta>0?.92:1)/4)<1e-6);
    }
  }
});
