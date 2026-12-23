// node --test tests/dashboard.test.js (no database or network required)
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const html = fs.readFileSync(require.resolve('../public/index.html'), 'utf8');
const script = html.split('<script>')[1].split('</script>')[0];

const keys = ['neg_hours','avg_market_price','capture_price','capture_price_floor0','capture_rate','solar_at_neg_price_pct'];
const rows = [
  ['AT',10,20,-3,5,-15,2],
  ['BE',5,40,30,32,75,12]
].map(([country,...values]) => ({country,...Object.fromEntries(keys.map((k,i)=>[k,values[i]]))}));
const monthly = rows.map(r=>({...r, year:2025, month:1, neg_hours:r.neg_hours/2}));

async function dashboard(){
  const nodes = {}, charts = {};
  const element = id => nodes[id] ??= {
    value:'all', style:{}, classList:{toggle(){}},
    appendChild(option){ this.value = option.value; },
    addEventListener(event, fn){ this[event] = fn; }
  };
  element('year').value='2025';
  const responses = {years:{years:[2025]}, yearly:{data:rows}, monthly:{data:monthly},
                     daily:{data:[{...monthly[0],day:1}]}};
  const context = {
    document:{getElementById:element, querySelectorAll:()=>[], createElement:()=>({})},
    window:{addEventListener(){},scrollTo(){}}, location:{hash:'#dashboard'},
    Chart: class {
      constructor(canvas, config){ charts[canvas.id] = structuredClone(config.data); }
      destroy(){}
    },
    fetch: async url => ({ok:true, json:async()=>{
      if(!url.startsWith('/api/gap-bars?'))return responses[url.split('?')[0].split('/').pop()];
      const params=new URLSearchParams(url.split('?')[1]), year=Number(params.get('year'));
      const all=params.get('month')==='all';
      if(params.get('zone')==='all')return {year,codes:['BE','AT'],values:all?[26280,17520]:[2232,1488]};
      return {year,values:all?[1488,1344,1486,1440,1488,1440,1488,1488,1440,1490,1440,1488]:Array(31).fill(48)};
    }})
  };
  for(let i=1;i<=6;i++) element('c'+i).id = 'c'+i;
  await vm.runInNewContext(script,context);
  function select(id,value){
    element(id).value = value;
    return element(id).change();
  }
  return {charts,select,context,nodes};
}

function verify(charts, expected){
  keys.forEach((key,i)=>{
    if(i===3) return;
    const chart = charts['c'+(i+1)];
    const ranked = [...expected].sort((a,b)=>b[key]-a[key]);
    assert.deepEqual(chart.labels,ranked.map(r=>r.country==='AT'?'Austria':'Belgium'),key);
    assert.deepEqual(chart.datasets[0].data,ranked.map(r=>r[key]),key);
  });
}

test('initial load and return from a single zone',async()=>{
  const {charts,select,nodes} = await dashboard();
  assert.deepEqual(charts.c4.labels,['Belgium','Austria']);
  assert.deepEqual(charts.c4.datasets[0].data,[26280,17520]);
  assert.match(nodes.gapOpen.href,/residual/);
  verify(charts,rows);
  await select('zone','AT');
  assert.equal(charts.c3.labels.length,12);
  assert.deepEqual(charts.c4.datasets[0].data.slice(0,3),[1488,1344,1486]);
  assert.equal(charts.c4.datasets[0].data[9],1490);
  assert.equal(charts.c3.datasets[0].data[0],-3);
  assert.equal(nodes.s3.textContent,'€-3.00');
  await select('zone','all');
  verify(charts,rows);
});

test('month ranking and daily drill-down',async()=>{
  const {charts,select} = await dashboard();
  await select('month','1');
  verify(charts,monthly);
  assert.deepEqual(charts.c4.datasets[0].data,[2232,1488]);
  await select('zone','AT');
  assert.equal(charts.c3.labels.length,31);
  assert.equal(charts.c4.datasets[0].data[0],48);
  assert.equal(charts.c3.datasets[0].data[0],-3);
});

test('late response cannot overwrite a newer selection',async()=>{
  const {charts,select,context} = await dashboard();
  const original = context.fetch;
  let release;
  const gate = new Promise(resolve=>{ release=resolve; });
  context.fetch = async url=>{ await gate; return original(url); };
  const earlier = select('zone','all');
  context.fetch = original;
  await select('zone','BE');
  release();
  await earlier;
  assert.equal(charts.c3.labels.length,12);
  assert.equal(charts.c3.datasets[0].data[0],30);
});

test('dashboard requests only the chosen chart and skips unneeded summaries',async()=>{
  const {context,select,charts}=await dashboard();
  const calls=[];
  context.fetch=async url=>{
    calls.push(url);
    return {ok:true,json:async()=>url.includes('gap-bars')?{year:2026,codes:['AT'],values:[0]}:{data:[]}};
  };
  await select('year','2026');
  assert.equal(calls.length,2);
  assert.ok(calls.includes('/api/gap-bars?year=2026&month=all&zone=all'));
  assert.ok(calls.includes('/api/summary/yearly?year=2026'));
  await select('month','1');
  assert.ok(calls.includes('/api/gap-bars?year=2026&month=1&zone=all'));
  assert.deepEqual(charts.c4.labels,['Austria']);
  assert.deepEqual(charts.c4.datasets[0].data,[0]);
});
