// One national aggregate per UTC quarter-hour. Missing records stay unknown.
function parseCurtailment(text){
  const [header,...lines]=text.trim().split(/\r?\n/);
  if(header!=='utc,curtailed_mw'||!lines.length)throw Error('Use utc,curtailed_mw as the header.');
  const values=new Map();
  for(const line of lines){
    const [stamp,mw,...extra]=line.trim().split(',');
    const time=Date.parse(stamp);
    if(extra.length||!/^\d{4}-\d\d-\d\dT\d\d:(00|15|30|45):00Z$/.test(stamp)||
       !Number.isFinite(time)||new Date(time).toISOString()!==stamp.replace('Z','.000Z')||
       !/^\d+(\.\d+)?$/.test(mw)||!Number.isFinite(+mw)||values.has(time))
      throw Error('Check UTC intervals, non-negative MW and duplicate timestamps.');
    values.set(time,Number(mw)/1000);
  }
  return values;
}
function fleet(record) {
  if(!(record?.B16>0 && record.B18>0 && record.B19>0))return null;
  return {solar:record.B16/1000,wind:(record.B18+record.B19)/1000,
    storage:Number.isFinite(record.B25)?record.B25/1000:null};
}
function simulate(rows, cfg, startGWh=0) {
  const solarScale=(cfg.base.solar+cfg.solar)/cfg.historical.solar-1;
  const windScale=(cfg.base.wind+cfg.wind)/cfg.historical.wind-1;
  let soc=Math.min(cfg.capacity,Math.max(0,startGWh));
  const result={start:soc,curtailed:0,recovered:0,surplus:0,base:0,direct:0,discharged:0,charged:0,left:0,peak:0,positive:0,trace:[]};
  for(const r of rows){
    const extra=solarScale*r.solar+windScale*r.wind;
    const direct=r.gap==null ? 0 : Math.min(r.fossil,extra,Math.max(0,r.gap));
    const remaining=r.fossil-direct;
    const surplus=r.gap==null ? 0 : Math.max(0,extra-r.gap);
    // Already dispatched renewable surplus takes priority. Curtailment is
    // additional generation behind a constraint and never serves load directly.
    const potential=cfg.curtailment?.get(r.t)??0;
    const available=potential*(cfg.access??0)/100;
    const limit=Math.min(cfg.power,(cfg.capacity-soc)*4/(cfg.eff/100));
    const fromGrid=Math.min(limit,surplus);
    const recovered=Math.min(limit-fromGrid,available);
    const charge=fromGrid+recovered;
    result.curtailed+=potential/4;
    result.recovered+=recovered/4;
    const discharge=surplus>0 || recovered>0 ? 0 : Math.min(cfg.power,remaining,soc*4);
    soc=Math.max(0,Math.min(cfg.capacity,soc+(charge*cfg.eff/100-discharge)/4));
    result.surplus+=surplus/4;
    result.base+=r.fossil/4;
    result.direct+=direct/4;
    result.discharged+=discharge/4;
    result.charged+=charge/4;
    result.left+=(remaining-discharge)/4;
    result.peak=Math.max(result.peak,remaining-discharge);
    result.positive+=Math.max(0,r.gap??0)/4;
    result.trace.push({fossil:r.fossil,residual:r.residual,gap:r.gap,soc,after:remaining-discharge,shift:fromGrid-discharge,recovered,extra});
  }
  return result;
}
function decode({series,start}) {
  const relevant=['load','B01','B02','B03','B04','B05','B06','B07','B08','B09','B11','B12','B13','B15','B16','B18','B19'];
  return series.load.map((mw,i)=>{
    const t=(start+i*900)*1000;
    const holes=relevant.filter(k=>series[k]&&!Number.isFinite(series[k][i]));
    if(holes.some(k=>!['B01','B09','B11','B12','B13','B15'].includes(k)))return {t,missing:true};
    const sum=(...keys)=>keys.reduce((s,k)=>s+(series[k]?.[i]??0),0)/1000;
    const wind=sum('B18','B19'), solar=sum('B16'), residual=mw/1000-wind-solar;
    return {t,wind,solar,residual,holes,gap:holes.length?null:residual-sum('B01','B09','B11','B12','B13','B15'),
      fossil:sum('B02','B03','B04','B05','B06','B07','B08')};
  });
}
function sample(){
  return Array.from({length:672},(_,i)=>{
    const h=i%96/4, wind=18+12*Math.sin(i/50), solar=Math.max(0,42*Math.sin((h-6)*Math.PI/13));
    const residual=52+9*Math.sin((h-11)*Math.PI/12)-wind-solar;
    return {t:Date.UTC(2025,0,12,23,i*15),solar,wind,residual,gap:residual-8,fossil:Math.max(0,residual-8)};
  });
}

// Dispatch previous intervals without crediting their deliveries to the selected period.
function dispatch(rows,cfg,history=[],reserve=false){
  const carry = reserve ? cfg.capacity : simulate(history,cfg).trace.at(-1)?.soc ?? 0;
  return simulate(rows,cfg,carry);
}
if(typeof module!=="undefined") module.exports={parseCurtailment,fleet,simulate,decode,sample,dispatch};
