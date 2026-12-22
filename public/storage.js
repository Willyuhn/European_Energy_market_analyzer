function fleet(record) {
  if(!(record?.B16>0 && record.B18>0 && record.B19>0))return null;
  return {solar:record.B16/1000,wind:(record.B18+record.B19)/1000,
    storage:Number.isFinite(record.B25)?record.B25/1000:null};
}
function simulate(rows, cfg, startGWh=0) {
  const solarScale=(cfg.base.solar+cfg.solar)/cfg.historical.solar-1;
  const windScale=(cfg.base.wind+cfg.wind)/cfg.historical.wind-1;
  let soc=Math.min(cfg.capacity,Math.max(0,startGWh));
  const result={start:soc,surplus:0,base:0,direct:0,discharged:0,charged:0,left:0,peak:0,positive:0,trace:[]};
  for(const r of rows){
    const extra=solarScale*r.solar+windScale*r.wind;
    const direct=r.gap==null ? 0 : Math.min(r.fossil,extra,Math.max(0,r.gap));
    const remaining=r.fossil-direct;
    const surplus=r.gap==null ? 0 : Math.max(0,extra-r.gap);
    const charge=Math.min(cfg.power,surplus,(cfg.capacity-soc)*4/(cfg.eff/100));
    const discharge=surplus>0 ? 0 : Math.min(cfg.power,remaining,soc*4);
    soc=Math.max(0,Math.min(cfg.capacity,soc+(charge*cfg.eff/100-discharge)/4));
    result.surplus+=surplus/4;
    result.base+=r.fossil/4;
    result.direct+=direct/4;
    result.discharged+=discharge/4;
    result.charged+=charge/4;
    result.left+=(remaining-discharge)/4;
    result.peak=Math.max(result.peak,remaining-discharge);
    result.positive+=Math.max(0,r.gap??0)/4;
    result.trace.push({fossil:r.fossil,residual:r.residual,gap:r.gap,soc,after:remaining-discharge,shift:charge-discharge,extra});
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
if(typeof module!=="undefined") module.exports={fleet,simulate,decode,sample,dispatch};

// Minimum constant backup ceiling for a cyclic quarter-hour residual load profile.
// Charging may use spare backup capacity. This is separate from fossil displacement.
function backupPeak(load,power,capacity,efficiency){
  let high=Math.max(0,...load), low=Math.max(0,high-power);
  if(!capacity||!power||!high)return high;
  function feasible(limit){
    let soc=capacity;
    const pass=()=>{
      for(const demand of load){
        const margin=limit-demand;
        if(margin < -power)return false;
        soc=Math.min(capacity,soc+0.25*(margin>=0?Math.min(power,margin)*efficiency:margin));
        if(soc < -1e-8)return false;
      }
      return true;
    };
    // A first traversal from full finds the highest attainable terminal charge.
    // The second must sustain that charge over the repeated week, without a gift of energy.
    if(!pass())return false;
    const start=soc;
    return pass() && soc>=start-1e-8;
  }
  for(let i=0;i<36;i++){
    const mid=(low+high)/2;
    if(feasible(mid))high=mid;
    else low=mid;
  }
  return high;
}
if(typeof module!=="undefined") module.exports.backupPeak=backupPeak;

// Use the same chronological dispatch for all 35,040 slots. Never repeat a pilot week.
function yearRows(input){
  return input.map(([load,solar,wind,other,fossil])=>{
    if(![load,solar,wind,fossil].every(Number.isFinite))return {missing:true};
    const residual=(load-solar-wind)/1000;
    return {solar:solar/1000,wind:wind/1000,residual,
      gap:other==null?null:residual-other/1000,fossil:fossil/1000};
  });
}
function yearStats(rows,cfg){
  let unknown=0,partial=0;
  const valid=[];
  for(const row of rows){
    if(row.missing){unknown++;continue}
    if(row.gap==null)partial++;
    valid.push(row);
  }
  // With missing inputs the charge is held across the gap. No energy is credited.
  const result=simulate(valid,cfg,0);
  const descending=(a,b)=>b-a;
  const sorted=result.trace.map(r=>Math.max(0,r.after)).sort(descending);
  const original=valid.map(r=>r.fossil).sort(descending);
  const hours=(threshold=0)=>sorted.reduce((h,v)=>h+(v>threshold+1e-8?0.25:0),0);
  const peak=sorted[0]||0;
  return {sorted,original,hours,peak,unknown,partial,energy:result.left,observed:result.base,
    covered:valid.length/4, equivalent:peak>1e-8?result.left/peak:0,top:hours(Math.max(0,peak-5))};
}
if(typeof module!=="undefined")Object.assign(module.exports,{yearRows,yearStats});
