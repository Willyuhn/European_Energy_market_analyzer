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

// Quarter-hourly GW and discharge-side GWh. Minimise the nonnegative peak,
// then throughput (only discharge above the cap), then the charging ceiling.
// Of equally good schedules choose the latest feasible charges.
function peakDispatch(load,power,capacity,efficiency){
  if(!load.length || !load.every(Number.isFinite) ||
     ![power,capacity,efficiency].every(Number.isFinite) ||
     power<0 || capacity<0 || efficiency<=0 || efficiency>1)throw RangeError('Invalid peak scenario');
  const n=load.length;
  const before=Math.max(0,...load);
  const soc=new Float64Array(n+1);
  const net=Float64Array.from(load);
  if(!power||!capacity||!before)return {before,peak:before,net,soc,reduction:0,factor:power?0:null};

  // Walk backwards to determine the minimum stored energy required at each
  // boundary. One pass from zero finds the least possible initial inventory.
  // A second pass checks wrap-around and rejects a net annual energy deficit.
  function feasible(cap,chargeCap,save=false){
    let need=0;
    for(let pass=0;pass<2;pass++){
      const end=need;
      if(save)soc[n]=end;
      for(let i=n-1;i>=0;i--){
        const v=load[i];
        if(v>cap){
          if(v-cap>power)return false;
          need+=(v-cap)*.25;
          if(need>capacity)return false;
        }else if(v<chargeCap){
          need=Math.max(0,need-Math.min(power,chargeCap-v)*.25*efficiency);
        }
        if(save)soc[i]=need;
      }
      if(pass===1)return need<=end;
    }
  }
  function minimum(lo,hi,ok){
    if(ok(lo))return lo;
    for(let i=0;i<38;i++){
      const mid=(lo+hi)/2;
      if(ok(mid))hi=mid;
      else lo=mid;
    }
    return hi;
  }
  const cap=minimum(Math.max(0,before-power),before,x=>feasible(x,x));
  const chargeCap=minimum(Math.min(...load),cap,x=>feasible(cap,x));
  feasible(cap,chargeCap,true);
  for(let i=0;i<n;i++){
    const change=4*(soc[i+1]-soc[i]);
    net[i]+=change>0?change/efficiency:change;
  }
  const peak=Math.max(0,...net);
  const reduction=Math.max(0,before-peak);
  return {before,peak,net,soc,reduction,factor:100*reduction/power};
}
function backupPeak(load,power,capacity,efficiency){
  return peakDispatch(load,power,capacity,efficiency).peak;
}

// Duration above the lower edge and equivalent full-load hours of each band.
// Net load is signed. Export intervals contribute no positive capacity use.
function capacityBands(series,width=10){
  if(!Number.isFinite(width)||width<=0)throw RangeError("Invalid band width");
  const upper=Math.max(width,...series.map(a=>Math.max(...a)));
  const bands=[];
  for(let low=0;low<upper-1e-8;low+=width){
    const values=series.map(a=>{
      let hours=0,energy=0;
      for(const v of a){
        if(v>low+1e-8)hours+=.25;
        energy+=Math.min(width,Math.max(0,v-low))*.25;
      }
      return {hours,fullHours:energy/width};
    });
    bands.push({low,high:low+width,values});
  }
  return bands;
}
if(typeof module!=="undefined")Object.assign(module.exports,{backupPeak,peakDispatch,capacityBands});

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

// Daily economic load levelling. Assume marginal energy cost proportional
// to residual load, with negative prices in surplus. No discharge into
// surplus. Minimise the integral of this price curve (net load squared / 2).
// Energy is measured at discharge. Daily delivery <= usable capacity, so
// once initial/final inventory is zero, the upper bound follows automatically.
function levelDispatch(profile,slots,power,capacity,eff){
  const n=profile.length;
  const net=Float64Array.from(profile),soc=new Float64Array(n+1);
  const x=new Float64Array(n);
  function block(a,b,toll){
    // Solve the energy balance for a common marginal value of inventory.
    let lo=Infinity,hi=-Infinity;
    for(let i=a;i<b;i++){
      lo=Math.min(lo,profile[i]/eff);
      hi=Math.max(hi,profile[i]-toll);
    }
    if(hi<=lo||b===a+1){x.fill(0,a,b);return 0}
    for(let k=0;k<34;k++){
      const v=(lo+hi)/2, floor=v*eff, ceiling=Math.max(0,v+toll);
      let balance=0;
      for(let i=a;i<b;i++){
        const r=profile[i];
        if(r<floor)balance+=eff*Math.min(power,floor-r);
        else if(r>ceiling)balance-=Math.min(power,r-ceiling);
      }
      if(balance>0)hi=v;else lo=v;
    }
    const floor=hi*eff,ceiling=Math.max(0,hi+toll);
    let balance=0,min=0,split=a,delivery=0;
    for(let i=a;i<b;i++){
      const r=profile[i];
      x[i]=r<floor?eff*Math.min(power,floor-r):r>ceiling?-Math.min(power,r-ceiling):0;
      balance+=x[i];
      if(x[i]<0)delivery-=x[i];
      if(balance<min){min=balance;split=i+1}
    }
    // A negative prefix would borrow future charge. At the deepest
    // shortfall the optimal inventory must be zero, so solve both sides.
    if(min< -1e-7&&split<b)return block(a,split,toll)+block(split,b,toll);
    return delivery/4;
  }
  if(power>0&&capacity>0){
    for(let a=0,b;a<n;a=b){
      b=a+1;
      while(b<n&&slots[b].day===slots[a].day&&slots[b].month===slots[a].month)b++;
      if(block(a,b,0)>capacity){
        // Shadow cost of the one-cycle limit.
        let lo=0,hi=0;
        for(let i=a;i<b;i++)hi=Math.max(hi,Math.abs(profile[i])*(1+1/eff));
        for(let k=0;k<29;k++){
          const mid=(lo+hi)/2;
          if(block(a,b,mid)>capacity)lo=mid;else hi=mid;
        }
        block(a,b,hi);
      }
      let needed=0;
      for(let i=b-1;i>=a;i--){
        // Remove bisection roundoff in the last charging intervals.
        if(x[i]<0)needed-=x[i];
        else {x[i]=Math.min(needed,x[i]);needed-=x[i]}
      }
      for(let i=a;i<b;i++){
        const move=Math.max(-4*soc[i],Math.min(x[i],4*(capacity-soc[i])));
        net[i]+=move>0?move/eff:move;
        soc[i+1]=soc[i]+move/4;
      }
    }
  }
  const before=Math.max(0,...profile),peak=Math.max(0,...net);
  return {net,soc,before,peak,reduction:before-peak};
}

// Hold non-fossil supply and exchanges fixed. Positive net additions
// first cover recorded renewable deficits, capped at observed fossil GW.
// Changes in demand above renewable supply count towards fossil demand.
function fossilEstimate(row,net){
  if(row.gap==null||!Number.isFinite(row.fossil))return null;
  const newGap=row.gap+net-row.residual;
  return Math.max(0,row.fossil+Math.max(0,newGap)-Math.max(0,row.gap));
}
if(typeof module!=="undefined")Object.assign(module.exports,{levelDispatch,fossilEstimate});

// Maximise historical day-ahead gross margin under one ordered cycle
// (buy, then sell, with idle slots allowed) per local calendar day.
// Each candidate cut separates the buy and sell windows. Within a window
// merit order is optimal since every delivered MWh has the same efficiency.
function priceDispatch(profile,slots,power,capacity,eff){
  const n=profile.length,net=Float64Array.from(profile),soc=new Float64Array(n+1);
  const cash=new Float64Array(n);
  // Grid-side surplus limits charging before losses. Express both sides
  // in deliverable GWh for the merit-order search and its replay.
  const buyLimit=Float64Array.from(profile,v=>Math.min(power,Math.max(0,-v))*eff/4);
  if(power>0&&capacity>0){
    for(let a=0,b;a<n;a=b){
      b=a+1;
      while(b<n&&slots[b].day===slots[a].day&&slots[b].month===slots[a].month)b++;
      const order=[];
      for(let i=a;i<b;i++)if(Number.isFinite(slots[i].price))order.push(i);
      order.sort((i,j)=>slots[i].price-slots[j].price);
      let best=0,cut=0,delivery=0,buyCeiling=-Infinity;
      const buyers=order.filter(i=>buyLimit[i]>1e-12);
      if(!buyers.length)continue;
      const sellLimit=power/4;
      for(let t=a+1;t<b;t++){
        let left=0,right=order.length-1,buy=0,sell=sellLimit,energy=0,margin=0,lastBuy=-Infinity;
        while(energy<capacity){
          while(left<buyers.length&&buyers[left]>=t)left++;
          while(right>=0&&order[right]<t)right--;
          if(left===buyers.length||right<0)break;
          if(!buy)buy=buyLimit[buyers[left]];
          const spread=slots[order[right]].price-slots[buyers[left]].price/eff;
          if(spread<=1e-10)break;
          const q=Math.min(capacity-energy,buy,sell);
          lastBuy=slots[buyers[left]].price;
          margin+=q*spread;
          energy+=q;
          buy-=q;sell-=q;
          if(buy<=1e-12){left++;buy=0}
          if(sell<=1e-12){right--;sell=sellLimit}
          if(q<1e-12)break;
        }
        const tiedBuy=margin>0&&Math.abs(margin-best)<=1e-9&&slots[t-1].price===buyCeiling;
        if(margin>best+1e-9||tiedBuy){
          best=margin;cut=t;delivery=energy;buyCeiling=lastBuy;
        }
      }
      if(!cut)continue;
      // Share tied prices proportionally to feasible volume. Equal
      // division could charge a quarter-hour beyond its own surplus.
      function allocate(indices,charging){
        let remaining=delivery;
        for(let i=0,j;i<indices.length&&remaining>1e-10;i=j){
          j=i+1;
          while(j<indices.length&&slots[indices[i]].price===slots[indices[j]].price)j++;
          let volume=0;
          for(let k=i;k<j;k++)volume+=charging?buyLimit[indices[k]]:sellLimit;
          const fraction=Math.min(1,remaining/volume);
          for(let k=i;k<j;k++){
            const slot=indices[k];
            net[slot]+=fraction*(charging?Math.min(power,-profile[slot]):-power);
          }
          remaining-=fraction*volume;
        }
      }
      allocate(buyers.filter(i=>i<cut),true);
      allocate(order.filter(i=>i>=cut).reverse(),false);
      for(let i=a;i<b;i++){
        const flow=net[i]-profile[i];
        soc[i+1]=soc[i]+flow*(flow>0?eff:1)/4;
        if(flow)cash[i]=-flow*250*slots[i].price;
      }
    }
  }
  const before=Math.max(0,...profile),peak=Math.max(0,...net);
  return {net,soc,cash,before,peak,reduction:before-peak};
}
if(typeof module!=="undefined")module.exports.priceDispatch=priceDispatch;
