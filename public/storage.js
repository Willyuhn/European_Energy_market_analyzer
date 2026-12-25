function fleet(record) {
  if(!(record?.B16>0 && (record.B18??0)>=0 && record.B19>0))return null;
  return {solar:record.B16/1000,wind:((record.B18??0)+record.B19)/1000,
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

// A68 nameplate and A75 output are MW. Restrict additional fossil dispatch
// to the sum of demonstrated monthly fuel maxima, capped by installed MW.
// A low estimate must never erase actual production in the reference case.
function fleetEnvelope(annual,demonstrated){
  const limits={};
  for(let m=1;m<=12;m++){
    const seen=demonstrated?.[m];
    if(!seen||!annual?.[2025]||!annual?.[2026])continue;
    let installed=0,available=0;
    for(let i=2;i<=8;i++){
      const k='B0'+i,a=annual[2025][k],b=annual[2026][k];
      if(!Number.isFinite(a)||!Number.isFinite(b)){if(Number.isFinite(seen[k]))available+=seen[k]/1000;continue;}
      const cap=(a+(b-a)*(m-.5)/12)/1000;
      installed+=cap;
      if(Number.isFinite(seen[k]))available+=Math.min(cap,seen[k]/1000);
    }
    if(available>0)limits[m]={installed,available};
  }
  return limits;
}

// Monotone least squares on 3 GW residual-demand bins with monthly
// fixed effects. Pool adjacent violators, interpolate between bin means.
function fitStack(rows){
  const offsets=new Float64Array(13),bins=new Map();
  for(const x of rows){
    const k=Math.floor(x.residual/3);
    if(!bins.has(k))bins.set(k,{k,n:0,x:0,y:0,counts:new Float64Array(13)});
    const b=bins.get(k);
    b.n++;b.x+=x.residual;b.y+=x.price;b.counts[x.month]++;
  }
  const sorted=[...bins.values()].sort((a,b)=>a.k-b.k);
  if(!sorted.length)throw Error('Missing market data');
  let curve;
  for(let pass=0;pass<6;pass++){
    const blocks=[];
    for(const b of sorted){
      let y=b.y;
      for(let m=1;m<=12;m++)y-=offsets[m]*b.counts[m];
      const next={n:b.n,y,first:b.k,last:b.k};
      while(blocks.length&&blocks.at(-1).y/blocks.at(-1).n>next.y/next.n){
        const prev=blocks.pop();
        next.n+=prev.n;next.y+=prev.y;next.first=prev.first;
      }
      blocks.push(next);
    }
    const nodes=sorted.map(b=>{
      const g=blocks.find(z=>z.last>=b.k);
      return [b.x/b.n,g.y/g.n];
    });
    curve=q=>{
      let l=0,h=nodes.length-1;
      if(q<=nodes[l][0])return nodes[l][1];
      if(q>=nodes[h][0])return nodes[h][1];
      while(h-l>1){const mid=(l+h)>>1;if(nodes[mid][0]<q)l=mid;else h=mid}
      return nodes[l][1]+(nodes[h][1]-nodes[l][1])*(q-nodes[l][0])/(nodes[h][0]-nodes[l][0]);
    };
    const n=new Float64Array(13);
    offsets.fill(0);
    for(const x of rows){offsets[x.month]+=x.price-curve(x.residual);n[x.month]++}
    for(let m=1;m<=12;m++)offsets[m]/=n[m]||1;
  }
  return (q,m)=>curve(q)+offsets[m];
}
function calibrateMarket(slots,annual,demonstrated){
  const limits=fleetEnvelope(annual,demonstrated);
  const rows=slots.filter(x=>Number.isFinite(x.price)&&Number.isFinite(x.fossil)&&Number.isFinite(x.residual));
  // Withhold seven consecutive days per month. Never use the actual
  // price anchor in the prediction test. Refit on all days for scenarios.
  const train=rows.filter(x=>x.day<15||x.day>21);
  const means=new Float64Array(13),counts=new Float64Array(13);
  for(const x of train){means[x.month]+=x.price;counts[x.month]++}
  let error=0,reference=0,n=0;
  if(train.length){
    const predict=fitStack(train);
    for(const x of rows)if(x.day>=15&&x.day<=21&&counts[x.month]){
      error+=Math.abs(x.price-predict(x.residual,x.month));
      reference+=Math.abs(x.price-means[x.month]/counts[x.month]);n++;
    }
  }
  const curve=fitStack(rows);
  const start=fleet(annual?.[2025]),end=fleet(annual?.[2026]),monthly={};
  if(start&&end)for(let m=1;m<=12;m++){
    const scale=k=>+(start[k]+(end[k]-start[k])*m/12).toFixed(2);
    monthly[m]={solar:scale('solar'),wind:scale('wind')};
  }
  return {limits,curve,monthly,validation:{n,mae:n?error/n:null,reference:n?reference/n:null}};
}

// Anchor the stack at the observed DA clearing point. On moving into
// costlier supply, a below-curve discount fades over 6 GW (two bins);
// high-price scarcity premia fade symmetrically on the sell side.
// This preserves monotonicity in both directions.
function marginalPrice(curve,row,q){
  const delta=row.price-curve(row.residual,row.month);
  const distance=q-row.residual;
  const weight=distance*delta<0?Math.max(0,1-Math.abs(distance)/6):1;
  return curve(q,row.month)+delta*weight;
}

// Keep other output and trade fixed except that local wind/solar surplus
// may be absorbed instead of exported. Never count that energy twice.
function thermalNeed(x,residual){
  // Reductions displace observed fossil output first, down to zero.
  // For increases, use any observed renewable surplus before adding fuel.
  if(residual<=x.residual)return Math.max(0,x.fossil+(residual-x.residual));
  return x.fossil+Math.max(0,residual-Math.max(0,x.residual));
}
// Plan seven local days, then commit only the first. Each candidate is
// one deliverable GWh block, already adjusted for round-trip losses.
// A sale creates an option to defer that sale to a pricier interval.
// Dropping an unmatched purchase never creates a physical flow.
function plan(days,d,inventory,capacity,eff,net){
  const first=days[d].a,stop=Math.min(days.length,d+7);
  const book=[],flow=new Float64Array(days[stop-1].b-first);
  const sold=new Float64Array(7),reserved=new Float64Array(7);
  let size=inventory;
  if(inventory>1e-9)book.push({rate:0,q:inventory,i:-1});
  function insert(o){
    let lo=0,hi=book.length;
    while(lo<hi){
      const mid=(lo+hi)>>1;
      if(book[mid].rate<=o.rate)lo=mid+1;else hi=mid;
    }
    book.splice(lo,0,o);
    size+=o.q;
  }
  for(let k=d;k<stop;k++){
    const day=k-d;
    for(const slot of days[k].offers){
      const i=slot.i-first;
      let deferred=[];
      for(const bid of slot.sell){
        if(bid.rate<=0||sold[day]>=capacity-1e-9)break;
        let left=Math.min(bid.volume,capacity-sold[day]);
        const start=left;
        while(left>1e-9&&book.length&&book[0].rate+1e-8<bid.rate){
          const o=book[0],q=Math.min(left,o.q);
          if(o.i>=0){
            flow[o.i]+=q;
            if(o.defer)sold[o.day]-=q;
          }
          size-=q;left-=q;o.q-=q;
          if(o.q<1e-9)book.shift();
        }
        const q=start-left;
        if(q>1e-9){
          flow[i]-=q;sold[day]+=q;
          deferred.push({rate:bid.rate,i,q,day,defer:true});
        }
        if(left>1e-9)break;
      }
      if(deferred.length){
        for(const o of deferred)insert(o);
        continue;
      }
      for(const ask of slot.buy){
        // Keep only the cheapest unused options that fit the tank.
        // Initial inventory cannot be discarded, even at negative prices.
        let left=ask.volume;
        while(left>1e-9){
          let room=Math.min(capacity-size,capacity-reserved[day]);
          if(room<1e-9){
            let j=book.length-1;
            while(j>=0&&(book[j].i<0||(reserved[day]>=capacity-1e-9&&
                (book[j].day!==day||book[j].defer))))j--;
            if(j<0||book[j].rate<=ask.rate+1e-8)break;
            const old=book[j];
            room=Math.min(old.q,left,old.day===day&&!old.defer?capacity:capacity-reserved[day]);
            old.q-=room;size-=room;
            if(!old.defer)reserved[old.day]-=room;
            if(old.q<1e-9)book.splice(j,1);
          }
          const q=Math.min(left,room);
          insert({rate:ask.rate,i,q,day});
          reserved[day]+=q;left-=q;
        }
        if(left>1e-9)break;
      }
    }
  }
  for(let j=first;j<days[d].b;j++){
    const q=flow[j-first];
    net[j]+=4*q/(q>0?eff:1);
  }
}
function marketDispatch(profile,slots,power,capacity,eff,market){
  const n=profile.length,net=Float64Array.from(profile),cash=new Float64Array(n);
  const soc=new Float64Array(n+1),fossil=new Float64Array(n).fill(NaN);
  const shortfall=new Float64Array(n),price=new Float64Array(n).fill(NaN);
  const {limits,curve}=market,days=[];
  for(let a=0,b;a<n;a=b){
    b=a+1;
    while(b<n&&slots[b].month===slots[a].month&&slots[b].day===slots[a].day)b++;
    // Valley-filling guardrails are relative to the renewable scenario,
    // before storage. They constrain purchases, never the recorded data.
    let dailyResidual=0,dailyThermal=0;
    for(let i=a;i<b;i++){
      const x=slots[i];
      if(!Number.isFinite(x.fossil))continue;
      dailyResidual=Math.max(dailyResidual,profile[i]);
      dailyThermal=Math.max(dailyThermal,thermalNeed(x,profile[i]));
    }
    const offers=[];
    days.push({a,b,offers});
    for(let i=a;i<b;i++){
      const x=slots[i],limit=limits[x.month];
      if(!limit||!Number.isFinite(x.fossil)||!Number.isFinite(x.price)||!power||!capacity)continue;
      const base=profile[i],buys=[],sells=[];
      const ceiling=Math.min(dailyThermal,Math.max(x.fossil,limit.available));
      const anchor=ceiling<x.fossil?x.residual:Math.max(0,x.residual);
      const headroom=anchor+ceiling-x.fossil-base;
      const charge=Math.min(power,capacity*4/eff,headroom,dailyResidual-base);
      const discharge=Math.min(power,capacity*4,base);
      // Conservative end-of-block bid prices. Each offer is in delivered
      // GWh, so losses are paid on the charging side only.
      function offer(max,side,list){
        if(max<=1e-9)return;
        const steps=Math.min(12,Math.ceil(max));
        const step=max/steps;
        for(let j=1;j<=steps;j++){
          const rate=marginalPrice(curve,x,base+side*j*step)/(side>0?eff:1);
          const volume=step*(side>0?eff:1)/4;
          const prev=list.at(-1);
          if(prev&&prev.i===i&&prev.rate===rate)prev.volume+=volume;
          else list.push({i,rate,volume});
        }
      }
      offer(charge,1,buys);offer(discharge,-1,sells);
      if(buys.length||sells.length)offers.push({i,buy:buys,sell:sells});
    }
  }
  for(let d=0;d<days.length;d++){
    const {a,b}=days[d];
    if(power&&capacity)plan(days,d,soc[a],capacity,eff,net);
    for(let i=a;i<b;i++){
      const x=slots[i],flow=net[i]-profile[i];
      soc[i+1]=soc[i]+flow*(flow>0?eff:1)/4;
      if(Number.isFinite(x.price)){
        price[i]=marginalPrice(curve,x,net[i]);
        cash[i]=-flow*250*price[i];
      }
      if(!Number.isFinite(x.fossil)||!limits[x.month])continue;
      const need=thermalNeed(x,net[i]);
      fossil[i]=Math.min(need,Math.max(x.fossil,limits[x.month].available));
      shortfall[i]=need-fossil[i];
    }
  }
  return {net,soc,cash,fossil,price,shortfall,profile};
}
if(typeof module!=="undefined")Object.assign(module.exports,{fleetEnvelope,fitStack,calibrateMarket,marginalPrice,marketDispatch});

function scenario(slots,cfg,market){
  const solar=new Float64Array(slots.length),wind=new Float64Array(slots.length);
  const profile=Float64Array.from(slots,(x,i)=>{
    const base=market.monthly?.[x.month]||cfg.historical;
    // Untouched controls retain the actual fleet trajectory. A chosen
    // total represents the same installed GW throughout the simulation.
    solar[i]=cfg.solar===cfg.historical.solar?x.solar:x.solar*cfg.solar/base.solar;
    wind[i]=cfg.wind===cfg.historical.wind?x.wind:x.wind*cfg.wind/base.wind;
    return x.residual-(solar[i]-x.solar)-(wind[i]-x.wind);
  });
  return {...marketDispatch(profile,slots,cfg.power,cfg.capacity,cfg.eff/100,market),solar,wind};
}
function scenarioWindow(slots,cfg,market,start,end,isolated=false){
  if(isolated){
    const output={};
    // Partial-year comparisons use the same independent monthly runs as the drill-down.
    for(let i=start;i<end;){
      let j=i+1;
      while(j<end&&slots[j].month===slots[i].month)j++;
      const part=scenario(slots.slice(i,j),cfg,market);
      for(const [key,values] of Object.entries(part)){
        if(key==='soc')continue;
        (output[key]??=new Float64Array(end-start)).set(values,i-start);
      }
      i=j;
    }
    return output;
  }
  const result=scenario(slots,cfg,market);
  delete result.soc;
  for(const key of Object.keys(result))result[key]=result[key].slice(start,end);
  return result;
}
if(typeof module!=="undefined")Object.assign(module.exports,{scenario,scenarioWindow});
if(typeof WorkerGlobalScope!=='undefined'&&self instanceof WorkerGlobalScope){
  let slots,market;
  self.onmessage=({data})=>{
    if(data.slots){
      slots=data.slots;
      market=calibrateMarket(slots,data.annual,data.demonstrated);
      return;
    }
    const result=scenarioWindow(slots,data.cfg,market,data.start,data.end,data.isolated);
    self.postMessage(result,Object.values(result).filter(ArrayBuffer.isView).map(a=>a.buffer));
  };
}
