"""Private scheduled worker. UTC quarter hours, Berlin business days."""
import datetime as dt, json, os, sys, time, subprocess, fcntl, shutil
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from zone_gap import ZONES, midnight
from residual import account, BERLIN, token, download, parse, capacity, bounds
from operating_year import edge, save

root=account()/'.enerlyzer-preview'/'markets-2025'
root.mkdir(mode=0o700,parents=True,exist_ok=True)
node=shutil.which('node') or '/opt/alt/alt-nodejs24/root/usr/bin/node'
today=dt.datetime.now(BERLIN).date()
priority=['DE-LU','PL','FR','NL','AT','ES','DK1','DK2','CZ','PT']
zones=priority+[c for c in ZONES if c not in priority]
def sql(**kwargs):
    # A deployment may replace the build directory while a batch is running.
    # Resolve the current Node dependencies again at each database call.
    app=root.parent.parent/'domains/test.enerlyzer.org/hbuilds/current/nodejs'
    payload=json.dumps(kwargs,allow_nan=False)
    for attempt in range(2):
        try:
            subprocess.run([node,str(Path(__file__).resolve().with_name('market_db.js'))],
                cwd=app if app.is_dir() else Path(__file__).resolve().parent,
                input=payload,text=True,timeout=40,check=True)
            return
        except (FileNotFoundError,subprocess.CalledProcessError):
            if attempt:raise
            time.sleep(2)
PROFILE = {'load'} | {p+str(n).zfill(2) for p in 'BC' for n in (2,3,4,5,6,7,8,16,18,19)}
def days(start,end,series):
    result=[]
    a=midnight(start)
    while start<end:
        nxt=start+dt.timedelta(days=1)
        i,j=(midnight(start)-a)//900,(midnight(nxt)-a)//900
        result.append([str(start),midnight(start),{k:v[i:j] for k,v in series.items() if k in PROFILE}])
        start=nxt
    return result
def ingest(c):
    de=c=='DE-LU'
    base=root.parent/'hours-2025' if de else root
    stamp=root/(c+'.synced')
    last=stamp.stat().st_mtime if stamp.exists() else 0
    now=time.time()
    batch=[]
    annual={}
    def newer(p):return p.exists() and p.stat().st_mtime>last
    for y in (2025,2026):
        p=root.parent/f'net-fleet-mw-{y}.json' if de else root/f'{c}-A68-{y}.json'
        if newer(p):
            annual[y]=json.loads(p.read_text())
    loadfile=base/f'{c}-A65-1.json'
    load=json.loads(loadfile.read_text()) if newer(loadfile) else None
    for m in range(1,13):
        gen=base/(f'{m}-A75.json' if de else f'{c}-A75-{m}.json')
        demand=base/f'{m}-A65.json'
        series={}
        if newer(gen):series.update(json.loads(gen.read_text()))
        if de and newer(demand):series.update(json.loads(demand.read_text()))
        if load:series['load']=load['load'][(edge(m)-edge(1))//900:(edge(m+1)-edge(1))//900]
        if series:
            batch.extend(days(dt.date(2025,m,1),dt.date(2025+m//12,m%12+1,1),series))
    if batch or annual:
        sql(zone=c,days=batch,annual=annual,build=True,edges=[(edge(i)-edge(1))//900 for i in range(1,14)])
        stamp.touch()
        os.utime(stamp,(now,now))
def recheck(c,m,history):
    # The old monthly cache discarded the withdrawal side. Scan each file once.
    tag=f'{c}-sides-{m}'
    if history.get(tag,{}).get('done'):return False
    file=root/f'{c}-A75-{m}.json'
    if not file.exists():return False
    data=json.loads(file.read_text())
    # A whole fuel can report withdrawals only for an entire month.
    missing=any(k.startswith('B') and None in v for k,v in data.items())
    if missing or c in ('FR','BE','HU'):return True
    history[tag]={'done':'complete'}
    return False

def fetch(job):
    c,k,m=job
    zone=ZONES[c]
    repair=k=='sides'
    if repair:k='A75'
    if k=='daily':
        first=today-dt.timedelta(days=3)
        a,b=midnight(first),midnight(today)
        xml=download('A75',a,b,key,zone,timeout=75)
        series=parse(xml,'A75',a,b,zone,include_consumption=True)
        if not series:raise ValueError('empty')
        sql(zone=c,days=days(first,today,{f:[v.get(t) for t in range(a,b,900)] for f,v in series.items()}))
        return
    a,b=bounds(f'{m}-06-01') if k=='A68' else (edge(1),edge(13)) if k=='A65' else (edge(m),edge(m+1))
    xml=download(k,a,b,key,zone,timeout=75)
    if k=='A68':r=capacity(xml,m,zone)
    else:
        series=parse(xml,k,a,b,zone,include_consumption=True)
        r={f:[v.get(t) for t in range(a,b,900)] for f,v in series.items() if f in PROFILE}
    if not r:raise ValueError('empty')
    file=root/f'{c}-{k}-{m}.json'
    if repair:
        old=json.loads(file.read_text())
        for f,values in old.items():
            if f not in r:r[f]=values
            else:
                if len(values)!=len(r[f]):raise ValueError('alignment')
                r[f]=[new if new is not None else prev for prev,new in zip(values,r[f])]
    save(file,r)
def pump(work,history,deadline,stats,workers=8,clock=time.monotonic):
    """Refill free network slots independently. The shared request gate still
    spaces every request and enforces the account-wide pause after a 429."""
    from concurrent.futures import wait,FIRST_COMPLETED
    from residual import RatePaused
    q=iter(work)
    inflight={}
    dirty=set()
    paused=False
    def report():
        save(root/'progress.json',history)
        save(root/'last-run.json',stats)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        while True:
            while not paused and clock()<deadline and len(inflight)<workers:
                item=next(q,None)
                if item is None:break
                tag,job=item[-2:]
                inflight[pool.submit(fetch,job)]=(tag,job,clock())
                stats['attempts']+=1
            if not inflight:break
            ready,_=wait(inflight,return_when=FIRST_COMPLETED)
            for future in ready:
                tag,job,t0=inflight.pop(future)
                try:
                    future.result()
                    history[tag]={'done':str(today)}
                    stats['saved']+=1
                    if job[1]!='daily':dirty.add(job[0])
                    result='saved'
                except Exception as e:
                    code=getattr(e,'code',0)
                    paused=paused or isinstance(e,RatePaused) or code in (401,403,429)
                    result=str(code or type(e).__name__)
                    errors=stats['errors']
                    errors[result]=errors.get(result,0)+1
                    attempts=history.get(tag,{}).get('failures',0)+1
                    delay=21600 if code in (400,404) or isinstance(e,ValueError) else min(3600,600*2**min(3,attempts-1))
                    if isinstance(e,subprocess.SubprocessError):delay=120
                    history[tag]={'retry':time.time()+delay,'failures':attempts,'reason':result}
                print(tag,result,round(clock()-t0,1),flush=True)
            report()
    stats['paused']=paused
    for code in sorted(dirty):
        t0=clock()
        ingest(code)
        stats['publish_seconds']=round(stats['publish_seconds']+clock()-t0,2)

def run():
    global key
    lock=(root/'sync.lock').open('a')
    try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:return
    stats=dict(started=time.time(),status='running',attempts=0,saved=0,errors={},publish_seconds=0)
    save(root/'last-run.json',stats)
    deadline=time.monotonic()+190
    sql(init=True)
    for c in ['DE-LU']+[z for z in zones if z!='DE-LU']:ingest(c)
    if '--seed' in sys.argv:return
    key=token()
    state=root/'progress.json'
    history=json.loads(state.read_text()) if state.exists() else {}
    tasks=[]
    for i,c in enumerate(zones):
        for k,m in [('daily',0)]+([] if c=='DE-LU' else [('A68',2025),('A68',2026),('A65',1)]+[('A75',j) for j in range(1,13)]):
            tag=f'{c}-{k}-{m}'
            if k!='daily' and (root/(tag+'.json')).exists():continue
            rec=history.get(tag,{})
            if rec.get('retry',0)>time.time() or rec.get('done')==str(today):continue
            tasks.append((0 if k=='daily' else 1,i,rec.get('retry',0),tag,(c,k,m)))
        if c!='DE-LU':
            for m in range(1,13):
                tag=f'{c}-sides-{m}'
                if history.get(tag,{}).get('retry',0)>time.time():continue
                if recheck(c,m,history):
                    tasks.append((1, -1 if c in ('FR','BE','HU') else i, m, tag, (c,'sides',m)))
    save(state,history)
    ordered=sorted(tasks)
    daily=[j for j in ordered if not j[0]]
    old=[j for j in ordered if j[0]]
    # Reserve one slot in four for daily corrections until caught up.
    work=[]
    while daily or old:
        work.extend(daily[:1]+old[:3])
        daily,old=daily[1:],old[3:]
    stats['pending_at_start']=len(tasks)
    pump(work,history,deadline,stats)
    stats.update(finished=time.time(),status='ok')
    save(root/'last-run.json',stats)
if __name__=='__main__':
    try:run()
    except Exception as exc:
        save(root/'last-run.json',{'failed':time.time(),'error':type(exc).__name__})
        raise
