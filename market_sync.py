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
    subprocess.run([node,str(Path(__file__).with_name('market_db.js'))],input=json.dumps(kwargs,allow_nan=False),text=True,timeout=40,check=True)
def days(start,end,series):
    result=[]
    a=midnight(start)
    while start<end:
        nxt=start+dt.timedelta(days=1)
        i,j=(midnight(start)-a)//900,(midnight(nxt)-a)//900
        result.append([str(start),midnight(start),{k:v[i:j] for k,v in series.items() if k in ['load','B16','B18','B19'] or k in ['B0'+str(n) for n in range(2,9)]}])
        start=nxt
    return result
def publish(c):
    sql(zone=c,build=True,edges=[(edge(i)-edge(1))//900 for i in range(1,14)])
def ingest(c):
    de=c=='DE-LU'
    base=root.parent/'hours-2025' if de else root
    stamp=root/(c+'.synced')
    last=stamp.stat().st_mtime if stamp.exists() else 0
    now=time.time()
    changed=False
    def newer(p):return p.exists() and p.stat().st_mtime>last
    for y in (2025,2026):
        p=root.parent/f'net-fleet-mw-{y}.json' if de else root/f'{c}-A68-{y}.json'
        if newer(p):
            sql(zone=c,annual={y:json.loads(p.read_text())})
            changed=True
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
            sql(zone=c,days=days(dt.date(2025,m,1),dt.date(2025+m//12,m%12+1,1),series))
            changed=True
    if changed:
        publish(c)
        stamp.touch()
        os.utime(stamp,(now,now))
def fetch(job):
    c,k,m=job
    zone=ZONES[c]
    if k=='daily':
        first=today-dt.timedelta(days=3)
        a,b=midnight(first),midnight(today)
        xml=download('A75',a,b,key,zone,timeout=75)
        series=parse(xml,'A75',a,b,zone)
        if not series:raise ValueError('empty')
        sql(zone=c,days=days(first,today,{f:[v.get(t) for t in range(a,b,900)] for f,v in series.items()}))
        return
    a,b=bounds(f'{m}-06-01') if k=='A68' else (edge(1),edge(13)) if k=='A65' else (edge(m),edge(m+1))
    xml=download(k,a,b,key,zone,timeout=75)
    if k=='A68':r=capacity(xml,m,zone)
    else:
        series=parse(xml,k,a,b,zone)
        r={f:[v.get(t) for t in range(a,b,900)] for f,v in series.items() if f in ['load','B16','B18','B19'] or f in ['B0'+str(n) for n in range(2,9)]}
    if not r:raise ValueError('empty')
    save(root/f'{c}-{k}-{m}.json',r)
def run():
    global key
    lock=(root/'sync.lock').open('a')
    try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:return
    save(root/'last-run.json',{'started':time.time(),'status':'running'})
    deadline=time.monotonic()+210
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
    ordered=sorted(tasks)
    daily=[j for j in ordered if not j[0]]
    old=[j for j in ordered if j[0]]
    work=daily[:2]+old[:1]+daily[2:4]+old[1:3]+daily[4:6]+old[3:9]
    for i in range(0,min(6,len(work)),3):
        if time.monotonic()+85>deadline:break
        with ThreadPoolExecutor(max_workers=3) as pool:
            futures=[(j,pool.submit(fetch,j[-1])) for j in work[i:i+3]]
            for (_,_,_,tag,job),f in futures:
                try:
                    f.result()
                    history[tag]={'done':str(today)}
                    print(tag,'saved')
                except Exception as e:
                    history[tag]={'retry':time.time()+3600}
                    print(tag,type(e).__name__,getattr(e,'code',0))
        save(state,history)
        for c in set(j[-1][0] for j,f in futures):ingest(c)
    save(root/'last-run.json',{'finished':time.time(),'status':'ok','pending_at_start':len(tasks)})
if __name__=='__main__':
    try:run()
    except Exception as exc:
        save(root/'last-run.json',{'failed':time.time(),'error':type(exc).__name__})
        raise
