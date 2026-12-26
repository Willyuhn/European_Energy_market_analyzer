"""V4 zone comparison with a scheduled MySQL publisher."""
import datetime as dt
import fcntl
import json
import sys
import time
from urllib.error import HTTPError
from residual import RatePaused, BERLIN, account, token, download, parse
from operating_year import save

# ENTSO-E Transparency Platform bidding zones, keyed by dashboard identifiers.
ZONES = {
  "AT": "10YAT-APG------L",
  "BE": "10YBE----------2",
  "BG": "10YCA-BULGARIA-R",
  "CH": "10YCH-SWISSGRIDZ",
  "CZ": "10YCZ-CEPS-----N",
  "DE-LU": "10Y1001A1001A82H",
  "DK1": "10YDK-1--------W",
  "DK2": "10YDK-2--------M",
  "EE": "10Y1001A1001A39I",
  "ES": "10YES-REE------0",
  "FI": "10YFI-1--------U",
  "FR": "10YFR-RTE------C",
  "GR": "10YGR-HTSO-----Y",
  "HR": "10YHR-HEP------M",
  "HU": "10YHU-MAVIR----U",
  "IE-SEM": "10Y1001A1001A59C",
  "IT-Calabria": "10Y1001C--00096J",
  "IT-Centre-North": "10Y1001A1001A70O",
  "IT-Centre-South": "10Y1001A1001A71M",
  "IT-North": "10Y1001A1001A73I",
  "IT-SACOAC": "10Y1001A1001A885",
  "IT-SACODC": "10Y1001A1001A893",
  "IT-Sardinia": "10Y1001A1001A74G",
  "IT-Sicily": "10Y1001A1001A75E",
  "IT-South": "10Y1001A1001A788",
  "LT": "10YLT-1001A0008Q",
  "LV": "10YLV-1001A00074",
  "ME": "10YCS-CG-TSO---S",
  "MK": "10YMK-MEPSO----8",
  "NL": "10YNL----------L",
  "NO1": "10YNO-1--------2",
  "NO2": "10YNO-2--------T",
  "NO3": "10YNO-3--------J",
  "NO4": "10YNO-4--------9",
  "NO5": "10Y1001A1001A48H",
  "PL": "10YPL-AREA-----S",
  "PT": "10YPT-REN------W",
  "RO": "10YRO-TEL------P",
  "RS": "10YCS-SERBIATSOV",
  "SE1": "10Y1001A1001A44P",
  "SE2": "10Y1001A1001A45N",
  "SE3": "10Y1001A1001A46L",
  "SE4": "10Y1001A1001A47J",
  "SI": "10YSI-ELES-----O",
  "SK": "10YSK-SEPS-----K"
}
OFFSHORE = set('BE DE-LU DK1 DK2 FI FR IE-SEM IT-South IT-Sardinia IT-Sicily NO1 NO2 NO3 NO4 NO5 NL PL PT SE1 SE2 SE3 SE4 ES'.split())
remaining=24
deadline=float('inf')


class BatchLimit(Exception):
    pass


def fetch_series(code, fuel, a, b, key):
    global remaining
    kind = 'A65' if fuel == 'load' else 'A75'
    for attempt in range(2):
        if remaining<=0 or time.monotonic()>=deadline:
            raise BatchLimit()
        remaining-=1
        try:
            xml = download(kind, a, b, key, ZONES[code], None if kind == 'A65' else fuel)
            if b'No matching data' in xml:
                return {}
            return parse(xml, kind, a, b, ZONES[code]).get(fuel, {})
        except (RatePaused,BatchLimit):
            raise
        except HTTPError as exc:
            if exc.code == 400 and b'No matching data' in exc.read(4096):
                return {}
            if exc.code in (500,502,503,504,599) and b-a>100*86400:
                mid=(a+b)//1800*900
                return {**fetch_series(code,fuel,a,mid,key),**fetch_series(code,fuel,mid,b,key)}
            if exc.code == 429:
                raise RatePaused() from None
            if attempt or exc.code in (400,401,403):
                raise
        except Exception:
            # Large responses can time out. Retry as two shorter periods.
            if b-a>100*86400:
                mid=(a+b)//1800*900
                return {**fetch_series(code,fuel,a,mid,key),**fetch_series(code,fuel,mid,b,key)}
            if attempt:
                raise
        time.sleep(2)


def midnight(date):
    return int(dt.datetime.combine(date, dt.time(), tzinfo=BERLIN).timestamp())


def totals(start, end, series, zone=None):
    days = {}
    while start < end:
        tomorrow = start+dt.timedelta(days=1)
        a,b = midnight(start),midnight(tomorrow)
        total = count = 0
        # No Polish offshore fleet before the first July 2026 reporting period.
        pre_offshore=zone=='PL' and start<dt.date(2026,7,6)
        for t in range(a,b,900):
            if all(t in values or (pre_offshore and k=='B18') for k,values in series.items()):
                total += max(0,series['load'][t]-sum(v[t] for k,v in series.items() if k!='load' and t in v))
                count += 1
        days[start.isoformat()[5:]] = [round(total/4000,4),count,(b-a)//900]
        start = tomorrow
    return days


def build(folder, code, year, end, key, month=0):
    file = folder/f'{code}-{year}.json'
    cached = json.loads(file.read_text()) if file.exists() else {}
    if not month and cached.get('end') == str(end) and (not cached.get('missing') or time.time()-file.stat().st_mtime<7*86400):
        return cached
    start = dt.date(year,1,1)
    if month:
        start=dt.date(year,month,1)
        end=min(end,dt.date(year+month//12,month%12+1,1))
    elif cached.get('days'):
        start = max(start,dt.date.fromisoformat(cached['end'])-dt.timedelta(days=2))
    if month:
        # Restrict repairs to the span containing incomplete days.
        gaps = [dt.date.fromisoformat(f'{year}-{day}')
                for day,(_,valid,total) in cached.get('days',{}).items()
                if int(day[:2]) == month and valid < total]
        if gaps:
            start=max(start,min(gaps)-dt.timedelta(days=1))
            end=min(end,max(gaps)+dt.timedelta(days=2))
    a,b = midnight(start),midnight(end)
    series = {}
    for fuel in ['load','B16','B19']+(['B18'] if code in OFFSHORE else []):
        part = folder/f'{code}-{year}-{fuel}-{a}-{b}.part'
        if part.exists():
            values = {int(k):v for k,v in json.loads(part.read_text()).items()}
        else:
            values = fetch_series(code,fuel,a,b,key)
            if values:
                save(part,values)
        if not values:
            if fuel=='B18' and fuel not in cached.get('fuels',[]):
                continue
            if cached.get('days'):
                return cached
            result = dict(end=str(end),missing=fuel,days={})
            save(file,result)
            return result
        series[fuel]=values
    days=cached.get('days',{}).copy()
    for day,entry in totals(start,end,series,code).items():
        if day not in days or entry[1]>=days[day][1]:
            days[day]=entry
    result = dict(end=cached['end'] if month else str(end),fuels=list(series),days=days)
    save(file,result)
    for part in folder.glob(f'{code}-{year}-*-{a}-{b}.part'):
        part.unlink()
    return result


def tasks(folder,today,now,history):
    due=[]
    for year in (2026,2025):
        end=min(today,dt.date(year+1,1,1))
        if end<=dt.date(year,1,1):
            continue
        for code in ZONES:
            name=f'{code}-{year}'
            file=folder/(name+'.json')
            row=json.loads(file.read_text()) if file.exists() else {}
            # Check new days first. Revisit missing feeds weekly, including
            # closed years. Rotate incomplete months independently.
            if row.get('missing'):
                if now-file.stat().st_mtime<7*86400:
                    continue
                month=0
            elif row.get('end')!=str(end):
                month=0
            else:
                bad={}
                for day,(_,valid,total) in row.get('days',{}).items():
                    if valid<total:
                        m=int(day[:2])
                        bad[m]=bad.get(m,0)+total-valid
                # First repair years close to publication, then improve
                # already published years. Keep new daily imports ahead.
                expected=(midnight(end)-midnight(dt.date(year,1,1)))//900
                needed=sum(bad.values())-expected//100
                first=True
                for m,missing in sorted(bad.items(),key=lambda item:-item[1]):
                    tag=f'{name}-{m}'
                    if history.get(tag,0)<=now:
                        priority=2 if needed>0 else 3
                        rank=(0 if first and missing>=needed else 1,max(0,needed),-year,-missing)
                        first=False
                        due.append((priority,rank,tag,code,year,end,m))
                continue
            if history.get(name,0)<=now:
                due.append((1 if not row.get('days') else 0,history.get(name,0),name,code,year,end,month))
    return sorted(due)


def publish_mysql(folder):
    import subprocess
    from pathlib import Path
    import shutil
    node=shutil.which("node")
    script=Path(__file__).resolve().with_name('preview.js')
    if node and script.is_file() and 'GAP_PUBLISH_CLI' in script.read_text():
        try:
            job=subprocess.run([node,str(script),'--publish-gap'],timeout=70,stderr=subprocess.DEVNULL)
            if job.returncode==0:
                return
        except (OSError,subprocess.TimeoutExpired):
            pass
    # Some Hostinger cron environments do not include Node on PATH.
    # Wake the V4 web worker only after an update. No token, data or
    # database credentials are sent. Only the DB writer marks success.
    import urllib.request
    from residual import NoRedirect
    request=urllib.request.Request('https://test.enerlyzer.org/',method='HEAD')
    with urllib.request.build_opener(NoRedirect()).open(request,timeout=25) as response:
        print('V4 worker wake',response.status)


def merge_inputs(folder,code,year,end,updates):
    import shutil,subprocess
    from pathlib import Path
    node=shutil.which("node") or "/opt/alt/alt-nodejs24/root/usr/bin/node"
    start=dt.date(year,1,1)
    first=midnight(start)
    payload=dict(zone=code,year=year,first=first,end=midnight(end),updates=updates)
    result=subprocess.run([node,str(Path(__file__).with_name('preview.js')),'--gap-inputs'],
        input=json.dumps(payload),capture_output=True,text=True,timeout=22,check=True)
    data=json.loads(result.stdout)
    file=folder/f'{code}-{year}.json'
    cached=json.loads(file.read_text()) if file.exists() else {}
    fuels=['load','B16','B19']
    if code in OFFSHORE:
        if 'B18' in cached.get('fuels',[]) or any(v is not None for v in data.get('B18',[])):
            fuels.append('B18')
        elif not cached.get('days'):
            return
    if not all(any(v is not None for v in data.get(k,[])) for k in fuels):return
    series={k:{first+900*i:v for i,v in enumerate(data[k]) if v is not None} for k in fuels}
    days=cached.get('days',{})
    changed=False
    for d,entry in totals(start,end,series,code).items():
        if entry[1]>days.get(d,[0,0])[1]:
            days[d]=entry
            changed=True
    if changed:
        # Keep the regular daily job due if the final day is still missing.
        last=(end-dt.timedelta(days=1)).strftime('%m-%d')
        until=str(end) if last in days else cached.get('end',str(start))
        save(file,dict(end=until,days=days,fuels=fuels))


def backfill_inputs(folder,today):
    """Bounded, resumable import. Track attempted feeds separately from valid samples."""
    from concurrent.futures import ThreadPoolExecutor
    state=folder/'input-progress.json'
    progress=json.loads(state.read_text()) if state.exists() else {}
    queue=[]
    for year in (2026,2025):
        end=min(today,dt.date(year+1,1,1))
        if end<=dt.date(year,1,1):continue
        for code in ZONES:
            name=f'{code}-{year}'
            file=folder/(name+'.json')
            row=json.loads(file.read_text()) if file.exists() else {}
            missing=sum(t-v for g,v,t in row.get('days',{}).values())
            for fuel in ['load','B16','B19']+(['B18'] if code in OFFSHORE else []):
                tag=name+'-'+fuel
                rec=progress.get(tag,{})
                if rec.get('end')==str(end) or rec.get('retry',0)>time.time():continue
                rank=0 if missing>340 else 1 if not row.get('days') else 2
                queue.append((rank,-year,code,fuel,tag,end))
    if not queue:return
    key=token()
    def read(job):
        _,ny,code,fuel,tag,end=job
        prior=progress.get(tag,{}).get('end')
        start=dt.date(-ny,1,1)
        if prior:start=max(start,dt.date.fromisoformat(prior)-dt.timedelta(days=2))
        a,b=midnight(start),midnight(end)
        kind='A65' if fuel=='load' else 'A75'
        try:
            xml=download(kind,a,b,key,ZONES[code],None if fuel=='load' else fuel,timeout=75)
            if b'No matching data' in xml:values={}
            else:
                values=parse(xml,kind,a,b,ZONES[code]).get(fuel,{})
                if not values:raise ValueError('empty series')
        except HTTPError as exc:
            if exc.code!=400 or b'No matching data' not in exc.read(4096):raise
            values={}
        return [a,[values.get(i) for i in range(a,b,900)]]
    print('V4 input feeds pending',len(queue))
    for block in (0,3,6):
        if time.monotonic()+82>deadline or remaining<block+3:break
        jobs=sorted(queue)[block:block+3]
        if not jobs:break
        groups={}
        with ThreadPoolExecutor(max_workers=3) as pool:
            futures=[pool.submit(read,j) for j in jobs]
            for job,future in zip(jobs,futures):
                _,ny,c,fuel,tag,end=job
                try:
                    groups.setdefault((c,-ny,end),{})[fuel]=future.result()
                except Exception as exc:
                    progress.setdefault(tag,{})['retry']=time.time()+1800
                    print('V4 input retry',tag,type(exc).__name__,getattr(exc,'code',0))
        for (c,y,end),updates in groups.items():
            if not updates:continue
            merge_inputs(folder,c,y,end,updates)
            for fuel,(_,values) in updates.items():
                tag=f'{c}-{y}-{fuel}'
                progress[tag]=dict(end=str(end),reported=len(values)-values.count(None))
                print('V4 input saved',tag,progress[tag]['reported'])
        save(state,progress)


def batch(folder):
    global deadline, remaining
    with (folder/'lock').open('a') as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            print('V4 comparison already running')
            return
        marker=folder/'mysql-sync-v2'
        state=folder/'queue.json'
        history=json.loads(state.read_text()) if state.exists() else {}
        today=dt.datetime.now(BERLIN).date()
        jobs=tasks(folder,today,time.time(),history)
        deadline=time.monotonic()+220
        remaining=24
        for _,_,tag,code,year,end,month in jobs[:4]:
            if remaining<=0 or time.monotonic()>=deadline:
                break
            history[tag]=time.time()+1800
            save(state,history)
            try:
                row=build(folder,code,year,end,token(),month)
                if month:
                    history[tag]=time.time()+7*86400
                elif row.get('end')==str(end):
                    history.pop(tag,None)
                coverage=sum(day[1] for day in row.get('days',{}).values())
                print(tag, row.get('missing','ok'),coverage)
            except (RatePaused,BatchLimit) as exc:
                print(tag,type(exc).__name__)
                break
            except Exception as exc:
                print(tag,type(exc).__name__,getattr(exc,'code',0))
            save(state,history)
        if (folder/'input-progress.json').exists():
            try:
                backfill_inputs(folder,today)
            except Exception as exc:
                print('V4 input deferred',type(exc).__name__)
        if not marker.exists() or any(p.stat().st_mtime>marker.stat().st_mtime for p in folder.glob('*-20??.json')):
            try:
                publish_mysql(folder)
            except Exception as exc:
                print('V4 publish deferred',type(exc).__name__)
        print('V4 comparison',len(jobs),'queued at start,',24-remaining,'attempts')


def main():
    folder=account()/'.enerlyzer-preview'/'zones-v1'
    folder.mkdir(mode=0o700,parents=True,exist_ok=True)
    if sys.argv[1:]==['--batch']:
        batch(folder)
        return
    # Page loads only read published snapshots. They never start a backfill.
    for file in folder.glob('*-20??.json'):
        code,year=file.stem.rsplit('-',1)
        if code in ZONES and year in ('2025','2026'):
            print(json.dumps([int(year),code,json.loads(file.read_text())]))


if __name__ == '__main__':
    main()
