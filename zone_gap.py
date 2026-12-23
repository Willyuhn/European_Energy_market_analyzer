"""Read-only V4 comparison. Store only public data under the private preview cache."""
import datetime as dt
import fcntl
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.error import HTTPError
from residual import BERLIN, account, token, download, parse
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
gate = threading.Lock()
next_call = 0


def fetch_series(code, fuel, a, b, key):
    global next_call
    kind = 'A65' if fuel == 'load' else 'A75'
    for attempt in range(2):
        with gate:
            time.sleep(max(0, next_call-time.monotonic()))
            next_call = time.monotonic()+0.48
        try:
            xml = download(kind, a, b, key, ZONES[code], None if kind == 'A65' else fuel)
            if b'No matching data' in xml:
                return {}
            return parse(xml, kind, a, b, ZONES[code]).get(fuel, {})
        except HTTPError as exc:
            if exc.code == 400 and b'No matching data' in exc.read(4096):
                return {}
            if exc.code in (500,502,503,504,599) and b-a>100*86400:
                mid=(a+b)//1800*900
                return {**fetch_series(code,fuel,a,mid,key),**fetch_series(code,fuel,mid,b,key)}
            if exc.code == 429:
                with gate:
                    next_call = time.monotonic()+65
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


def totals(start, end, series):
    days = {}
    while start < end:
        tomorrow = start+dt.timedelta(days=1)
        a,b = midnight(start),midnight(tomorrow)
        total = count = 0
        for t in range(a,b,900):
            if all(t in values for values in series.values()):
                total += max(0,series['load'][t]-sum(v[t] for k,v in series.items() if k!='load'))
                count += 1
        days[start.isoformat()[5:]] = [round(total/4000,4),count,(b-a)//900]
        start = tomorrow
    return days


def build(folder, code, year, end, key):
    file = folder/f'{code}-{year}.json'
    cached = json.loads(file.read_text()) if file.exists() else {}
    if cached.get('end') == str(end):
        return cached
    start = dt.date(year,1,1)
    if cached.get('days'):
        start = max(start,dt.date.fromisoformat(cached['end'])-dt.timedelta(days=2))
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
    result = dict(end=str(end),fuels=list(series),days={**cached.get('days',{}),**totals(start,end,series)})
    save(file,result)
    for part in folder.glob(f'{code}-{year}-*.part'):
        part.unlink()
    return result


def main():
    folder = account()/'.enerlyzer-preview'/'zones-v1'
    folder.mkdir(mode=0o700,parents=True,exist_ok=True)
    today = dt.datetime.now(BERLIN).date()
    key = token()
    # Multiple web workers can share one importer. Waiting readers receive
    # each new zone as it lands, without duplicating its ENTSO-E requests.
    sent = {}
    def publish():
        for file in folder.glob('*-20??.json'):
            code,year=file.stem.rsplit('-',1)
            if code in ZONES and year in ('2025','2026'):
                stamp = file.stat().st_mtime_ns
                if sent.get(file)!=stamp:
                    print(json.dumps([int(year),code,json.loads(file.read_text())]),flush=True)
                    sent[file]=stamp
    publish()
    with (folder/'lock').open('a') as lock:
        while True:
            try:
                fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
                break
            except BlockingIOError:
                time.sleep(10)
                publish()
        publish()
        jobs = {}
        with ThreadPoolExecutor(max_workers=6) as pool:
            for code in sorted(ZONES,key=lambda c:c not in ('DE-LU','FR','ES','NL','PL','AT','BE')):
                for year in (2026,2025):
                    end = min(today,dt.date(year+1,1,1))
                    if end<=dt.date(year,1,1):
                        continue
                    file = folder/f'{code}-{year}.json'
                    if file.exists():
                        old = json.loads(file.read_text())
                        if old['end']==str(end):
                            continue
                    jobs[pool.submit(build,folder,code,year,end,key)] = (year,code)
            for future in as_completed(jobs):
                year,code = jobs[future]
                try:
                    row = future.result()
                except Exception as exc:
                    row = dict(error=type(exc).__name__,status=getattr(exc,'code',None))
                print(json.dumps([year,code,row]),flush=True)


if __name__ == '__main__':
    main()
