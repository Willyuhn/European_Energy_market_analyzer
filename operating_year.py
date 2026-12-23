"""Bounded DE-LU 2025 import for V4. No production database or recurring job."""
import datetime as dt
import fcntl
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from residual import BERLIN, account, token, download, parse, combine

def edge(month):
    return int(dt.datetime(2025 + month//13, month if month<=12 else 1, 1, tzinfo=BERLIN).timestamp())

def aggregate(series):
    def group(codes,i):
        numbers = [series[k][i] for k in codes if k in series]
        return sum(numbers) if numbers and None not in numbers else None
    return [[load,series["B16"][i],group(["B18","B19"],i),
             group(["B01","B09","B11","B12","B13","B15"],i),
             group(["B02","B03","B04","B05","B06","B07","B08"],i)]
            for i,load in enumerate(series["load"])]

def demonstrated(gen):
    # Highest coincident output is not required: each fuel may peak separately.
    # This is an empirical dispatch envelope, not outage or unit telemetry.
    return {k:max((v for v in gen[k] if v is not None),default=None)
            for k in ("B02","B03","B04","B05","B06","B07","B08") if k in gen}

def save(file, value):
    tmp=file.with_suffix(".tmp")
    tmp.write_text(json.dumps(value,separators=(",",":"),allow_nan=False))
    tmp.replace(file)

def build():
    folder=account()/".enerlyzer-preview"/"hours-2025"
    folder.mkdir(mode=0o700,parents=True,exist_ok=True)
    with (folder/"lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        output=folder/"annual-fleet-v1.json"
        if output.exists():
            return output.read_text()
        key=token()
        def fetch(job):
            month,kind=job
            file=folder/f"{month}-{kind}.json"
            if file.exists():
                return
            a,b=edge(month),edge(month+1)
            for attempt in range(2):
                try:
                    parsed=parse(download(kind,a,b,key),kind,a,b)
                    if not parsed:
                        raise ValueError()
                    save(file,{k:[v.get(t) for t in range(a,b,900)] for k,v in parsed.items()})
                    return
                except Exception as e:
                    # Do not log request URLs or response text.
                    print("year import",month,kind,type(e).__name__,getattr(e,"code",None),file=sys.stderr,flush=True)
                    if not attempt:
                        time.sleep(3)
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(fetch,[(m,k) for m in range(1,13) for k in ("A75","A65")]))
        rows=[]
        demonstrated_mw={}
        for m in range(1,13):
            gen,load=[json.loads((folder/f"{m}-{k}.json").read_text()) for k in ("A75","A65")]
            required={"B01","B02","B04","B05","B11","B16","B18","B19"}
            if not required.issubset(gen) or "load" not in load:
                raise ValueError()
            demonstrated_mw[m]=demonstrated(gen)
            rows.extend(aggregate({**gen,**load}))
        if len(rows)!=35040:
            raise ValueError()
        save(output,{"year":2025,"start":edge(1),"rows":rows,"demonstratedMW":demonstrated_mw})
        return output.read_text()

if __name__=="__main__":
    try:
        print(build())
    except Exception as exc:
        print(json.dumps({"error":type(exc).__name__}))
