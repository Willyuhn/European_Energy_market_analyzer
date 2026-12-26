"""Publish measured residual load independently of the trading model."""
import datetime as dt
import json
import subprocess
import sys
import market_sync as m
app=m.root.parent.parent/'domains/test.enerlyzer.org/hbuilds/current/nodejs'
def write(**job):
    subprocess.run([m.node,str(m.root/'residual_db.js' if (m.root/'residual_db.js').exists() else app/'market_db.js')],cwd=app,input=json.dumps(job),text=True,check=True,timeout=60)
write(residualInit=True)
for year in (2025,2026):
    if len(sys.argv)>1 and str(year) not in sys.argv:continue
    start=dt.date(year,1,1)
    end=min(dt.date(year+1,1,1),m.today)
    edges=[(m.midnight(dt.date(year+i//12,1+i%12,1))-m.midnight(start))//900 for i in range(13)]
    for zone in m.zones:
        write(zone=zone,year=year,edges=edges,cutoff=(m.midnight(end)-m.midnight(start))//900,
              through=str(end-dt.timedelta(days=1)),build=True,residualOnly=True)
    print('finished',year)
