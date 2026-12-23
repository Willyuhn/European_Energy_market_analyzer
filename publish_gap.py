"""Publish public positive residual energy to two dedicated MySQL tables."""
import calendar
import datetime as dt
import json
from pathlib import Path
from residual import account, BERLIN
from zone_gap import ZONES, midnight

DAILY = """CREATE TABLE IF NOT EXISTS enerlyzer_gap_daily_v1 (
  zone VARCHAR(32) NOT NULL, day_date DATE NOT NULL, gap_gwh DECIMAL(14,4) NOT NULL,
  valid_slots SMALLINT UNSIGNED NOT NULL, expected_slots SMALLINT UNSIGNED NOT NULL,
  PRIMARY KEY(zone,day_date)) ENGINE=InnoDB"""
CHARTS = """CREATE TABLE IF NOT EXISTS enerlyzer_gap_charts_v1 (
  year_id SMALLINT UNSIGNED NOT NULL, month_id TINYINT UNSIGNED NOT NULL,
  zone VARCHAR(32) NOT NULL, payload TEXT NOT NULL,
  PRIMARY KEY(year_id,month_id,zone)) ENGINE=InnoDB"""


def source_rows(folder,today):
    for year in (2025,2026):
        for zone in ZONES:
            file=folder/f'{zone}-{year}.json'
            if not file.exists():
                continue
            for day,(gwh,valid,expected) in json.loads(file.read_text()).get('days',{}).items():
                date=dt.date.fromisoformat(f'{year}-{day}')
                if date>=today:
                    continue
                if not (0<=valid<=expected and 0<=gwh<1e9 and
                        expected==(midnight(date+dt.timedelta(days=1))-midnight(date))//900):
                    raise ValueError('bad interval coverage')
                yield zone,date,float(gwh),valid,expected


def charts(cursor,today):
    for year in (2025,2026):
        first=dt.date(year,1,1)
        end=min(today,dt.date(year+1,1,1))
        if end<=first:
            continue
        days=[first+dt.timedelta(days=i) for i in range((end-first).days)]
        series={}
        # Sum unrounded daily energy. A missing calendar day invalidates
        # the period, as in the original browser calculation.
        for expr in ("DATE_FORMAT(day_date,'%m-%d')","DATE_FORMAT(day_date,'%m')","'all'"):
            cursor.execute(f"""SELECT zone,{expr} AS bucket,COUNT(*),
                CASE WHEN SUM(valid_slots)*100>=SUM(expected_slots)*99
                     THEN ROUND(SUM(gap_gwh),1) END
                FROM enerlyzer_gap_daily_v1
                WHERE day_date>='{first}' AND day_date<'{end}' GROUP BY zone,bucket""")
            for zone,key,count,value in cursor.fetchall():
                required=len(days) if key=='all' else (1 if '-' in key else min(calendar.monthrange(year,int(key))[1],(end-dt.date(year,int(key),1)).days))
                if count==required and value is not None:
                    series.setdefault(zone,{})[key]=float(value)
        for month in range(13):
            period=f'{month:02d}' if month else 'all'
            labels=([f'{month:02d}-{d:02d}' for d in range(1,calendar.monthrange(year,month)[1]+1)]
                    if month else [f'{m:02d}' for m in range(1,13)])
            last=next((d.strftime('%m-%d') for d in reversed(days) if not month or d.month==month),None)
            rank=sorted(((z,v[period]) for z,v in series.items() if period in v),key=lambda p:(-p[1],p[0]))
            yield year,month,'all',dict(year=year,last=last,codes=[z for z,_ in rank],values=[v for _,v in rank])
            for zone in ZONES:
                yield year,month,zone,dict(year=year,last=last,values=[series.get(zone,{}).get(k) for k in labels])


def publish(folder,conn,today):
    cursor=conn.cursor()
    cursor.execute('SELECT 1 FROM energy_prices LIMIT 1')
    if not cursor.fetchone():
        raise ValueError('wrong database')
    cursor.execute(DAILY)
    cursor.execute(CHARTS)
    cursor.execute('SELECT zone,day_date,gap_gwh,valid_slots,expected_slots FROM enerlyzer_gap_daily_v1')
    old={(z,d):(float(g),n,t) for z,d,g,n,t in cursor.fetchall()}
    changes=[]
    for z,d,g,n,t in source_rows(folder,today):
        prior=old.get((z,d))
        if not prior or (n>=prior[1] and prior!=(g,n,t)):
            changes.append((z,d,g,n,t))
    for i in range(0,len(changes),500):
        cursor.executemany("""INSERT INTO enerlyzer_gap_daily_v1
            (zone,day_date,gap_gwh,valid_slots,expected_slots) VALUES (%s,%s,%s,%s,%s)
            ON DUPLICATE KEY UPDATE gap_gwh=VALUES(gap_gwh),valid_slots=VALUES(valid_slots),
            expected_slots=VALUES(expected_slots)""",changes[i:i+500])
    cursor.execute('SELECT year_id,month_id,zone,payload FROM enerlyzer_gap_charts_v1')
    prior={(y,m,z):s for y,m,z,s in cursor.fetchall()}
    pending=[]
    for y,m,z,data in charts(cursor,today):
        payload=json.dumps(data,allow_nan=False,separators=(',',':'))
        if prior.get((y,m,z))!=payload:
            pending.append((y,m,z,payload))
    if pending:
        cursor.executemany("""INSERT INTO enerlyzer_gap_charts_v1
            (year_id,month_id,zone,payload) VALUES (%s,%s,%s,%s)
            ON DUPLICATE KEY UPDATE payload=VALUES(payload)""",pending)
    cursor.execute('SELECT COUNT(*) FROM enerlyzer_gap_daily_v1')
    count=cursor.fetchone()[0]
    cursor.execute("SELECT year_id,payload FROM enerlyzer_gap_charts_v1 WHERE month_id=0 AND zone='all'")
    check=[]
    for year,payload in cursor.fetchall():
        row=json.loads(payload)
        if 'DE-LU' not in row['codes']:
            raise ValueError('missing reference')
        check.append([year,len(row['codes']),len(payload),row['values'][row['codes'].index('DE-LU')]])
    conn.commit()
    print('MySQL gap days',count,'changed',len(changes),'charts changed',len(pending),'annual',check,flush=True)


def main():
    from dotenv import dotenv_values
    import mysql.connector
    base=account()
    db=dotenv_values(base/'enerlyzer-etl'/'.env',interpolate=False)
    conn=mysql.connector.connect(host=db['DB_HOST'],port=int(db.get('DB_PORT') or 3306),
        user=db['DB_USER'],password=db['DB_PASSWORD'],database=db.get('DB_NAME') or 'energy_market',
        connection_timeout=10,autocommit=False)
    try:
        publish(base/'.enerlyzer-preview'/'zones-v1',conn,dt.datetime.now(BERLIN).date())
    finally:
        conn.close()


if __name__=='__main__':
    try:
        main()
    except Exception as exc:
        print('Gap publish failed',type(exc).__name__,getattr(exc,'errno',0),flush=True)
        raise SystemExit(1)
