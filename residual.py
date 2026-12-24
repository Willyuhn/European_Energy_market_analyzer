"""DE-LU pilot. Standard library only, independent of production ETL and MySQL."""
import datetime as dt
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
import pwd
import re
import sqlite3
import sys
import fcntl
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path
from zoneinfo import ZoneInfo

ZONE = "10Y1001A1001A82H"
WEEKS = ["2025-01-13", "2025-04-14", "2025-07-14", "2025-10-20"]
WEEKS += [(dt.date.fromisoformat(w) - dt.timedelta(days=7)).isoformat() for w in WEEKS]
BERLIN = ZoneInfo("Europe/Berlin")


def bounds(week):
    start = dt.datetime.fromisoformat(week).replace(tzinfo=BERLIN)
    return tuple(int((start + dt.timedelta(days=d)).timestamp()) for d in (0, 7))


def account():
    # Passenger can set HOME to the application directory.
    roots = [Path(pwd.getpwuid(os.getuid()).pw_dir), Path.home(), *Path(__file__).resolve().parents]
    for root in roots:
        if (root / "enerlyzer-etl" / ".env").is_file():
            return root
    raise ValueError("configuration")


def token():
    # Do not source the ETL file or propagate any of its settings.
    pattern = re.compile(r'^\s*(?:export\s+)?(?:ENTSO_?E|TP)_?(?:API_?)?(?:SECURITY_?)?(?:TOKEN|KEY)\s*=\s*["\x27]?([A-Za-z0-9._-]{12,})', re.I)
    with (account() / "enerlyzer-etl" / ".env").open() as config:
        for line in config:
            match = pattern.match(line)
            if match:
                return match[1]
    raise ValueError("configuration")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class RatePaused(Exception):
    pass


def request_gate(pause=0):
    """One clock for every V4 process and thread, including retries."""
    folder = account()/'.enerlyzer-preview'
    folder.mkdir(mode=0o700,parents=True,exist_ok=True)
    state = folder/'entsoe-next'
    with (folder/'entsoe-lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        now = time.time()
        due = float(state.read_text()) if state.exists() else 0
        if pause:
            due = max(due,now+pause)
        else:
            if due-now>2:
                raise RatePaused()
            if due>now:
                time.sleep(due-now)
            due = max(due,time.time())+1.02
        tmp=state.with_suffix('.tmp')
        tmp.write_text(str(due))
        tmp.replace(state)


def download(kind, start, end, key, zone=ZONE, fuel=None, timeout=34):
    stamp = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y%m%d%H%M")
    domain = "in_Domain" if kind in ("A75","A68") else "outBiddingZone_Domain"
    params = {"documentType": kind, "processType": "A33" if kind == "A68" else "A16", domain: zone,
              "periodStart": stamp(start), "periodEnd": stamp(end), "securityToken": key}
    if fuel:
        params["psrType"] = fuel
    url = "https://web-api.tp.entsoe.eu/api?" + urllib.parse.urlencode(params)
    opener = urllib.request.build_opener(NoRedirect())
    request_gate()
    try:
        with opener.open(url, timeout=timeout) as response:
            return response.read(12_000_000)
    except urllib.error.HTTPError as error:
        if error.code == 429:
            retry = (error.headers or {}).get('Retry-After','')
            request_gate(max(610,int(retry) if retry.isdigit() else 0))
            raise RatePaused() from None
        raise


def stamp(s):
    return int(dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())


def parse(xml, kind, start, end, zone=ZONE, include_consumption=False):
    root = ET.fromstring(xml)
    for tag in root.iter():
        tag.tag = tag.tag.split("}")[-1]
    series = {}
    for ts in root.findall(".//TimeSeries"):
        direction = "in" if kind == "A75" else "out"
        area = ts.findtext(direction + "BiddingZone_Domain.mRID")
        code = ts.findtext("MktPSRType/psrType") if kind == "A75" else "load"
        if area != zone:
            if not (include_consumption and kind == "A75" and
                    ts.findtext("outBiddingZone_Domain.mRID") == zone and
                    code in ("B02","B03","B04","B05","B06","B07","B08","B16","B18","B19")):
                continue
            code = "C" + code[1:]
        if not code or ts.findtext("quantity_Measure_Unit.name") != "MAW":
            raise ValueError("unit")
        curve = ts.findtext("curveType", "A01")
        if curve not in ("A01", "A03"):
            raise ValueError("curve")
        points = series.setdefault(code, {})
        for period in ts.findall("Period"):
            left = stamp(period.findtext("timeInterval/start"))
            right = stamp(period.findtext("timeInterval/end"))
            step = {"PT15M":900, "PT30M":1800, "PT60M":3600, "PT1H":3600}[period.findtext("resolution")]
            raw = sorted((left + (int(p.findtext("position"))-1)*step, float(p.findtext("quantity")))
                         for p in period.findall("Point"))
            for i, (t, value) in enumerate(raw):
                if not left <= t < right or not math.isfinite(value) or value < 0:
                    raise ValueError("point")
                stop = (raw[i+1][0] if i+1 < len(raw) else right) if curve == "A03" else t+step
                for slot in range(max(t, start), min(stop, end), 900):
                    if points.setdefault(slot, value) != value:
                        raise ValueError("conflicting intervals")
    return series


def combine(generation, load, start, end):
    series = {**generation, **load}
    required = {"load","B01","B02","B04","B05","B11","B16","B18","B19"}
    if not required.issubset(series):
        raise ValueError("coverage")
    # Keep every reported generation type. A missing interval is never a measured zero.
    return {code:[values.get(t) for t in range(start,end,900)] for code,values in series.items()}


def capacity(xml, year, zone=ZONE):
    root = ET.fromstring(xml)
    for tag in root.iter():
        tag.tag = tag.tag.split("}")[-1]
    result = {}
    for ts in root.findall(".//TimeSeries"):
        code = ts.findtext("MktPSRType/psrType")
        if code not in ("B02", "B03", "B04", "B05", "B06", "B07", "B08", "B16", "B18", "B19", "B25"):
            continue
        if ts.findtext("inBiddingZone_Domain.mRID") != zone or ts.findtext("quantity_Measure_Unit.name") != "MAW":
            continue
        for period in ts.findall("Period"):
            if not stamp(period.findtext("timeInterval/start")) <= bounds(f"{year}-06-01")[0] < stamp(period.findtext("timeInterval/end")):
                continue
            for point in period.findall("Point"):
                value = float(point.findtext("quantity"))
                if not math.isfinite(value) or value < 0 or result.setdefault(code, value) != value:
                    raise ValueError("conflicting intervals")
    if not result:
        raise ValueError("coverage")
    return result


def annual():
    folder = account() / ".enerlyzer-preview"
    folder.mkdir(mode=0o700, exist_ok=True)
    def retrieve(year):
        file = folder / f"net-fleet-mw-{year}.json"
        try:
            if file.is_file():
                return json.loads(file.read_text())
            a,b = bounds(f"{year}-06-01")
            row = capacity(download("A68",a,b,token()),year)
            temp = file.with_suffix(f".{os.getpid()}.tmp")
            temp.write_text(json.dumps(row))
            temp.replace(file)
            return row
        except Exception as exc:
            previous = folder / f"net-mw-{year}.json"
            if previous.is_file():
                return json.loads(previous.read_text())
            return {"error":type(exc).__name__}
    with ThreadPoolExecutor(max_workers=2) as pool:
        return json.dumps(dict(zip([2025,2026],pool.map(retrieve,[2025,2026]))))


def get(week):
    if week not in WEEKS:
        raise ValueError("week")
    start, end = bounds(week)
    folder = account() / ".enerlyzer-preview"
    folder.mkdir(mode=0o700, exist_ok=True)
    with sqlite3.connect(folder / "pilot.sqlite", timeout=35) as db:
        db.execute("CREATE TABLE IF NOT EXISTS weeks (day TEXT PRIMARY KEY, payload TEXT)")
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT payload FROM weeks WHERE day=?", (week,)).fetchone()
        if row:
            return row[0]
        key = token()
        def retrieve(kind):
            xml = download(kind,start,end,key)
            result = parse(xml,kind,start,end)
            return result
        with ThreadPoolExecutor(max_workers=2) as pool:
            data = list(pool.map(retrieve, ("A75","A65")))
        payload = json.dumps(dict(start=start, series=combine(*data,start,end)), separators=(",",":"))
        db.execute("INSERT INTO weeks VALUES (?,?)", (week,payload))
        return payload


if __name__ == "__main__":
    try:
        print(annual() if sys.argv[1]=="capacity" else get(sys.argv[1]))
    except Exception as exc:
        # Never log exception bodies, URLs or credentials.
        label = str(exc) if type(exc) is ValueError and str(exc) in (
            "configuration","coverage","unit","point","curve","conflicting intervals") else type(exc).__name__
        print(json.dumps({"error": label, "status": getattr(exc, "code", None)}))
