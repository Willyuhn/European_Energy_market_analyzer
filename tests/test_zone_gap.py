import datetime as dt
import unittest
from unittest.mock import patch
import tempfile
from pathlib import Path
import zone_gap as gap


class ZoneGap(unittest.TestCase):
    def test_summer_time_and_negative_intervals(self):
        for day,n in [('2025-03-30',92),('2025-10-26',100),('2026-03-29',92),('2026-10-25',100)]:
            start=dt.date.fromisoformat(day)
            end=start+dt.timedelta(days=1)
            times=range(gap.midnight(start),gap.midnight(end),900)
            values={k:dict.fromkeys(times,v) for k,v in [('load',3000),('B16',500),('B19',400),('B18',100)]}
            values['B16'][times[0]]=8000
            del values['B19'][times[1]]
            self.assertEqual(gap.totals(start,end,values)[day[5:]],[(n-2)/2,n-1,n])

    def test_no_data_is_not_zero_and_two_years_are_isolated(self):
        self.assertEqual(len(set(gap.ZONES.values())),45)
        with tempfile.TemporaryDirectory() as root:
            with patch.object(gap,'fetch_series',return_value={}) as fetch:
                for year in (2025,2026):
                    for _ in range(2):
                        record=gap.build(Path(root),'AT',year,dt.date(year,1,2),'test')
                        self.assertEqual(record['missing'],'load')
                        self.assertEqual(record['days'],{})
                self.assertEqual(fetch.call_count,2)

    def test_updates_only_recent_days(self):
        def read(code,fuel,a,b,key):
            return dict.fromkeys(range(a,b,900),{'load':4000,'B16':1000,'B19':1000}[fuel])
        with tempfile.TemporaryDirectory() as root, patch.object(gap,'fetch_series',side_effect=read) as fetch:
            gap.build(Path(root),'AT',2026,dt.date(2026,1,9),'test')
            result=gap.build(Path(root),'AT',2026,dt.date(2026,1,10),'test')
            self.assertEqual(len(result['days']),9)
            self.assertEqual(result['days']['01-09'],[48,96,96])
            self.assertEqual(fetch.call_args.args[2],gap.midnight(dt.date(2026,1,7)))

    def test_upstream_timeout_retries_smaller_windows(self):
        from urllib.error import HTTPError
        failure=HTTPError('test',599,'timeout',{},None)
        with patch.object(gap,'download',side_effect=[failure,b'a',b'b']) as fetch, patch.object(gap,'parse',side_effect=[{'load':{0:7}},{'load':{9000000:8}}]):
            values=gap.fetch_series('DK1','load',0,18000000,'test')
            self.assertEqual(values,{0:7,9000000:8})
            self.assertEqual(fetch.call_args_list[1].args[2],fetch.call_args_list[2].args[1])
