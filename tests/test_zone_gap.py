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

    def test_shared_rate_gate_and_cooldown(self):
        import residual
        clock=[1000.]
        def sleep(seconds):
            clock[0]+=seconds
        with tempfile.TemporaryDirectory() as root, patch.object(residual,'account',return_value=Path(root)), patch('time.time',side_effect=lambda:clock[0]), patch('time.sleep',side_effect=sleep):
            for _ in range(61):
                residual.request_gate()
            self.assertGreater(clock[0],1060)
            residual.request_gate(610)
            clock[0]+=600
            with self.assertRaises(residual.RatePaused):
                # Ten seconds left on the shared pause.
                residual.request_gate()
            clock[0]+=10
            residual.request_gate()

    def test_repair_keeps_year_end_and_better_days(self):
        with tempfile.TemporaryDirectory() as root:
            data={'days':{'01-01':[50,96,96],'01-02':[0,0,96],'12-01':[5,96,96]},'end':'2026-01-01','fuels':['load','B16','B19']}
            gap.save(Path(root)/'AT-2025.json',data)
            def read(code,fuel,a,b,key):
                return dict.fromkeys(range(a+86400,b,900),4000 if fuel=='load' else 1000)
            with patch.object(gap,'fetch_series',side_effect=read):
                result=gap.build(Path(root),'AT',2025,dt.date(2026,1,1),'test',1)
                self.assertEqual(result['end'],'2026-01-01')
                self.assertEqual(result['days']['01-01'],[50,96,96])
                self.assertEqual(result['days']['01-02'],[48,96,96])
                self.assertEqual(result['days']['12-01'],[5,96,96])

    def test_snapshot_never_requests_a_token_or_calls_entsoe(self):
        with tempfile.TemporaryDirectory() as root, patch.object(gap,'account',return_value=Path(root)), patch.object(gap,'token') as key, patch.object(gap,'download') as fetch, patch('sys.argv',['zone_gap.py','--snapshot']):
            gap.main()
            key.assert_not_called()
            fetch.assert_not_called()

    def test_batch_is_bounded_and_skips_overlapping_job(self):
        import fcntl
        with tempfile.TemporaryDirectory() as root, patch.object(gap,'token',return_value='test'), patch.object(gap,'build',return_value={'days':{}}) as build, patch('builtins.print'), patch.object(gap,'publish_mysql'):
            folder=Path(root)
            with (folder/'lock').open('a') as lock:
                fcntl.flock(lock,fcntl.LOCK_EX)
                gap.batch(folder)
                build.assert_not_called()
            gap.batch(folder)
            self.assertEqual(build.call_count,4)
            first=build.call_args_list[0].args[1:3]
            gap.batch(folder)
            self.assertNotIn(first,[c.args[1:3] for c in build.call_args_list[4:]])

    def test_published_bars_use_all_intervals_and_preserve_missing_days(self):
        import json
        with tempfile.TemporaryDirectory() as root:
            folder=Path(root)
            for zone,scale in [('BE',3),('AT',2),('DE-LU',0),('PL',1)]:
                days={}
                for i in range(365):
                    day=dt.date(2025,1,1)+dt.timedelta(days=i)
                    n=(gap.midnight(day+dt.timedelta(days=1))-gap.midnight(day))//900
                    days[day.strftime('%m-%d')]=[scale*n/4,n,n]
                if zone=='PL':
                    del days['01-01']
                    del days['01-02']
                    del days['01-03']
                    del days['01-04']
                gap.save(folder/f'{zone}-2025.json',{'days':days})
            import sqlite3
            import publish_gap
            db=sqlite3.connect(':memory:')
            db.create_function('DATE_FORMAT',2,lambda d,fmt:dt.date.fromisoformat(d).strftime(fmt))
            db.execute('CREATE TABLE enerlyzer_gap_daily_v1(zone,day_date,gap_gwh,valid_slots,expected_slots)')
            today=dt.date(2026,1,5)
            db.executemany('INSERT INTO enerlyzer_gap_daily_v1 VALUES (?,?,?,?,?)',publish_gap.source_rows(folder,today))
            bars={f'{y}/{m or "all"}/{z}':v for y,m,z,v in publish_gap.charts(db.cursor(),today)}
            db.close()
            self.assertEqual(bars['2025/all/all']['codes'],['BE','AT','DE-LU'])
            self.assertEqual(bars['2025/all/all']['values'],[26280,17520,0])
            self.assertEqual(bars['2025/all/AT']['values'][2],1486)
            self.assertEqual(bars['2025/all/AT']['values'][9],1490)
            self.assertEqual(bars['2025/1/PL']['values'][:5],[None]*4+[24])
            self.assertEqual(bars['2026/all/all']['last'],'01-04')
            self.assertEqual(bars['2026/2/all']['last'],None)
