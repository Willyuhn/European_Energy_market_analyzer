import importlib, unittest,tempfile,threading,time
from pathlib import Path
from unittest.mock import patch
import residual
class Scheduler(unittest.TestCase):
 def setUp(self):
  tmp=tempfile.TemporaryDirectory()
  self.addCleanup(tmp.cleanup)
  with patch.object(residual,'account',return_value=Path(tmp.name)):
   import market_sync
   self.m=importlib.reload(market_sync)
  self.stats=dict(attempts=0,saved=0,errors={},publish_seconds=0)
  self.h={}
  self.work=[(str(i),('PL','A75',i)) for i in range(12)]
 def test_refill(self):
  event=threading.Event()
  def fake(job):
   if job[2]==0: self.assertTrue(event.wait(1))
   if job[2]==2:event.set()
   if job[2]==5: raise TimeoutError()
  with patch.object(self.m,'fetch',fake),patch.object(self.m,'ingest') as ingest:
   self.m.pump(self.work,self.h,time.monotonic()+2,self.stats,2)
   ingest.assert_called_once_with('PL')
  self.assertEqual(self.stats['saved'],11)
  self.assertGreater(self.h['5']['retry'],time.time())
 def test_stop(self):
  with patch.object(self.m,'fetch',side_effect=residual.RatePaused()):
   self.m.pump(self.work,self.h,time.monotonic()+2,self.stats,1)
  self.assertEqual(self.stats['attempts'],1)
  self.assertTrue(self.stats['paused'])
 def test_one_sql_call_per_zone(self):
  m=self.m
  m.save(m.root/'PL-A65-1.json',{'load':[500]*35040})
  m.save(m.root/'PL-A75-1.json',{'B04':[10]*2976})
  m.save(m.root/'PL-A68-2025.json',{'B16':14000})
  with patch.object(m,'sql') as sql:
   m.ingest('PL')
   m.ingest('PL')
   self.assertEqual(sql.call_count,1)
   payload=sql.call_args.kwargs
   self.assertEqual(len(payload['days']),365)
   self.assertEqual(payload['annual'][2025]['B16'],14000)
   self.assertTrue(payload['build'])
   self.assertEqual(payload['days'][0][2]['B04'][0],10)
   self.assertEqual(sum(len(s['load']) for _,_,s in payload['days']),35040)
   self.assertEqual(set(len(s['load']) for _,_,s in payload['days']),{92,96,100})
