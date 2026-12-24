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
