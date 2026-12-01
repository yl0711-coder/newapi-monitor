import importlib.util
from pathlib import Path
import signal
import subprocess
import sys
import types
import unittest
import tempfile
from unittest.mock import patch,Mock

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE));sys.path.insert(0,str(HERE.parent.parent/'deploy'))
import monitor_release_window as w
from monitor_release_readiness import Probe,ReleaseReadiness,Action

class Clock:
    def __init__(self):self.now=0.
    def __call__(self):return self.now
    def sleep(self,n):self.now+=n

class BudgetTests(unittest.TestCase):
    def setUp(self):self.clock=Clock();self.b=w.OutageBudget(self.clock)
    def test_invalid_budget(self):
        for total,reserve in [(0,1),(600,600),(float('inf'),180),(600,-1)]:
            with self.assertRaises(ValueError):w.OutageBudget(self.clock,total,reserve)
    def test_stop_and_cold_copy_are_included(self):
        self.clock.now=170
        self.assertEqual(self.b.candidate_timeout(300),250)
        self.assertEqual(self.b.used(),170)
    def test_all_four_exact_upgrade_timings_fit(self):
        for seconds in [379.14,314.12,323.53,303.34]:
            clock=Clock();b=w.OutageBudget(clock);clock.now=seconds
            self.assertGreater(b.candidate_timeout(100),0)
            b.availability(True);clock.sleep(900)
            self.assertAlmostEqual(b.used(),seconds)
            self.assertEqual(b.candidate_timeout(22),22)
    def test_cutoff_reserves_180_seconds(self):
        self.clock.now=420
        with self.assertRaises(TimeoutError):self.b.candidate_timeout(1)
        seconds,emergency=self.b.start_recovery()
        self.assertEqual(seconds,180);self.assertFalse(emergency)
        self.clock.sleep(140);self.b.availability(True);self.clock.sleep(24)
        self.assertEqual(self.b.used(),560);self.assertTrue(self.b.snapshot()['within_total_budget'])
    def test_metadata_and_cleanup_overrun_are_charged(self):
        self.clock.now=430
        seconds,emergency=self.b.start_recovery()
        self.assertEqual(seconds,170);self.assertFalse(emergency)
        self.clock.now=599
        self.assertEqual(self.b.command_timeout(8,True),1)
        self.clock.now=600
        with self.assertRaises(TimeoutError):self.b.command_timeout(8,True)
    def test_late_observation_does_not_spend_downtime(self):
        self.clock.now=350;self.b.availability(True);self.clock.now=900
        self.assertEqual(self.b.used(),350)
        self.b.availability(False,898);self.clock.now=910
        self.assertEqual(self.b.used(),362)
        self.assertEqual(self.b.start_recovery()[0],180)
    def test_emergency_keeps_recovery_possible_without_claiming_budget(self):
        self.clock.now=610;seconds,emergency=self.b.start_recovery()
        self.assertEqual(seconds,180);self.assertTrue(emergency)
        self.assertFalse(self.b.snapshot()['within_total_budget'])
    def test_availability_is_idempotent(self):
        self.clock.now=200;self.b.availability(True);self.clock.now=240
        self.b.availability(True);self.assertEqual(self.b.used(),200)
        self.b.availability(False);self.clock.now=250;self.b.availability(False)
        self.assertEqual(self.b.used(),210)
    def test_recovered_entry_has_bounded_commands_without_spending_outage_budget(self):
        self.clock.now=420;self.b.start_recovery()
        self.clock.now=576;self.b.availability(True)
        self.clock.now=620
        self.assertEqual(self.b.command_timeout(12,True),12)
        self.assertEqual(self.b.used(),576)
        self.b.availability(False)
        with self.assertRaises(TimeoutError):self.b.command_timeout(12,True)

class ObserverTests(unittest.TestCase):
    def context(self,sample):
        clock=Clock();events=[];calls=[]
        def require(ok,message):
            if not ok:raise RuntimeError(message)
        c=types.SimpleNamespace(checked=lambda args,label,timeout:calls.append((label,timeout)),
            emit=lambda name,**fields:events.append((name,fields)),require=require,
            usable=lambda p,with_workers=True:p.monitor_http and p.usage_http and p.stores_verified and (p.workers_healthy or not with_workers),
            sample=lambda *args:sample(clock),NEW='pinned-new',ReleaseReadiness=ReleaseReadiness,Action=Action,
            running_snapshot=lambda _: {})
        state=w.install(c,clock=clock,sleep=clock.sleep)
        state['budget']=w.OutageBudget(clock);state['mode']='candidate';clock.now=130
        return c,state,clock,events,calls
    def good(self,ready=True,worker=True):
        return Probe(monitor_http=ready,usage_http=ready,stores_verified=ready,workers_healthy=worker,source_through=0,rejection_through=0),{}
    def test_slow_ready_then_stable_success(self):
        c,s,clock,events,_=self.context(lambda clk:self.good(clk.now>=379))
        decision,_=c.observe_candidate({'source_through':0,'rejection_through':0},{},{},130)
        self.assertEqual(decision.action,Action.ACCEPT)
        self.assertEqual(s['budget'].used(),379)
        self.assertGreaterEqual(clock.now,403)
    def test_unready_stops_near_420_not_at_600(self):
        c,s,clock,*_=self.context(lambda _:self.good(False))
        with self.assertRaisesRegex(TimeoutError,'unavailability_cutoff'):
            c.observe_candidate({'source_through':0,'rejection_through':0},{},{},130)
        self.assertLessEqual(clock.now,423)
        self.assertGreaterEqual(s['budget'].start_recovery()[0],177)
    def test_slow_workers_hold_without_rollback_or_extra_downtime(self):
        c,s,clock,*_=self.context(lambda clk:self.good(clk.now>=379,False))
        decision,_=c.observe_candidate({'source_through':0,'rejection_through':0},{},{},130)
        self.assertEqual(decision.action,Action.HOLD)
        self.assertGreater(clock.now,600);self.assertEqual(s['budget'].used(),379)
    def test_fatal_error_is_immediate(self):
        c,s,clock,*_=self.context(lambda _: (Probe(fatal_entry_failure=True),{}))
        with self.assertRaisesRegex(RuntimeError,'fatal_entry_failure'):
            c.observe_candidate({'source_through':0,'rejection_through':0},{},{},130)
        self.assertEqual(clock.now,130)
    def test_entry_loss_is_not_confused_with_worker_delay(self):
        c,s,clock,*_=self.context(lambda clk:self.good(180<=clk.now<200,False))
        with self.assertRaisesRegex(RuntimeError,'entry_lost_after_start'):
            c.observe_candidate({'source_through':0,'rejection_through':0},{},{},130)
        self.assertLess(clock.now,220)
    def test_shared_command_timeouts(self):
        c,s,clock,_,calls=self.context(lambda _:self.good())
        clock.now=410;c.checked(['irrelevant'],'bounded',timeout=58)
        self.assertEqual(calls[-1],('bounded',10))
        s['budget'].start_recovery();s['mode']='recovery';clock.now=585
        c.checked(['irrelevant'],'recovery',timeout=58)
        self.assertEqual(calls[-1],('recovery',5))
    def test_recovery_adapter_passes_separate_stability_budget_and_keeps_entry_usable(self):
        c,s,clock,events,calls=self.context(lambda _:self.good())
        with tempfile.TemporaryDirectory() as temporary:
            c.STAGE=Path(temporary);c.OLD='pinned-old';c.NAME=c.PROJECT='synthetic-monitor'
            c.STORES=('/data/main.db','/data/facts.db');c.compose=lambda candidate=False:[]
            c.inspect=lambda timeout=8:None
            def rollback(**kwargs):
                self.assertEqual(kwargs['seconds'],180)
                self.assertEqual(kwargs['stability_budget_seconds'],54)
                clock.now=576
                self.assertIsNotNone(kwargs['probe_ready'](clock.now+22))
                clock.now=620
                c.checked(['probe'],'post-recovery-stability',timeout=12)
                return {'elapsed_ms':200000}
            c.rollback_compose_monitor=rollback
            clock.now=420
            c.recover({'/data':Path(temporary),'/backup':Path(temporary)},{})
        self.assertEqual(calls[-1],('post-recovery-stability',12))
        self.assertTrue(s['budget'].snapshot()['entry_currently_available'])
        self.assertEqual(s['budget'].used(),576)
        self.assertIn('rollback_verified',[name for name,_ in events])

class ColdChildTests(unittest.TestCase):
    def test_group_cleanup_on_timeout(self):
        proc=Mock(pid=1234);proc.poll.return_value=None
        proc.communicate.side_effect=subprocess.TimeoutExpired(['fake'],.1)
        with patch.object(w.subprocess,'Popen',return_value=proc) as create,patch.object(w.os,'killpg') as kill:
            with self.assertRaises(subprocess.TimeoutExpired):w.owned_cold_child(['fake'],input='{}',text=True,timeout=.1,pass_fds=(9,))
        self.assertTrue(create.call_args.kwargs['start_new_session'])
        kill.assert_called_once_with(1234,signal.SIGTERM)
    def test_stubborn_child_is_killed_before_return(self):
        proc=Mock(pid=1234);proc.poll.return_value=None
        proc.communicate.side_effect=subprocess.TimeoutExpired(['fake'],.1)
        proc.wait.side_effect=[subprocess.TimeoutExpired(['fake'],1),0]
        with patch.object(w.subprocess,'Popen',return_value=proc),patch.object(w.os,'killpg') as kill:
            with self.assertRaises(subprocess.TimeoutExpired):w.owned_cold_child(['fake'],input='{}',text=True,timeout=.1,pass_fds=(9,))
        self.assertEqual([x.args for x in kill.call_args_list],[(1234,signal.SIGTERM),(1234,signal.SIGKILL)])

if __name__=='__main__':unittest.main()
