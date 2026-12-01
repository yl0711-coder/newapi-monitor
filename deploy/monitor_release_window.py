"""Version-specific release window.

With c.FASTPATH_SINGLE_COPY=True (set by the release entry *before* install)
the window uses monitor_release_fastpath: preflight integrity before the stop,
candidate-owned main/facts snapshot, controller copy of the other stores only.

600 seconds total observed unavailability, with 180 seconds reserved for
image-only recovery. Readiness starts/stops the outage clock independently of
worker catch-up and stability. A breached target must never kill a recovering
old service merely to make the timing report look successful.
"""
import json
from math import isfinite
import os
import signal
import subprocess
import time
from types import SimpleNamespace

import monitor_release_fastpath as fastpath


def fastpath_enabled(c):
    """Single-copy window only for candidates that understand the release
    marker (built from fix/release-window-single-copy-20261201 onward). Older
    candidates keep the controller's full cold copy of every protected store."""
    return getattr(c,'FASTPATH_SINGLE_COPY',False) is True


# Single-copy drills (Ubuntu-Test, 2026-12-01, production cold backup, 1.25GB):
# candidate usable after 58-72s, but image-only rollback to the pre-fastpath
# image took ~303s. Keep the 600s total; move budget from the candidate cutoff
# (still >3x the measured candidate time) to the recovery reserve.
FASTPATH_RECOVERY_RESERVE_SECONDS=360


def window_budget(c,clock):
    if fastpath_enabled(c):
        return OutageBudget(clock,reserve=FASTPATH_RECOVERY_RESERVE_SECONDS)
    return OutageBudget(clock)


class OutageBudget:
    def __init__(self, clock=time.monotonic, total=600, reserve=180):
        if not (isfinite(total) and isfinite(reserve) and 0 < reserve < total):
            raise ValueError('invalid total outage budget')
        self.clock=clock;self.total=total;self.reserve=reserve
        self.started=self.since=clock();self.accumulated=0.;self.recovery_edge=None

    def used(self):
        return self.accumulated+(self.clock()-self.since if self.since is not None else 0)

    def availability(self, good, observed_from=None):
        if good and self.since is not None:
            self.accumulated+=self.clock()-self.since;self.since=None;return True
        if not good and self.since is None:
            self.since=self.clock() if observed_from is None else observed_from;return True
        return False

    def candidate_timeout(self, cap):
        left=cap if self.since is None else min(cap,self.total-self.reserve-self.used())
        if left<=0:raise TimeoutError('total_candidate_unavailability_cutoff')
        return left

    def start_recovery(self):
        self.availability(False)
        remaining=min(self.reserve,self.total-self.used())
        # Availability has priority if the host itself has already breached the
        # target. Report failure honestly; do not refuse to start the old image.
        emergency=remaining<=30
        seconds=self.reserve if emergency else remaining
        self.recovery_edge=self.clock()+seconds
        return seconds,emergency

    def command_timeout(self, cap, recovering=False):
        if not recovering:return self.candidate_timeout(cap)
        # Readiness has stopped the unavailability clock. The rollback helper
        # now owns a separate bounded stability deadline, not another outage.
        if self.since is None:return cap
        left=min(cap,self.recovery_edge-self.clock())
        if left<=0:raise TimeoutError('shared_recovery_deadline')
        return left

    def snapshot(self):
        used=round(self.used(),3)
        return {'total_unavailable_budget_seconds':self.total,'recovery_reserve_seconds':self.reserve,
            'candidate_unavailability_cutoff_seconds':self.total-self.reserve,
            'observed_unavailable_seconds':used,'entry_currently_available':self.since is None,
            'within_total_budget':used<=self.total,'hard_recovery_time_guarantee':False}


def owned_cold_child(args, *, input, text, timeout, pass_fds):
    """Own the entire cold-copy process group, not only its Python parent."""
    p=subprocess.Popen(args,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
        text=text,pass_fds=pass_fds,start_new_session=True)
    try:
        out,err=p.communicate(input=input,timeout=timeout)
        return subprocess.CompletedProcess(args,p.returncode,out,err)
    finally:
        if p.poll() is None:
            os.killpg(p.pid,signal.SIGTERM)
            try:p.wait(timeout=1)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid,signal.SIGKILL);p.wait(timeout=1)


def install(c, *, clock=time.monotonic, sleep=time.sleep, cold_runner=owned_cold_child):
    """Inject only window accounting; all identity/backup/probe helpers reused."""
    original_checked=c.checked
    state={'budget':None,'mode':None,'reference':None}

    def checked(args,label,timeout=12):
        b=state['budget']
        if b is not None and state['mode'] in ('candidate','recovery'):
            timeout=b.command_timeout(timeout,state['mode']=='recovery')
        return original_checked(args,label,timeout=timeout)

    def cold_backup(mounts,others,fd):
        c.require(c.running_snapshot(mounts)==others,'writer/host changed before cold backup')
        c.require(not c.inspect()['State']['Running'],'Monitor still running before cold backup')
        args=[c.sys.executable,'-B',c.__file__,'_cold-copy-only','--lock-fd',str(fd)]
        timeout=state['budget'].candidate_timeout(210)
        p=cold_runner(args,input=json.dumps({k:str(v) for k,v in mounts.items()}),text=True,timeout=timeout,pass_fds=(fd,))
        c.require(p.returncode==0,'cold-backup phase failed')

    def recover(mounts,others):
        b=state['budget']
        if b is None:b=state['budget']=window_budget(c,clock)
        if state['reference'] is None and (c.STAGE/'previous-migration-reference.json').exists():
            from monitor_release_reference import RollbackReference
            state['reference']=RollbackReference(c,mounts,saved=True)
        seconds,emergency=b.start_recovery();state['mode']='recovery'
        c.emit('window_recovery_started',seconds=seconds,emergency_target_breached=emergency,**b.snapshot())
        def verify(timeout):
            c.running_snapshot(mounts,timeout)
            if state['reference'] is not None:state['reference'].restore()
        def probe(deadline):
            began=clock();p,detail=c.sample(c.OLD,deadline,mounts)
            if p.fatal_entry_failure:raise RuntimeError('previous Monitor failed during recovery')
            good=c.usable(p,with_workers=False)
            if b.availability(good,began) and good:c.emit('old_entry_restored',**b.snapshot())
            return detail if good else None
        result=c.rollback_compose_monitor(active_compose=c.compose(True),old_compose=c.compose(),
            project=c.PROJECT,container_name=c.NAME,active_digest=c.NEW,old_digest=c.OLD,
            inspect_container=c.inspect,assert_no_other_writer=verify,checked=checked,probe_ready=probe,
            data_root=mounts['/data'],backup_root=mounts['/backup'],store_paths=c.STORES,
            seconds=seconds,stable_seconds=24,polling_seconds=2,stability_budget_seconds=54)
        result['other_service_identity_changed']=c.running_snapshot(mounts)!=others
        c.emit('rollback_verified',**result,**b.snapshot())

    def observe(baseline,mounts,others,started):
        b=state['budget'];last=None;last_notice=clock()-30;held_until=None
        gate=c.ReleaseReadiness(started=started,entry_seconds=max(1,b.total-b.used()),
            catchup_seconds=300,stall_seconds=90,stable_seconds=24,lost_entry_seconds=12,
            source_target=baseline['source_through'],rejection_target=baseline['rejection_through'])
        while True:
            began=clock();deadline=began+b.candidate_timeout(22)
            p,detail=c.sample(c.NEW,deadline,mounts)
            if p.fatal_entry_failure:
                b.availability(False,began);raise RuntimeError('fatal_entry_failure')
            good=c.usable(p,with_workers=False)
            if b.availability(good,began) and good:c.emit('candidate_entry_restored',**b.snapshot(),**detail)
            if good and b.used()>b.total:
                c.require(c.running_snapshot(mounts)==others,'another service changed')
                return SimpleNamespace(action=c.Action.HOLD,reason='entry_available_but_outage_budget_exceeded'),detail
            if not good:b.candidate_timeout(22)
            decision=gate.observe(clock(),p)
            if decision.reason!=last or clock()-last_notice>=30:
                c.emit('candidate_gate',action=decision.action,reason=decision.reason,**b.snapshot(),**detail)
                last=decision.reason;last_notice=clock()
            if decision.action==c.Action.ROLLBACK:raise RuntimeError(decision.reason)
            if decision.action==c.Action.ACCEPT:
                c.require(c.running_snapshot(mounts)==others,'another service changed')
                return decision,detail
            if decision.action==c.Action.HOLD:
                if held_until is None:held_until=clock()+90;c.emit('hold_entry_observation_started',acceptance=False)
                if clock()>=held_until and decision.reason!='entry_temporarily_unreachable':
                    c.require(c.running_snapshot(mounts)==others,'another service changed')
                    return decision,detail
            sleep(3)

    def switch(fd):
        c.require(not (c.STAGE/'cold-backup').exists() and not (c.STAGE/'switch-baseline.json').exists(),
            'release already attempted; do not repeat automatically')
        saved=json.loads((c.STAGE/'prepared.json').read_text());current=c.preflight()
        for key in ('old_container_id','old_started','old_restart_count','mounts'):
            c.require(saved[key]==current[key],'state changed since preparation')
        mounts={k:c.Path(v) for k,v in current['mounts'].items()};others=current['others']
        c.write_new(c.STAGE/'switch-baseline.json',json.dumps(current)+'\n')
        from monitor_release_reference import RollbackReference
        reference=state['reference']=RollbackReference(c,mounts);reference.retain()
        if fastpath_enabled(c):
            # Old Monitor still serves: this full read-only scan is not outage time.
            fastpath.preflight_integrity(c,mounts)
        b=state['budget']=window_budget(c,clock);state['mode']='candidate'
        c.emit('window_started',single_copy_fastpath=fastpath_enabled(c),**b.snapshot())
        try:
            checked(c.compose()+['stop','monitor'],'stop current Monitor only',58)
            cold_backup(mounts,others,fd);started=clock()
            checked(c.compose(True)+['up','-d','--no-deps','--pull','never','monitor'],'start candidate Monitor only',65)
            decision,detail=observe(current['baseline'],mounts,others,started)
            name='technical-pass.json' if decision.action==c.Action.ACCEPT else 'hold-not-accepted.json'
            c.write_new(c.STAGE/name,json.dumps({'revision':c.NEW_REV,'decision':decision.reason,**detail})+'\n')
            c.emit('candidate_technical_pass' if decision.action==c.Action.ACCEPT else 'hold_requires_operator',**detail)
            if fastpath_enabled(c):
                # Entry is already restored; deep checks of the controller's own
                # copies no longer extend the outage. Failure is reported only.
                try:fastpath.verify_cold_copy(c)
                except Exception as exc:c.emit('cold_backup_verification_error',error_type=type(exc).__name__)
        except Exception as exc:
            c.emit('window_switch_failed',error_type=type(exc).__name__,
                unavailable_cutoff=isinstance(exc,TimeoutError) and str(exc)=='total_candidate_unavailability_cutoff',**b.snapshot())
            state['mode']='recovery_inspection'
            actual=c.inspect()
            if actual is not None and actual['Config']['Image']==c.OLD and actual['State']['Running']:
                p,_=c.sample(c.OLD,clock()+22,mounts)
                c.require(c.usable(p,with_workers=False),'old writer running but not verified usable')
                b.availability(True);c.emit('old_writer_left_running_no_restart')
            else:recover(mounts,others)
            raise
        finally:
            state['mode']='finished'
            if fastpath_enabled(c) and fastpath.remove_release_marker(mounts):
                # Normally consumed by the candidate; leftover means it never got that far.
                c.emit('release_window_marker_removed_unconsumed')
            c.write_new(c.STAGE/'window-result.json',json.dumps(b.snapshot(),indent=2)+'\n')

    if fastpath_enabled(c):
        # Also effective in the `_cold-copy-only` child, which re-imports the
        # release entry and therefore re-runs install(c).
        c.cold_copy_files=lambda mounts:fastpath.cold_copy_with_marker(c,mounts)
    c.checked=checked;c.cold_backup=cold_backup;c.recover=recover
    c.observe_candidate=observe;c.switch=switch
    c.release_window_state=state
    return state
