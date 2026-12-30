#!/usr/bin/env python3
"""Explicit one-hour historical transport jobs, independent of live progress."""
import argparse
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import time

import collect
from resume import Files, Position, RunDeadline, StateError, WINDOW, sync, unique_object


@dataclass(frozen=True)
class Plan:
    version: int
    kind: str
    job_id: str
    site_id: str
    source_binding: str
    from_time: int
    to_time: int
    approval_ref: str
    created_at: int

    def validate(self, source, job_id, now):
        if (type(self.version) is not int or self.version != 1 or self.kind != "hk-usage-backfill"
                or self.site_id != collect.SITE or self.source_binding != source or self.job_id != job_id
                or any(type(n) is not int for n in (self.from_time, self.to_time, self.created_at))
                or self.from_time <= 0 or self.from_time % WINDOW or self.to_time % WINDOW
                or not 0 < self.to_time - self.from_time <= 3600
                or self.to_time > (int(now) - 120) // WINDOW * WINDOW
                or not self.to_time <= self.created_at <= now
                or not isinstance(self.approval_ref, str) or not self.approval_ref.strip()
                or self.approval_ref != self.approval_ref.strip()
                or len(self.approval_ref.encode("utf-8")) > 128
                or any(ord(c) < 32 for c in self.approval_ref)):
            raise StateError("invalid backfill scope, approval reference or source binding")
        return self

    def binding(self):
        raw = json.dumps(asdict(self), sort_keys=True, separators=(",", ":")).encode()
        return "backfill-v1:" + hashlib.sha256(raw).hexdigest()


class Job:
    def __init__(self, jobs_root, normal_root, source_binding, job_id):
        if not isinstance(job_id, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,47}", job_id):
            raise StateError("invalid backfill job ID")
        jobs, normal = Path(jobs_root).resolve(), Path(normal_root).resolve()
        if (jobs in map(Path, ("/", "/tmp", "/private/tmp", "/var", "/var/lib"))
                or jobs == normal or jobs in normal.parents or normal in jobs.parents):
            raise StateError("backfill and normal state directories must be disjoint")
        self.root = jobs / job_id
        if self.root.is_symlink() or (self.root / "progress").is_symlink():
            raise StateError("backfill job and progress must not be symlinks")
        self.source, self.job_id = source_binding, job_id
        self.storage = Files(self.root, source_binding)
        # This is the same lock normal sync uses, but none of its progress files
        # are written. All source readers therefore remain single-concurrency.
        self.normal = Files(normal, source_binding)
        self.manifest = self.root / "manifest.json"

    def _load(self, now):
        raw = self.storage._small(self.manifest, 4096)
        if raw is None:
            raise StateError("backfill job does not exist; explicit create is required")
        data = json.loads(raw, object_pairs_hook=unique_object)
        if not isinstance(data, dict) or set(data) != set(Plan.__annotations__):
            raise StateError("unexpected backfill manifest fields")
        return Plan(**data).validate(self.source, self.job_id, now)

    def _state(self, plan):
        if (self.root / "progress").is_symlink():
            raise StateError("backfill progress must not be a symlink")
        return Files(self.root / "progress", plan.binding())

    def _cursor(self, plan, state):
        cursor = state.next_window()
        if not plan.from_time <= cursor <= plan.to_time:
            raise StateError("backfill progress is outside its immutable scope")
        raw = state._small(state.journal, 2048)
        if raw is None:
            raise StateError("backfill progress is incomplete; never adopt a legacy cursor")
        journal = state._position(json.loads(raw, object_pairs_hook=unique_object))
        if not plan.from_time <= journal.window < plan.to_time:
            raise StateError("backfill journal is outside its immutable scope")
        state.position(cursor)
        if cursor == plan.to_time and not (journal.complete and journal.window + WINDOW == cursor):
            raise StateError("backfill has no durable final window confirmation")
        return cursor

    def _status(self, plan, state):
        with state.locked():
            cursor = self._cursor(plan, state)
        return {"job_id": self.job_id, "from_time": plan.from_time, "to_time": plan.to_time,
                "next_window": cursor, "transport_complete": cursor == plan.to_time,
                "coverage": "unverified", "approval_ref": plan.approval_ref}

    def _seed(self, plan, state):
        with state.locked():
            if state._small(state.parent, 32) is not None:
                self._cursor(plan, state)
                return
            if state._small(state.journal, 2048) is not None:
                if state.position(plan.from_time) != Position.fresh(state.binding, plan.from_time):
                    raise StateError("cannot reset existing backfill page progress")
            state.save_position(Position.fresh(state.binding, plan.from_time))
            state._atomic(state.parent, (str(plan.from_time) + "\n").encode())

    def create(self, start, end, approval_ref, *, now=None):
        now = int(time.time()) if now is None else now
        requested = Plan(1, "hk-usage-backfill", self.job_id, collect.SITE, self.source,
                         start, end, approval_ref, now).validate(self.source, self.job_id, now)
        with self.storage.locked():
            if self.storage._small(self.manifest, 4096) is None:
                # Reject orphaned state: don't bless a hand-written legacy
                # cursor as a new historical job or reset a lost manifest.
                state = self._state(requested)
                if state._small(state.parent, 32) is not None or state._small(state.journal, 2048) is not None:
                    raise StateError("orphaned backfill state requires explicit recovery")
                self.storage._atomic(self.manifest, json.dumps(asdict(requested), sort_keys=True).encode() + b"\n")
                plan = requested
            else:
                plan = self._load(now)
                if (plan.from_time, plan.to_time, plan.approval_ref) != (start, end, approval_ref):
                    raise StateError("existing job scope and approval reference are immutable")
            state = self._state(plan)
            self._seed(plan, state)
            return self._status(plan, state)

    def status(self, *, now=None):
        now = int(time.time()) if now is None else now
        self._load(now)  # An unknown status request must not create directories.
        with self.storage.locked():
            plan = self._load(now)
            return self._status(plan, self._state(plan))

    def run(self, read_page, send_page, *, now=time.time, clock=time.monotonic, deadline=None, partition=None):
        self._load(int(now()))
        with self.storage.locked():
            plan = self._load(int(now()))
            state = self._state(plan)
            self._status(plan, state)
            with self.normal.locked():
                result = sync(state, read_page, send_page, now=now, clock=clock, deadline=deadline,
                              partition=partition, stop_at=plan.to_time)
            result.update(self._status(plan, state))
            result["finished_at"] = int(now())
            # This is only the latest round's transport count, never a total
            # or a business coverage certificate. The immutable manifest and
            # durable progress remain authoritative after a failed report write.
            self.storage._atomic(self.root / "last-round.json", json.dumps(result, sort_keys=True).encode() + b"\n")
            return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("create", "status", "run"):
        command = commands.add_parser(action)
        command.add_argument("--job-id", required=True)
        if action == "create":
            command.add_argument("--from-time", required=True, type=int)
            command.add_argument("--to-time", required=True, type=int)
            command.add_argument("--approval-ref", required=True)
    args = parser.parse_args()
    adapter = None
    try:
        deadline = time.monotonic() + collect.RUN_SECONDS
        with collect.hard_budget():
            cfg = collect.configuration()
            job = Job(os.environ.get("HK_USAGE_BACKFILL_DIR", "/var/lib/nexusapi-hk-usage-backfill"),
                      os.environ.get("HK_USAGE_STATE_DIR", "/var/lib/nexusapi-hk-usage"), cfg["binding"], args.job_id)
            if args.action == "create":
                report = job.create(args.from_time, args.to_time, args.approval_ref)
            elif args.action == "status":
                report = job.status()
            else:
                adapter = collect.Adapters(cfg)
                report = job.run(adapter.read_page, adapter.send_page, deadline=deadline, partition=adapter.partition)
        print(json.dumps({"action": args.action, **report}))
        return 0
    except RunDeadline:
        print(json.dumps({"action": args.action, "job_id": args.job_id, "pending": True,
                          "reason": "run_budget_exhausted", "coverage": "unverified"}))
        return 0
    except Exception as error:
        report = {"action": args.action, "job_id": args.job_id, "error_type": type(error).__name__}
        if isinstance(error, StateError):
            report["reason"] = str(error)
        print(json.dumps(report))
        return 1
    finally:
        if adapter is not None:
            try:
                adapter.close()
            except Exception as error:
                print(json.dumps({"action": args.action, "phase": "close", "error_type": type(error).__name__}))
                return 1


if __name__ == "__main__":
    raise SystemExit(main())
