"""Offline contract checks for uninstalled deployment candidates."""
import json
import os
from pathlib import Path
import shlex
import socket
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import collect
from resume import StateError


def directives(name):
    sections, current = {}, None
    for raw in (ROOT / "deploy" / name).read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("[") and line.endswith("]"):
            current = sections.setdefault(line[1:-1], {})
        else:
            key, value = line.split("=", 1)
            if current is None:
                raise AssertionError("directive before section")
            current.setdefault(key, []).append(value)
    return sections


class DeploymentContractTests(unittest.TestCase):
    def setUp(self):
        self.sockets = patch.object(socket.socket, "connect", side_effect=AssertionError("network forbidden"))
        self.sockets.start()
        self.addCleanup(self.sockets.stop)
        self.service = directives("nexusapi-hk-usage.service")["Service"]

    def test_service_only_syncs_and_never_initializes_or_adopts(self):
        self.assertEqual(self.service["Type"], ["oneshot"])
        self.assertEqual(self.service["ExecStart"], [
            "/usr/bin/python3.11 -B /opt/nexusapi-hk-usage/collect.py sync"])
        self.assertNotIn("ExecStartPre", self.service)
        self.assertNotIn("Restart", self.service)

    def test_required_environment_file_is_not_optional(self):
        self.assertEqual(self.service["EnvironmentFile"], ["/etc/nexusapi-hk-usage/collector.conf"])
        env = {}
        for line in (ROOT / "deploy" / "collector.conf.example").read_text().splitlines():
            if line and not line.startswith("#"):
                key, value = line.split("=", 1)
                env[key] = value
        self.assertEqual(set(env), {"HK_USAGE_SLS_PROJECT", "HK_USAGE_RAM_ROLE", "HK_USAGE_DB_SECRET_NAME"})
        self.assertTrue(all(value.startswith("REPLACE_WITH_") for value in env.values()))

    def test_existing_state_and_source_identity_are_preserved(self):
        self.assertEqual(self.service["StateDirectory"], ["nexusapi-hk-usage"])
        self.assertEqual(self.service["DynamicUser"], ["yes"])
        self.assertEqual(self.service["StateDirectoryMode"], ["0700"])
        self.assertEqual(self.service["UMask"], ["0077"])
        actual_env = dict(shlex.split(line)[0].split("=", 1) for line in self.service["Environment"])
        self.assertEqual(actual_env["HOME"], "/var/lib/nexusapi-hk-usage")
        self.assertEqual(actual_env["PYTHONPATH"], "/opt/nexusapi-hk-usage/vendor")
        self.assertEqual(actual_env["PYTHONDONTWRITEBYTECODE"], "1")

    def test_hardening_and_resource_limits_are_retained(self):
        for key in ("PrivateTmp", "NoNewPrivileges", "ProtectHome"):
            self.assertEqual(self.service[key], ["yes"])
        self.assertEqual(self.service["ProtectSystem"], ["strict"])
        self.assertEqual(self.service["MemoryMax"], ["192M"])
        self.assertEqual(self.service["CPUQuota"], ["25%"])

    def test_deadline_and_whole_process_group_cleanup_are_explicit(self):
        self.assertLess(collect.RUN_SECONDS, int(self.service["TimeoutStartSec"][0]))
        self.assertEqual(self.service["TimeoutStartSec"], ["60"])
        self.assertEqual(self.service["TimeoutStopSec"], ["5"])
        self.assertEqual(self.service["KillMode"], ["control-group"])

    def test_timer_is_five_minute_non_persistent_and_separate_from_installation(self):
        timer = directives("nexusapi-hk-usage.timer")
        self.assertEqual(timer["Timer"]["OnCalendar"], ["*-*-* *:00/5:00"])
        self.assertEqual(timer["Timer"]["AccuracySec"], ["15s"])
        self.assertEqual(timer["Timer"]["Persistent"], ["false"])
        self.assertEqual(timer["Timer"]["Unit"], ["nexusapi-hk-usage.service"])
        self.assertEqual(timer["Install"]["WantedBy"], ["timers.target"])
        self.assertNotIn("Install", directives("nexusapi-hk-usage.service"))

    def test_references_resolve_offline_without_creating_an_adapter(self):
        with tempfile.TemporaryDirectory(prefix="hk-deploy-contract-") as folder:
            db = Path(folder) / "db.json"
            db.write_text(json.dumps({"host": "synthetic.mysql.cnhk.rds.aliyuncs.com", "port": 3306}))
            env = {"HK_USAGE_SLS_PROJECT": "synthetic-hk-ops", "HK_USAGE_RAM_ROLE": "synthetic-role",
                   "HK_USAGE_DB_SECRET_NAME": "synthetic-reader-ref", "HK_USAGE_DB_CONFIG": str(db)}
            with patch.dict(os.environ, env, clear=True), patch.object(collect, "Adapters", side_effect=AssertionError("adapter forbidden")):
                cfg = collect.configuration()
            self.assertEqual(cfg["project"], env["HK_USAGE_SLS_PROJECT"])
            self.assertEqual(len(cfg["binding"]), 64)

    def test_unfilled_example_fails_before_any_connection(self):
        env = {}
        for line in (ROOT / "deploy" / "collector.conf.example").read_text().splitlines():
            if line and not line.startswith("#"):
                key, value = line.split("=", 1)
                env[key] = value
        with tempfile.TemporaryDirectory(prefix="hk-deploy-contract-") as folder:
            db = Path(folder) / "db.json"
            db.write_text(json.dumps({"host": "synthetic.mysql.cnhk.rds.aliyuncs.com", "port": 3306}))
            env["HK_USAGE_DB_CONFIG"] = str(db)
            with patch.dict(os.environ, env, clear=True), self.assertRaises(StateError):
                collect.configuration()


if __name__ == "__main__":
    unittest.main()
