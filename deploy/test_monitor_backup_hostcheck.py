"""The host check with docker, curl and openssl replaced. Needs GNU tools, bash 4 and jq."""
import json, os, shutil, subprocess, sys, tempfile, time, unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent


@unittest.skipUnless(sys.platform == "linux" and shutil.which("jq"), "needs Linux and jq")
class HostCheck(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory(); self.addCleanup(t.cleanup); self.t = Path(t.name)
        for d in ("bin", "state", "conf", "backup"): (self.t / d).mkdir()
        self.tool("docker", f'case "$*" in *Mounts*) echo {self.t}/backup;; *config_files*) echo a,b;; *gone*) exit 1;; *) echo "running healthy 0";; esac')
        self.tool("curl", 'echo "${HTTP:-200}"'); self.tool("openssl", "cat >/dev/null"); self.tool("logger", "exit 0")
        self.tool("df", "echo Use%; echo ${USED:-40}%")
        for f in ("offsite.ok", "shortterm.ok", "release.ok"): (self.t / "state" / f).touch()
        self.conf = self.t / "conf/hostcheck.conf"; self.conf.write_text('EXPECTED_CONTAINERS="nexusapi-monitor"\nENDPOINTS="https://a.example/|200"\n')

    def tool(self, name, body): p = self.t / "bin" / name; p.write_text("#!/bin/bash\n" + body + "\n"); p.chmod(0o755)

    def go(self, **env):
        p = subprocess.run(["bash", HERE / "nexus-hostcheck"], capture_output=True, text=True, timeout=30, env={**os.environ, "PATH": f"{self.t}/bin:{os.environ['PATH']}",
                           "HOSTCHECK_STATE_DIR": str(self.t / "state"), "HOSTCHECK_CONF_DIR": str(self.t / "conf"), **env})
        self.assertEqual((p.returncode, p.stderr), (0, "")); report = self.t / "backup/.host-check.json"
        self.assertEqual(report.stat().st_mode & 0o777, 0o600); data = json.loads(report.read_text()); self.assertLess(abs(time.time() - data["at"]), 60)
        return {p["key"]: p["text"] for p in data["problems"] if p["key"] != "reboot"}

    def test_healthy_host(self): self.assertEqual(self.go(), {})

    def test_reports_each_problem_and_recovers(self):
        self.conf.write_text('EXPECTED_CONTAINERS="nexusapi-monitor gone"\nENDPOINTS="https://a.example/|200"\n')
        self.assertEqual(set(self.go(HTTP="502", USED="90")), {"ctr.gone", "http.https://a.example/", "disk.root"})
        self.conf.write_text('EXPECTED_CONTAINERS="nexusapi-monitor"\nENDPOINTS="https://a.example/|200"\n'); self.assertEqual(self.go(), {})

    def test_backup_problems(self):
        low = self.t / "state/receiver.low"; low.write_text('{"room": 2150000000, "need": 3540000000}'); text = self.go()["backup.receiver.space"]
        self.assertIn("2.1 GB", text); self.assertIn("3.5 GB", text); low.write_text("broken"); self.assertIn("backup.receiver.space", self.go()); low.unlink()
        past = time.time() - 27 * 3600; os.utime(self.t / "state/offsite.ok", (past, past)); (self.t / "state/release.failed").touch(); os.utime(self.t / "state/release.ok", (past + 3600 * 5,) * 2)
        self.assertEqual(set(self.go()), {"backup.offsite", "backup.release.failed"})

    def test_missing_settings_are_reported(self): self.conf.unlink(); self.assertEqual(set(self.go()), {"config"})


if __name__ == "__main__":
    unittest.main()
