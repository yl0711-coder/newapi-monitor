"""The release starts only after every gate, with systemd, docker and the clock replaced."""
import os, subprocess, tempfile, unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent


class Go(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory(); self.addCleanup(t.cleanup); self.t = Path(t.name); self.log = self.t / "calls"
        for d in ("bin", "tools", "stage"): (self.t / d).mkdir()
        self.tool("systemctl", 'case "$*" in *-q*) exit 3;; esac; echo ${BUSY:-inactive}')
        self.tool("docker", 'case "$*" in *recon*) echo r;; *) echo ${NOW_ID:-m};; esac')
        self.tool("date", 'case "$*" in *+%M*) echo ${MINUTE:-40};; *) echo now;; esac')
        self.tool("systemd-run", 'echo "$*" >> "$CALLS"; for a; do case "$a" in StandardOutput=file:*) f=${a#*file:};; esac; done; echo "${PREFLIGHT:-preflight complete}" > "$f"')
        (self.t / "tools/monitor_release_space.py").write_text("import os,sys\nopen(os.environ['CALLS'],'a').write('space '+' '.join(sys.argv[1:])+'\\n')\nsys.exit(int(os.environ.get('FULL','0')))\n")

    def tool(self, name, body): p = self.t / "bin" / name; p.write_text("#!/bin/bash\n" + body + "\n"); p.chmod(0o755)

    def go(self, **env):
        p = subprocess.run(["bash", HERE / "monitor_release_go.sh", self.t / "stage", "x", "m", "r"], capture_output=True, text=True, timeout=30,
                           env={**os.environ, "PATH": f"{self.t}/bin:{os.environ['PATH']}", "CALLS": str(self.log), "RELEASE_TOOLS": str(self.t / "tools"), "RELEASE_CONFIG": "c", "RELEASE_STEP": "0", **env})
        calls = self.log.read_text().splitlines() if self.log.exists() else []
        return p.returncode, p.stdout, ["space" if c.startswith("space") else "switch" if "--switch-confirmed" in c else "preflight" for c in calls]

    def test_checks_room_before_each_step(self):
        self.assertEqual(self.go()[::2], (0, ["space", "preflight", "space", "switch"])); self.assertNotIn("--urgent", self.log.read_text())

    def test_no_room_stops_before_anything_runs(self):
        code, out, calls = self.go(FULL="1"); self.assertEqual((code, calls), (1, ["space"])); self.assertIn("NO-ROOM", out)

    def test_urgent_is_passed_on(self): self.go(RELEASE_URGENT="1"); self.assertIn("--config c --urgent", self.log.read_text())

    def test_other_gates(self):
        for env, word in (({"MINUTE": "30"}, "BAD-MINUTE"), ({"BUSY": "activating"}, "BACKUP-BUSY"), ({"NOW_ID": "z"}, "CONTAINER-CHANGED")):
            code, out, calls = self.go(**env); self.assertEqual((code, calls), (1, [])); self.assertIn(word, out)
        code, out, calls = self.go(PREFLIGHT="failed"); self.assertEqual((code, calls), (1, ["space", "preflight"])); self.assertIn("PREFLIGHT-NOT-OK", out)
        code, out, _ = self.go(); self.assertEqual(code, 1); self.assertIn("PREFLIGHT-EXISTS", out)


if __name__ == "__main__":
    unittest.main()
