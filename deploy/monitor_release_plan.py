"""Read-only rehearsal routing; this command never authorizes a switch."""
import argparse
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GOLDEN = "monitor/testdata/schema_plan.golden"
PAGES = {"monitor/" + name + ".html" for name in
         ("page", "portal", "login", "portal_login", "alert", "finance_gift_local")}


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def resolve(ref):
    return git("rev-parse", "--verify", "--end-of-options", ref + "^{commit}").decode().strip()


def plan_id(rev):
    lines = git("show", rev + ":" + GOLDEN).decode().splitlines()
    if len(lines) != 2 or not lines[0].startswith("main-facts-schema-") or not re.fullmatch("[a-f0-9]{64}", lines[1]):
        raise ValueError("invalid schema reference")
    return tuple(lines)


def classify(paths, before, after, old_layout, new_layout):
    # Never infer backwards compatibility from a schema version alone.
    if old_layout not in ("v1", "v2") or new_layout not in ("v1", "v2"):
        return "blocked", "missing_layout"
    if old_layout == "v2" and new_layout == "v1":
        return "blocked", "requires_explicit_restore_plan"
    if old_layout != new_layout:
        return "migration", "store_layout_change"
    if before != after:
        return "migration", "schema_or_plan_change"
    if not paths:
        return "blocked", "no_source_diff"
    if set(paths) <= PAGES:
        return "ordinary", "html_only"
    if all(p.startswith("monitor/") and p.endswith(".go") and
           not p.split("/")[-1].startswith(("store", "startup", "token_meter", "monitor.", "usage_fact"))
           for p in paths):
        return "review", "requires_compatibility_review"
    return "migration", "compatibility_not_proven"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument("candidate")
    for arg in ("--old-layout", "--new-layout"):
        parser.add_argument(arg, choices=("v1", "v2"), required=True)
    args = parser.parse_args()
    old, new = resolve(args.base), resolve(args.candidate)
    names = git("diff", "--no-renames", "--name-only", "-z", old, new, "--")
    paths = [name.decode() for name in names.split(b"\0") if name]
    route, reason = classify(paths, plan_id(old), plan_id(new), args.old_layout, args.new_layout)
    print(json.dumps(dict(base=old, candidate=new, changed_files=len(paths),
                          source_layout=args.old_layout, target_layout=args.new_layout,
                          rehearsal=route, reason=reason, production_authorized=False)))
    return 2 if route == "blocked" else 0


if __name__ == "__main__":
    raise SystemExit(main())
