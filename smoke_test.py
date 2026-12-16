#!/usr/bin/env python3
"""Smoke test for the mzPeak validator.

1. Generates the conformance fixtures into a temp dir; each must get its expected
   verdict (and fail fixtures must trip the expected rule id).
2. Validates every real .mzpeak / .mzPeak (zip or unpacked dir) found in the corpus dirs
   (env var MZPEAK_CORPUS, os.pathsep-separated; otherwise a sensible default).

Profiles are selected via version resolution (no explicit --profile).
Exit 0 if all fixture expectations hold, else 1.
"""
import glob, json, os, sys, tempfile, shutil
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from mzpeak_validator import run
import make_fixtures

def corpus_files():
    env = os.environ.get("MZPEAK_CORPUS")
    roots = [p for p in env.split(os.pathsep) if p] if env else \
            [os.path.expanduser("~/Claude/mzPeak/data")]
    found = []
    for root in roots:
        for dirpath, _, fnames in os.walk(root):
            for fn in sorted(fnames):
                if fn.lower().endswith(".mzpeak"):     # container.md: matched case-insensitively
                    found.append(os.path.join(dirpath, fn))
    return sorted(found)

def err_rules(rep):
    return [f["ruleId"] for f in rep["findings"] if f["level"] == "error"]

def warn_rules(rep):
    return [f["ruleId"] for f in rep["findings"] if f["level"] == "warning"]

# rules whose own severity is info (the advisory footer counters): their info findings are what they report
INFO_RULES = {r["id"] for p in glob.glob(os.path.join(HERE, "mzpeak_validator", "profiles", "*", "rules", "*.rules.json"))
              for r in json.load(open(p))["rules"] if r.get("severity") == "info"}

def info_rules(rep):
    return [f["ruleId"] for f in rep["findings"] if f["level"] == "info" and f["ruleId"] in INFO_RULES]

def short(rep):
    s = rep["summary"]; return f"{rep['verdict']} ({s['errors']}E/{s['warnings']}W)"

def main():
    ok = True
    tmp = tempfile.mkdtemp(prefix="mzpeak_fixtures_")
    try:
        make_fixtures.build_all(tmp)
        print("== fixtures ==")
        for exp_path in sorted(glob.glob(f"{tmp}/*/*.expected.json")):
            d = exp_path[:-len(".expected.json")]
            exp = json.load(open(exp_path))
            rep = run(d)
            name = os.path.relpath(d, tmp)
            passed = (rep["verdict"] == exp["verdict"]
                      and (exp["verdict"] != "FAIL" or exp.get("rule") in err_rules(rep))
                      and (not exp.get("warn_rule") or exp["warn_rule"] in warn_rules(rep))
                      and (not exp.get("info_rule") or exp["info_rule"] in info_rules(rep))
                      and (not exp.get("quiet_rule") or exp["quiet_rule"] not in warn_rules(rep) + err_rules(rep) + info_rules(rep)))
            ok = ok and passed
            want = exp.get("rule") or exp.get("warn_rule") or exp.get("info_rule") or (exp.get("quiet_rule") and f"no {exp['quiet_rule']}")
            extra = "" if passed else f"   <-- expected {exp['verdict']}/{want}, got {short(rep)} E{err_rules(rep)} W{warn_rules(rep)}"
            print(f"  [{'ok ' if passed else 'FAIL'}] {name:40} {short(rep)}{extra}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    print("\n== real .mzpeak corpus ==")
    found = corpus_files()
    if not found:
        print("  (none found; set MZPEAK_CORPUS to a dir of .mzpeak files)")
    for a in found:
        big = os.path.isfile(a) and os.path.getsize(a) > 50_000_000
        rep = run(a, quick=big)
        print(f"  {short(rep):14} {a}{' [quick]' if big else ''}")
        for f in rep["findings"]:
            if f["level"] == "error":
                print(f"      ERROR {f['ruleId']}: {f['message']}")

    print("\nRESULT:", "PASS — all fixture expectations met" if ok else "FAIL — see mismatches above")
    sys.exit(0 if ok else 1)

if __name__ == "__main__":
    main()
