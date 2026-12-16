#!/usr/bin/env python
"""Consistency of the profile, the fixtures, the docs and the command line — what smoke_test.py does
not look at: every rule file and its about.primitives contract match the engine's catalog; every rule
is the expectation of some fixture (so the smoke test makes it fire); a PASS fixture warns only as its
expectation says; the counts README.md / CLAUDE.md state are the real ones; the exit codes, --json,
--log and --quick of the CLI, and exit 2 when a dependency is missing.
Run: python test_consistency-tests.py  (exit 0 = pass).
"""
import glob, json, os, re, shutil, subprocess, sys, tempfile
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

PROFILE = os.path.join(HERE, "mzpeak_validator", "profiles", "mzpeak-0.9")
RECOVERY = {"rebuild", "recompute", "rederive", "reorder_pair", "normalize", "drop", "none"}   # validation-design.md, section 4
# rules no fixture can make fire, with the unit test that does; keep empty unless a fixture truly cannot
EXEMPT = {"row_group_size": "test_container.py runs the profile rule (a row group above 500 MB is no fixture)"}

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:300] if detail and not ok else ''}")

def rule_files():
    return {os.path.basename(p): json.load(open(p)) for p in sorted(glob.glob(os.path.join(PROFILE, "rules", "*.rules.json")))}

def cli(*args, pre="pass"):
    """python -m mzpeak_validator *args from this checkout -> (exit code, stdout + stderr). `pre`: code run first."""
    code = f"import sys; {pre}; sys.argv = ['mzpeak-validate'] + {list(args)!r}; from mzpeak_validator.core import main; main()"
    p = subprocess.run([sys.executable, "-W", "ignore", "-c", code], cwd=HERE, capture_output=True, text=True)
    return p.returncode, p.stdout + p.stderr

def main():
    files = rule_files()
    rules = [(f, r) for f, d in files.items() for r in d["rules"]]
    owner = {r["id"]: f for f, r in rules}

    print("== rule files against the engine ==")
    ids = [r["id"] for _, r in rules]
    check("rule ids are unique", len(ids) == len(set(ids)), sorted({i for i in ids if ids.count(i) > 1}))
    bad = [r.get("id") for _, r in rules if not all(isinstance(r.get(k), str) and r[k] for k in ("id", "primitive", "severity", "recovery", "doc"))
           or not isinstance(r.get("params"), dict)]
    check("every rule has id, primitive, severity, recovery, params and doc", not bad, bad)
    check("severities are error or warning (info: advisory rules the specification is neutral on)",
          all(r["severity"] in ("error", "warning") or (r["severity"] == "info" and f == "advisory.rules.json") for f, r in rules),
          [r["id"] for f, r in rules if r["severity"] not in ("error", "warning", "info")])
    check("recovery classes are the design's", all(r["recovery"] in RECOVERY for _, r in rules),
          [r["id"] for _, r in rules if r["recovery"] not in RECOVERY])
    check("every rule names a primitive of the engine", all(r["primitive"] in core.PRIMITIVES for _, r in rules),
          [r["id"] for _, r in rules if r["primitive"] not in core.PRIMITIVES])
    for f, d in files.items():
        used, documented = {r["primitive"] for r in d["rules"]}, set(d.get("about", {}).get("primitives", {}))
        check(f"{f}: about.primitives describes exactly the primitives it uses", used == documented,
              f"undocumented {sorted(used - documented)}, unused {sorted(documented - used)}")
    unused = sorted(set(core.PRIMITIVES) - {r["primitive"] for _, r in rules})
    check("every primitive of the catalog is used by a rule", not unused, unused)
    check("DATA_SCAN names primitives of the catalog", core.DATA_SCAN <= set(core.PRIMITIVES), sorted(core.DATA_SCAN - set(core.PRIMITIVES)))
    manifest = json.load(open(os.path.join(PROFILE, "profile.json")))
    check("CATALOG_VERSION equals the profile's rule_primitive_catalog",
          manifest["rule_primitive_catalog"] == core.CATALOG_VERSION, (manifest["rule_primitive_catalog"], core.CATALOG_VERSION))
    specs = {t for p in glob.glob(os.path.join(PROFILE, "schema", "tables", "*.columns.json"))
             for s in [json.load(open(p))] for t in [s["file"]] + s.get("also", [])}
    nospec = [r["id"] for _, r in rules if r["primitive"] == "columns_present" and r["params"].get("file") not in specs]
    check("every columns_present rule has a column spec", not nospec, nospec)

    print("== fixtures against the rules ==")
    tmp = tempfile.mkdtemp(prefix="mzpeak_consistency_")
    try:
        cases = mf.build_all(tmp)
        exp = {c: json.load(open(os.path.join(tmp, c + ".expected.json"))) for c in cases}
        named = {e[k] for e in exp.values() for k in ("rule", "warn_rule", "info_rule") if e.get(k)}
        missing = sorted(set(ids) - named - set(EXEMPT))
        check("every rule is the expected rule, warn_rule or info_rule of a fixture", not missing, missing)
        stale = sorted(named - set(ids) - {"profile_resolution"})
        check("every rule a fixture names exists", not stale, stale)
        check("fixture names are unique", len(cases) == len(set(cases)))
        stray = []
        for c, e in sorted(exp.items()):
            if e["verdict"] != "PASS":
                continue
            rep = run(os.path.join(tmp, c))
            own = owner.get(e.get("warn_rule") or e.get("info_rule"))   # an advisory fixture may trip its siblings in the same file
            extra = sorted({f["ruleId"] for f in rep["findings"] if f["level"] == "warning"
                            and f["ruleId"] != e.get("warn_rule") and not (own and owner.get(f["ruleId"]) == own)})
            if extra:
                stray.append(f"{c}: {extra}")
        check("a PASS fixture warns only as its expectation says (warn_rule, or its rule file's siblings)", not stray, stray)

        print("== the counts the docs state ==")
        readme, claude = open(os.path.join(HERE, "README.md")).read(), open(os.path.join(HERE, "CLAUDE.md")).read()
        def stated(text, pattern):
            m = re.search(pattern, text)
            return m.group(1) if m else None
        for where, text, pattern, real in (
                ("README.md", readme, r"; (\d+) rules\.", len(ids)),
                ("CLAUDE.md", claude, r"(\d+) rule instances", len(ids)),
                ("CLAUDE.md", claude, r"\((\d+) primitives\)", len(core.PRIMITIVES)),
                ("CLAUDE.md", claude, r"currently `([\d.]+)`", core.CATALOG_VERSION),
                ("CLAUDE.md", claude, r"(\d+) fixtures", len(cases) + len(set(mf.SKIPPED)))):
            check(f"{where} states {pattern!r} = {real}", stated(text, pattern) == str(real), f"states {stated(text, pattern)}")

        print("== command line ==")
        valid, broken = os.path.join(tmp, "pass", "valid"), os.path.join(tmp, "fail", "unsorted_mz")
        rc, out = cli(valid)
        check("a conformant archive exits 0", rc == 0 and "mzPeak validation: PASS" in out, (rc, out[-200:]))
        rc, out = cli(broken)
        check("an archive with an error exits 1", rc == 1 and "signal_arrays_ordered" in out, (rc, out[-200:]))
        rc, out = cli(os.path.join(tmp, "no_such_archive.mzpeak"))
        check("an archive that cannot be opened exits 2", rc == 2, (rc, out[-200:]))
        js, log = os.path.join(tmp, "report.json"), os.path.join(tmp, "findings.log")
        rc, out = cli(broken, "--json", js, "--log", log, "--quick")
        rep = json.load(open(js)) if os.path.isfile(js) else {}
        check("--json writes the report", rep.get("verdict") in ("PASS", "FAIL") and "findings" in rep, sorted(rep))
        check("--log writes the findings", os.path.isfile(log) and "mzPeak validation:" in open(log).read())
        check("--quick skips the data scans and says so", rc == 0 and any(f["ruleId"] == "quick_mode" for f in rep.get("findings", [])),
              (rc, [f["ruleId"] for f in rep.get("findings", [])]))
        rc, out = cli(valid, pre="sys.modules['jsonschema'] = None")
        check("a missing dependency (jsonschema) exits 2, not FAIL", rc == 2 and "jsonschema" in out, (rc, out[-200:]))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    print(f"\nRESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    sys.exit(0 if all(R) else 1)

if __name__ == "__main__":
    main()
