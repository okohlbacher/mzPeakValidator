#!/usr/bin/env python
"""Checks of the parameters lists and term markers that the directory fixtures of make_fixtures.py
cannot express: the has_value_type snapshot, row numbers across read batches (the parameters scan is
streamed), --quick, terms the pinned CV does not know or gives several value types, and malformed
nested parameters lists, which must give findings, never "rule ... raised ...".
Run: python test_tables-params.py  (exit 0 = pass).
"""
import os, sys, tempfile
import pyarrow as pa
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:200] if detail and not ok else ''}")

def findings(rep, rule, level="error"):
    return [f["message"] for f in rep["findings"] if f["ruleId"] == rule and f["level"] == level]

def raised(rep):
    return [f["message"] for f in rep["findings"] if " raised " in f["message"]]

SM, SC, PR = "spectra_metadata.parquet", "spectra_metadata_scans.parquet", "spectra_metadata_precursors.parquet"
ACT = pa.struct([("dissociation_method", pa.string()), ("collision_energy", pa.float64()), ("parameters", mf.PARAMS)])

def build(tmp, name, edit, **kw):
    a = mf.base(**kw)
    edit(a)
    d = os.path.join(tmp, name)
    mf.write(a, d)
    return d

def precursors(a, act_type=ACT, act=None, n=1):
    a["tables"][PR] = pa.table({"source_index": pa.array([1] * n, pa.uint64()), "precursor_index": pa.array([0] * n, pa.uint64()),
                                "activation": pa.array([act or {"dissociation_method": "MS:1000133", "collision_energy": None,
                                                                "parameters": []}] * n, act_type)})
    a["files"][PR] = {"entity_type": "spectrum", "data_kind": "precursors", "column_mapping": []}

def main():
    tmp = tempfile.mkdtemp(prefix="mzpeak_tables_params_")

    print("== has_value_type snapshot ==")
    prof = core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9"))
    check("MS:1003821 is a list of doubles", prof.cv_types.get("MS:1003821") == {"MS:1003813"}, prof.cv_types.get("MS:1003821"))
    check("MS:1000045 has a scalar type", prof.cv_types.get("MS:1000045") == {"xsd:float"}, prof.cv_types.get("MS:1000045"))
    check("MS:1000928 (value-less) has none", "MS:1000928" not in prof.cv_types)

    print("== row numbers across read batches ==")
    old = core.LIST_BATCH
    core.LIST_BATCH = 7                            # 20 rows -> three batches
    try:
        def dup_top(a):
            rows = [[] for _ in range(20)]
            rows[15] = [mf.param("MS:1000511", "ms level", integer=1)]
            a["tables"][SM] = mf.col(a["tables"][SM], "parameters", pa.array(rows, mf.PARAMS))
        msg = findings(run(build(tmp, "dup_top", dup_top, n=20)), "parameter_not_in_column_and_list")
        check("top-level duplicate reported at its table row", len(msg) == 1 and "first at row 15" in msg[0], msg)
        sw = pa.large_list(pa.struct([("scan_window_lower_limit", pa.float32()), ("scan_window_upper_limit", pa.float32()),
                                      ("parameters", mf.PARAMS)]))
        def dup_sw(a):
            rows = [[{"scan_window_lower_limit": 50.0, "scan_window_upper_limit": 500.0, "parameters": []}] for _ in range(20)]
            rows[16] = [rows[16][0], {"scan_window_lower_limit": 60.0, "scan_window_upper_limit": 600.0,
                                      "parameters": [mf.param("MS:1000500", "scan window upper limit", float=600.0)]}]
            a["tables"][SC] = mf.col(a["tables"][SC], "scan_windows", pa.array(rows, sw))
        msg = findings(run(build(tmp, "dup_sw", dup_sw, n=20)), "parameter_not_in_column_and_list")
        check("scan-window duplicate reported at its table row", len(msg) == 1 and "first at row 16" in msg[0]
              and "of 'scan_windows'" in msg[0], msg)
    finally:
        core.LIST_BATCH = old

    print("== list-valued terms ==")
    def param_edit(*entries):
        return lambda a: a.__setitem__("tables", {**a["tables"], SM: mf.col(a["tables"][SM], "parameters",
                                                                            pa.array([list(entries), [], []], mf.PARAMS))})
    rep = run(build(tmp, "unknown_term", param_edit(mf.param("MS:9999999", "not in the snapshot", string="a b"))))
    check("a term the snapshot lacks is not judged", not findings(rep, "parameter_not_in_column_and_list"), rep["findings"])
    rep = run(build(tmp, "mixed_types", param_edit(mf.param("MS:1003276", "other attribute value", string="plain text"))))
    check("a term with scalar and list value types is not judged", not findings(rep, "parameter_not_in_column_and_list"))
    rep = run(build(tmp, "json_empty", param_edit(mf.param("MS:1003298", "contributing replicate spectrum keys", string="[]"),
                                                  mf.param("MS:1003821", "polynomial delta coordinate interpolation parameters"))))
    check("an empty JSON array and a null value pass", rep["verdict"] == "PASS", rep["findings"])

    print("== --quick ==")
    def string_marker(a):
        a["tables"][SC] = a["tables"][SC].append_column("opt_scan_direction", pa.array(["MS:1000092"] * 3))
        a["files"][SC]["column_mapping"].append({"name": "scan direction", "path": "opt_scan_direction", "accession": "MS:1000018"})
    d = build(tmp, "string_marker", string_marker)
    check("child-CURIE column without the flag: found in full mode", findings(run(d), "column_mapping_valid"))
    check("... not read under --quick", not findings(run(d, quick=True), "column_mapping_valid"))
    def bool_marker(a):
        a["tables"][SM] = a["tables"][SM].append_column("opt_cal", pa.array([True, False, None]))
        a["files"][SM]["column_mapping"].append({"name": "calibration spectrum", "path": "opt_cal", "accession": "MS:1000928"})
    check("boolean marker without the flag: found under --quick too",
          findings(run(build(tmp, "bool_marker", bool_marker), quick=True), "column_mapping_valid"))
    def standardized(a):                           # spectrum_type: the flag MAY be omitted for a standardized column
        a["files"][SM]["column_mapping"] = [m for m in a["files"][SM]["column_mapping"] if m["path"] != "spectrum_type"] + [
            {"name": "spectrum type", "path": "spectrum_type", "accession": "MS:1000559"}]
    rep = run(build(tmp, "standardized", standardized))
    check("a standardized child-CURIE column without the flag passes", rep["verdict"] == "PASS", rep["findings"])

    print("== malformed nested parameters: findings, never 'raised' ==")
    item = mf.PARAM
    odd = {
        "activation.parameters list of lists": pa.struct([("dissociation_method", pa.string()), ("parameters", pa.list_(mf.PARAMS))]),
        "activation.parameters accession int": pa.struct([("dissociation_method", pa.string()), ("parameters", pa.list_(
            pa.struct([("value", item.field("value").type), ("accession", pa.int32()), ("name", pa.string()), ("unit", pa.string())])))]),
        "activation.parameters string": pa.struct([("dissociation_method", pa.string()), ("parameters", pa.string())]),
        "activation.parameters dictionary accession": pa.struct([("dissociation_method", pa.string()), ("parameters", pa.list_(
            pa.struct([("value", item.field("value").type), ("accession", pa.dictionary(pa.int8(), pa.string())),
                       ("name", pa.string()), ("unit", pa.string())])))]),
        "activation boolean marker beside a list": pa.struct([("dissociation_method", pa.string()), ("opt_supp", pa.bool_()),
                                                             ("parameters", mf.PARAMS)]),
    }
    for label, typ in odd.items():
        def edit(a, typ=typ):
            precursors(a, typ, {f.name: (None if f.name != "dissociation_method" else "MS:1000133") for f in typ})
            if "opt_supp" in [f.name for f in typ]:
                a["files"][PR]["column_mapping"].append({"name": "supplemental collision-induced dissociation",
                                                         "path": "activation.opt_supp", "accession": "MS:1002679", "term_marker": True})
        d = build(tmp, "odd", edit)
        reps = [run(d), run(d, quick=True)]
        check(label, not any(raised(r) for r in reps), [raised(r) for r in reps])
    aux_odd = pa.struct([("data", pa.large_list(pa.field("item", pa.uint8(), nullable=False))), ("name", mf.PARAM),
                         ("data_type", pa.string()), ("compression", pa.string()), ("items", pa.int64()), ("parameters", pa.list_(pa.int64()))])
    def aux_edit(a):
        one = {"data": [0, 0, 128, 63], "name": mf.param("MS:1000786", "non-standard data array", string="t"),
               "data_type": "MS:1000521", "compression": "MS:1000576", "items": 1, "parameters": [1, 2]}
        a["tables"][SM] = a["tables"][SM].append_column("number_of_auxiliary_arrays", pa.array([1, 0, 0], pa.uint32())) \
            .append_column("auxiliary_arrays", pa.array([[one], [], []], pa.large_list(aux_odd)))
    rep = run(build(tmp, "aux_odd", aux_edit))
    check("auxiliary array parameters of another shape: a columns finding, no 'raised'",
          not raised(rep) and any("auxiliary_arrays.parameters" in m for m in findings(rep, "columns_spectra_metadata")), rep["findings"])

    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
