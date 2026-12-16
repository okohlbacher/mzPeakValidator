#!/usr/bin/env python
"""Checks of the metadata-table rules that the directory fixtures of make_fixtures.py cannot express:
--quick with and without Parquet statistics (boolean term markers, scan windows held in parameters
lists), a CV release newer than the pin, the exact column a deep group reports, the MSn null-link
fallback when a level is missing, row numbers across read batches of the parameters scan, and
malformed shapes that must give findings, never "rule ... raised ...".
Run: python test_fix_tables.py  (exit 0 = pass).
"""
import hashlib, json, os, sys, tempfile
import pyarrow as pa, pyarrow.parquet as pq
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

def build(tmp, name, edit, stats=True, **kw):
    a = mf.base(**kw)
    edit(a)
    d = os.path.join(tmp, name)
    mf.write(a, d)
    if not stats:                                  # the metadata tables again, without column statistics
        for t in a["tables"]:
            if t != "spectra_data.parquet":
                pq.write_table(a["tables"][t], os.path.join(d, t), write_statistics=False)
        ix = json.load(open(os.path.join(d, "mzpeak_index.json")))
        for fe in ix["files"]:
            fe["checksum"] = hashlib.sha512(open(os.path.join(d, fe["name"]), "rb").read()).hexdigest()
        json.dump(ix, open(os.path.join(d, "mzpeak_index.json"), "w"))
    return d

def cid(values):
    def edit(a):
        a["tables"][PR] = pa.table({"source_index": pa.array([1, 2], pa.uint64()), "precursor_index": pa.array([0, 0], pa.uint64()),
                                    "activation": pa.StructArray.from_arrays([pa.array([35.0, 35.0]), pa.array(values, pa.bool_())],
                                                                             names=["collision_energy", "opt_cid"])})
        a["files"][PR] = {"entity_type": "spectrum", "data_kind": "precursors", "column_mapping": [
            {"name": "collision-induced dissociation", "path": "activation.opt_cid", "accession": "MS:1000133", "term_marker": True}]}
    return edit

def main():
    tmp = tempfile.mkdtemp(prefix="mzpeak_fix_tables_")
    CT = "cv_term_placement_tables"

    print("== boolean term markers: true in no row carries nothing (metadata-tables.md:83-84) ==")
    d = build(tmp, "cid_false", cid([False, False]))
    check("false everywhere: error", findings(run(d), CT), findings(run(d), CT))
    check("false everywhere, --quick, statistics: error", findings(run(d, quick=True), CT))
    d = build(tmp, "cid_false_nostats", cid([False, False]), stats=False)
    check("false everywhere, no statistics: read, error", findings(run(d), CT))
    check("false everywhere, --quick, no statistics: not held against it", not findings(run(d, quick=True), CT),
          findings(run(d, quick=True), CT))
    d = build(tmp, "cid_mixed_nostats", cid([False, True]), stats=False)
    check("true in one row, no statistics: no error", not findings(run(d), CT), findings(run(d), CT))

    print("== scan windows held in parameters lists ==")
    swp = pa.large_list(pa.struct([("parameters", mf.PARAMS)]))
    def windows(rows):
        def edit(a):
            a["tables"][SC] = mf.col(a["tables"][SC], "scan_windows", pa.array(rows, swp))
            fe = a["files"][SC]; fe["column_mapping"] = [m for m in fe["column_mapping"] if "scan_windows" not in m["path"]]
        return edit
    low = mf.param("MS:1000501", "scan window lower limit", float=50.0)
    d = build(tmp, "sw_low", windows([[{"parameters": [low]}]] * 3))
    check("lower limit only: error naming the upper limit", any("scan window upper limit" in m for m in findings(run(d), CT)), findings(run(d), CT))
    check("--quick: a scope with a parameters list is not judged", not findings(run(d, quick=True), CT))
    d = build(tmp, "sw_empty_and_null", windows([[], None, [None]]))
    check("empty lists, null lists and null elements: no instance", not findings(run(d), CT), findings(run(d), CT))

    print("== a CV release newer than the pin keeps a missing term unverifiable ==")
    newer = {**mf.CV_MS, "version": "4.99.0", "uri": mf.CV_MS["uri"].replace("4.2.18", "4.99.0")}
    def future_type(a):
        a["metadata"]["cv_list"] = [newer, mf.CV_UO]
        a["tables"][SM] = mf.col(a["tables"][SM], "spectrum_type", pa.array(["MS:4999999"] * 3))
    rep = run(build(tmp, "future_type", future_type))
    check("no column_mapping_valid error", not findings(rep, "column_mapping_valid"), findings(rep, "column_mapping_valid"))
    check("no cv_term_placement_tables error", not findings(rep, CT), findings(rep, CT))
    check("info: cannot verify", findings(rep, "column_mapping_valid", "info"))
    def pinned_aux_unit(a):
        one = {"data": [0, 0, 128, 63], "name": mf.param("MS:1000786", "non-standard data array", string="t"),
               "data_type": "MS:1000521", "compression": "MS:1000576", "items": 1, "unit": "UO:9999999"}
        aux = pa.struct([("data", pa.large_list(pa.uint8())), ("name", mf.PARAM), ("data_type", pa.string()),
                         ("compression", pa.string()), ("items", pa.int64()), ("unit", pa.string())])
        a["tables"][SM] = a["tables"][SM].append_column("number_of_auxiliary_arrays", pa.array([1, 0, 0], pa.uint32())) \
            .append_column("auxiliary_arrays", pa.array([[one], [], []], pa.large_list(aux)))
    rep = run(build(tmp, "aux_unit_not_a_term", pinned_aux_unit))
    check("auxiliary array unit missing from the declared UO release: error",
          any("UO:9999999" in m for m in findings(rep, "aux_arrays_spectra_metadata")), findings(rep, "aux_arrays_spectra_metadata"))

    print("== undefined groups at any depth name the exact column ==")
    lohi = pa.StructArray.from_arrays([pa.array([1.0] * 3), pa.array([2.0] * 3)], names=["opt_lo", "opt_hi"])
    def deep(arr, leaves):
        def edit(a):
            a["tables"][SM] = a["tables"][SM].append_column("opt_grp", arr)
            a["files"][SM]["column_mapping"] += [{"name": lf, "path": lf} for lf in leaves]
        return edit
    sub = pa.StructArray.from_arrays([lohi], names=["opt_sub"])
    msg = findings(run(build(tmp, "deep_leaf", deep(sub, ["opt_grp.opt_sub.opt_lo"]))), "columns_spectra_metadata")
    check("one deep leaf unmapped: that leaf", len(msg) == 1 and "'opt_grp.opt_sub.opt_hi'" in msg[0], msg)
    msg = findings(run(build(tmp, "deep_none", deep(sub, []))), "columns_spectra_metadata")
    check("no mapping at all: the group", len(msg) == 1 and "'opt_grp'" in msg[0], msg)
    lol = pa.array([[[{"opt_lo": 1.0, "opt_hi": 2.0}]]] * 3)
    msg = findings(run(build(tmp, "lol_leaf", deep(lol, ["opt_grp.opt_lo"]))), "columns_spectra_metadata")
    check("list<list<struct>>, one leaf unmapped: that leaf", len(msg) == 1 and "'opt_grp.opt_hi'" in msg[0], msg)
    msg = findings(run(build(tmp, "deep_group_mapped", deep(sub, ["opt_grp.opt_sub"]))), "columns_spectra_metadata")
    check("the inner group mapped as a whole: no error", not msg, msg)

    print("== MSn chain across a precursor not in the archive ==")
    def chain(links, levels):
        def edit(a):
            a["tables"][SM] = mf.col(mf.col(a["tables"][SM], "ms_level", pa.array([1, 2, 3], pa.uint8())), "spectrum_type",
                                     pa.array(["MS:1000579", "MS:1000580", "MS:1000580"]))
            a["tables"][PR] = pa.table({"source_index": pa.array([s for s, _ in links], pa.uint64()),
                                        "precursor_index": pa.array([p for _, p in links], pa.uint64()),
                                        "activation": pa.StructArray.from_arrays([pa.array(["MS:1000133"] * len(links))], names=["dissociation_method"]),
                                        "ms_level": pa.array(levels, pa.uint8())})
            a["files"][PR] = {"entity_type": "spectrum", "data_kind": "precursors", "column_mapping": []}
        return edit
    MC = "msn_precursor_chain"
    check("s's null row without a level: existence suffices",
          not findings(run(build(tmp, "chain_vague", chain([(1, None), (2, 1), (2, None)], [1, 2, None]))), MC))
    check("p's null row without a level: existence suffices",
          not findings(run(build(tmp, "chain_vague_p", chain([(1, None), (2, 1), (2, None)], [None, 2, 2]))), MC))
    check("a self link is no chain", not findings(run(build(tmp, "chain_self", chain([(1, None), (1, 1)], [1, 1]))), MC))

    print("== the parameters scan across read batches ==")
    old = core.LIST_BATCH
    core.LIST_BATCH = 7                            # 20 rows -> three batches
    try:
        def units(a):
            rows = [[] for _ in range(20)]
            rows[16] = [{**mf.param("MS:1000927", "ion injection time", float=0.03), "unit": "UO:0000010"}]
            a["tables"][SC] = a["tables"][SC].append_column("ion_injection_time", pa.array([10.0] * 15 + [None] * 5)) \
                .append_column("parameters", pa.array(rows, mf.PARAMS))
            a["files"][SC]["column_mapping"].append({"name": "ion injection time", "path": "ion_injection_time",
                                                     "accession": "MS:1000927", "unit": "UO:0000028"})
        msg = findings(run(build(tmp, "units_batches", units, n=20)), "parameter_not_in_column_and_list")
        check("unit varying between rows reported at its table row", len(msg) == 1 and "first in row 16" in msg[0], msg)
        def poly(a):
            rows = [[] for _ in range(20)]
            rows[9] = [mf.param("MS:1003821", "polynomial delta coordinate interpolation parameters", string="[0.1]")]
            a["tables"][SM] = a["tables"][SM].append_column("polynomial_delta_coordinate_interpolation_parameters",
                                                            pa.array([None] * 9 + [[0.1]] + [None] * 10)) \
                .set_column(a["tables"][SM].schema.get_field_index("parameters"), "parameters", pa.array(rows, mf.PARAMS))
        msg = findings(run(build(tmp, "poly_batches", poly, n=20)), "parameter_not_in_column_and_list")
        check("list column and parameter reported at its table row", len(msg) == 1 and "first at row 9" in msg[0], msg)
        def unused(a):                             # a column that holds no value: the term may sit in the list in any unit
            units(a)
            a["tables"][SC] = mf.col(a["tables"][SC], "ion_injection_time", pa.array([None] * 20, pa.float64()))
        msg = findings(run(build(tmp, "units_unused_column", unused, n=20)), "parameter_not_in_column_and_list")
        check("a column without a value has no unit to vary from", not msg, msg)
    finally:
        core.LIST_BATCH = old

    print("== malformed shapes give findings ==")
    def odd(a):
        a["tables"][SM] = a["tables"][SM].append_column("number_of_auxiliary_arrays", pa.array(["2", "0", "0"])) \
            .append_column("polynomial_delta_coordinate_interpolation_parameters", pa.array([["x"], None, None]))
        a["tables"][SC] = a["tables"][SC].append_column("ion_mobility_value", pa.array(["a", "b", "c"])) \
            .append_column("spectrum_reference", pa.array([1, 2, 3]))
        a["tables"][PR] = pa.table({"source_index": pa.array([1], pa.uint64()), "precursor_index": pa.array(["0"]),
                                    "precursor_id": pa.array([7]), "activation": pa.array([1])})
        a["files"][PR] = {"entity_type": "spectrum", "data_kind": "precursors", "column_mapping": []}
    rep = run(build(tmp, "odd_types", odd))
    check("no rule raised", not raised(rep), raised(rep))

    print(f"\nRESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    sys.exit(0 if all(R) else 1)

if __name__ == "__main__":
    main()
