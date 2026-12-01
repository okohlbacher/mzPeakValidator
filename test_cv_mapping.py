#!/usr/bin/env python
"""Unit test for CV term placement (PSI CvMapping port): the combination logic of _cvmap_eval
(AND / OR / XOR, use_term, allow_children, cardinality, markers) on a tiny is_a graph, and the ways
a metadata table carries a term for p_cv_mapping — a defined column, a column mapping, a boolean or
string term marker, the parameters list — on small archives built from make_fixtures.base().
Run: python test_cv_mapping.py   (exit 0 = pass).
"""
import os, sys, tempfile
import pyarrow as pa
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

# is_a graph: B and C are children of A; C2 is a child of C; Z is unrelated
A, B, C, C2, Z = "MS:1", "MS:2", "MS:3", "MS:4", "MS:9"
ISA = {B: {A}, C: {A}, C2: {C}}
R = []

class Rep:
    def __init__(self): self.msgs = []
    def add(self, rule, level, message, location=None, recovery=None, fix=None): self.msgs.append((level, message))

def term(acc, use_term=False, children=False, repeatable=True):
    return {"cv_identifier_ref": "MS", "term_accession": acc, "term_name": acc,
            "use_term": use_term, "allow_children": children, "is_repeatable": repeatable}

def ev(label, logic, terms, present=(), markers=(), parents=(), expect=0):
    rep = Rep()
    core._cvmap_eval({"id": "r", "requirement_level": "MUST", "cv_terms_combination_logic": logic, "cv_terms": terms},
                     present, ISA, {"id": "t"}, rep, "error", "scope", {}, frozenset(markers), frozenset(parents))
    ok = len(rep.msgs) == expect
    R.append(ok)
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}: findings={len(rep.msgs)} (expect {expect})")

def placement(label, edit, expect_error, quick=False):
    """base() edited, validated; is cv_term_placement_tables among the errors?"""
    a = mf.base(); edit(a)
    d = os.path.join(TMP, label.replace(" ", "_")[:40]); mf.write(a, d)
    hit = [f["message"] for f in run(d, quick=quick)["findings"] if f["ruleId"] == "cv_term_placement_tables" and f["level"] == "error"]
    ok = bool(hit) == expect_error
    R.append(ok)
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}: {(hit or ['no finding'])[0][:110]}")

SM = "spectra_metadata.parquet"
def table(a): return a["tables"][SM]
def unmap(a, path): a["files"][SM]["column_mapping"] = [m for m in a["files"][SM]["column_mapping"] if m["path"] != path]

def main():
    global TMP
    TMP = tempfile.mkdtemp(prefix="mzpeak_cvmap_")
    print("== combination logic ==")
    ev("AND, both present", "AND", [term(A, use_term=True), term(Z, use_term=True)], [A, Z])
    ev("AND, one missing", "AND", [term(A, use_term=True), term(Z, use_term=True)], [A], expect=1)
    ev("OR, one present", "OR", [term(A, use_term=True), term(Z, use_term=True)], [Z])
    ev("OR, none present", "OR", [term(A, use_term=True), term(Z, use_term=True)], [], expect=1)
    ev("XOR, exactly one", "XOR", [term(B, use_term=True), term(C, use_term=True)], [B])
    ev("XOR, both", "XOR", [term(B, use_term=True), term(C, use_term=True)], [B, C], expect=1)
    print("== term matching ==")
    ev("use_term: the term itself", "AND", [term(A, use_term=True)], [A])
    ev("use_term only: a child does not match", "AND", [term(A, use_term=True)], [B], expect=1)
    ev("allow_children: child", "AND", [term(A, children=True)], [B])
    ev("allow_children: grandchild", "AND", [term(A, children=True)], [C2])
    ev("allow_children only: the term itself does not match", "AND", [term(A, children=True)], [A], expect=1)
    ev("unrelated term", "AND", [term(A, children=True)], [Z], expect=1)
    print("== cardinality ==")
    ev("non-repeatable matched once", "AND", [term(A, children=True, repeatable=False)], [B])
    ev("non-repeatable matched by two children", "AND", [term(A, children=True, repeatable=False)], [B, C], expect=1)
    ev("non-repeatable written twice (a list counts twice)", "AND", [term(A, children=True, repeatable=False)], [B, B], expect=1)
    ev("repeatable matched twice", "AND", [term(A, children=True)], [B, C])
    print("== term markers ==")
    ev("boolean marker satisfies a required term", "AND", [term(B, use_term=True)], [], markers=[B])
    ev("a marker is no second entry (cardinality)", "AND", [term(A, children=True, repeatable=False)], [B], markers=[C])
    ev("a marker is no second entry (XOR)", "XOR", [term(B, use_term=True), term(C, use_term=True)], [B], markers=[C])
    ev("string marker of the parent carries a child", "AND", [term(A, children=True)], [], parents=[A])
    ev("string marker of a child carries a grandchild", "AND", [term(A, children=True)], [], parents=[C])
    ev("string marker does not satisfy a term without children", "AND", [term(A, use_term=True)], [], parents=[A], expect=1)

    print("== how a table carries a term (spectrum_must: spectrum type AND spectrum representation) ==")
    placement("defined columns with mappings", lambda a: None, False)
    placement("defined columns without any mapping", lambda a: a["files"][SM].update(column_mapping=[]), False)
    def drop(a): a["tables"][SM] = table(a).drop(["spectrum_type"]); unmap(a, "spectrum_type")
    placement("spectrum type absent", drop, True)
    def boolean(a):                                   # a boolean marker column of a child term
        drop(a)
        a["tables"][SM] = table(a).append_column("opt_ms1_spectrum", pa.array([True] * 3))
        a["files"][SM]["column_mapping"].append({"name": "MS1 spectrum", "path": "opt_ms1_spectrum",
                                                 "accession": "MS:1000579", "term_marker": True})
    placement("spectrum type as a boolean marker of MS1 spectrum", boolean, False)
    def params(a):
        drop(a)
        a["tables"][SM] = mf.col(table(a), "parameters", pa.array([[mf.param("MS:1000579", "MS1 spectrum")]] * 3, mf.PARAMS))
    placement("spectrum type in the parameters list", params, False)
    placement("... which --quick does not read, so does not judge", params, False, quick=True)
    placement("spectrum type column all null",
              lambda a: a["tables"].update({SM: mf.col(table(a), "spectrum_type", pa.array([None] * 3, pa.string()))}), True)
    def no_windows(a):                                # empty scan_windows lists: no instance of the scope
        t = a["tables"]["spectra_metadata_scans.parquet"]
        a["tables"]["spectra_metadata_scans.parquet"] = mf.col(t, "scan_windows", pa.array([[]] * 3, t.schema.field("scan_windows").type))
    placement("scan_windows empty in every row", no_windows, False)
    def half_window(a):
        t = a["tables"]["spectra_metadata_scans.parquet"]
        a["tables"]["spectra_metadata_scans.parquet"] = mf.col(t, "scan_windows", pa.array(
            [[{"scan_window_lower_limit": 50.0}]] * 3, pa.large_list(pa.struct([("scan_window_lower_limit", pa.float32())]))))
        fe = a["files"]["spectra_metadata_scans.parquet"]
        fe["column_mapping"] = [m for m in fe["column_mapping"] if "upper" not in m["path"]]
    placement("scan window without its upper limit", half_window, True)

    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
