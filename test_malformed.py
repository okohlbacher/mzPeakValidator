#!/usr/bin/env python
"""Malformed input yields findings, never an exception: every node of mzpeak_index.json and of the
array indexes replaced by a value of another JSON type, every column of every table replaced by a
column of another type, dropped, or duplicated. A run must end without an engine error and without a
"rule ... raised ..." finding, in full and in --quick mode.
Run: python test_malformed.py            (every 5th mutation, about a minute)
     MZPEAK_FUZZ_ALL=1 python test_malformed.py   (all of them)
"""
import collections, copy, json, os, sys, tempfile
import pyarrow as pa
import make_fixtures as mf
from mzpeak_validator import run

STEP = 1 if os.environ.get("MZPEAK_FUZZ_ALL") else 5
JSON_VALUES = (None, 1, "x", [], {}, [1], {"a": 1}, True, 1.5, -1, "MS:1000514", "point", "chunk")
COLUMNS = [pa.array([None], pa.string()), pa.array(["x"]), pa.array([1.5]), pa.array([-3], pa.int32()), pa.array([True]),
           pa.array([[1, 2]], pa.list_(pa.int64())), pa.array([{"a": 1}]), pa.array([b"\x00"], pa.binary()), pa.array([[[1]]])]
problems, n = collections.Counter(), 0

def paths(node, p=()):
    yield p
    for k, v in (node.items() if isinstance(node, dict) else enumerate(node[:2]) if isinstance(node, list) else ()):
        yield from paths(v, p + (k,))

def put(doc, p, v):
    if not p: return v
    cur = doc
    for k in p[:-1]: cur = cur[k]
    cur[p[-1]] = v
    return doc

def validate(d, what):
    for quick in (False, True):
        try:
            for f in run(d, quick=quick)["findings"]:
                if " raised " in f["message"]:
                    problems[f"{what}: {f['ruleId']} raised {f['message'].split(' raised ')[1][:90]}"] += 1
        except Exception as e:
            problems[f"{what}: engine {type(e).__name__}: {str(e)[:90]}"] += 1

def main():
    global n
    tmp = tempfile.mkdtemp(prefix="mzpeak_malformed_")
    d = os.path.join(tmp, "a")
    stretch = lambda arr, rows: pa.concat_arrays([arr] * rows) if rows else arr.slice(0, 0)
    for kw in (dict(chromatograms=True, wavelength=True, imaging=True), dict(layout="chunk")):
        base = mf.base(**kw)
        cases = []                                        # (what, archive) — built lazily below
        def variant(name, tbl):
            a = dict(base); a["tables"] = {**base["tables"], name: tbl}
            return a
        mf.write(base, d)
        index = json.load(open(os.path.join(d, "mzpeak_index.json")))
        for p in paths(index):
            for v in JSON_VALUES[:9]:
                cases.append(("index", ("index", put(copy.deepcopy(index), p, v))))
        for name, tbl in base["tables"].items():
            fe, keep = base["files"][name], tbl.schema.metadata
            if fe["data_kind"] in ("data_arrays", "peaks"):
                doc = mf.array_index(tbl, fe["entity_type"])
                for p in paths(doc):
                    for v in JSON_VALUES:
                        cases.append(("array index", variant(name, mf.set_array_index(tbl, fe["entity_type"], put(copy.deepcopy(doc), p, v)))))
            for i, fld in enumerate(tbl.schema):
                for alt in COLUMNS:
                    cases.append(("column type", variant(name, tbl.set_column(i, fld.name, stretch(alt, tbl.num_rows)).replace_schema_metadata(keep))))
                cases.append(("column dropped", variant(name, tbl.remove_column(i).replace_schema_metadata(keep))))
                cases.append(("column twice", variant(name, tbl.append_column(fld.name, tbl.column(i)).replace_schema_metadata(keep))))
                if pa.types.is_struct(fld.type):
                    col = tbl.column(i).combine_chunks()
                    for j in range(fld.type.num_fields):
                        for alt in COLUMNS:
                            arrs = [stretch(alt, tbl.num_rows) if k == j else col.field(k) for k in range(fld.type.num_fields)]
                            cases.append(("group child type", variant(name, tbl.set_column(i, fld.name, pa.StructArray.from_arrays(
                                arrs, names=[f.name for f in fld.type])).replace_schema_metadata(keep))))
        for what, a in cases[::STEP]:
            n += 1
            if what == "index":                           # the tables stay, the index file is rewritten
                mf.write(base, d); json.dump(a[1], open(os.path.join(d, "mzpeak_index.json"), "w"))
            else:
                mf.write(a, d)
            validate(d, what)
    print(f"== malformed input: {n} mutated archives, full and --quick ==")
    for k, c in problems.most_common(30):
        print(f"  [FAIL] x{c} {k}")
    print("RESULT:", "PASS" if not problems else f"FAIL ({sum(problems.values())} runs raised)")
    return 1 if problems else 0

if __name__ == "__main__":
    sys.exit(main())
