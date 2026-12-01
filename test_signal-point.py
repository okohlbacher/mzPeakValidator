#!/usr/bin/env python
"""Checks of the array index and the point layout that make_fixtures.py cannot express: an array index
too deeply nested or with CURIE fields of the wrong JSON type gives findings, not "rule ... raised";
--quick keeps the footer-level conventions and drops the row-level ones; the data_type / Arrow type
match; a chunk whose points sit only in encoded bytes is not counted; the zero-run and parallel-time
checks see across the read-batch boundary. Validates through run().
Run: python test_signal-point.py  (exit 0 = pass).
"""
import os, sys, tempfile
import pyarrow as pa
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:160] if detail and not ok else ''}")

def rules(rep, level="error"):
    return [f["ruleId"] for f in rep["findings"] if f["level"] == level]

def raised(rep):
    return [f["message"] for f in rep["findings"] if " raised " in f["message"]]

SD = "spectra_data.parquet"

def archive(tmp, name, edit=None, **kw):
    a = mf.base(**kw)
    if edit: edit(a)
    d = os.path.join(tmp, name); mf.write(a, d)
    return d

def raw_index(text):
    """The spectra_data array index replaced by the raw footer value `text` (bytes)."""
    def edit(a):
        t = a["tables"][SD]
        a["tables"][SD] = t.replace_schema_metadata({**t.schema.metadata, b"spectrum_array_index": text})
    return edit

def main():
    tmp = tempfile.mkdtemp(prefix="mzpeak_sp_")

    print("== malformed array indexes give findings ==")
    for label, text in (("nested 100000 deep", b"[" * 100000 + b"]" * 100000),
                        ("entries nested 50000 deep", b'{"prefix": "point", "entries": ' + b"[" * 50000 + b"]" * 50000 + b"}")):
        rep = run(archive(tmp, "deep", raw_index(text)))
        check(f"{label}: array_index_valid, nothing raised", "array_index_valid" in rules(rep) and not raised(rep), raised(rep))
    for lay in ("point", "chunk"):
        def wrong_types(a):
            doc = mf.array_index(a["tables"][SD], "spectrum")
            for e in doc["entries"]:
                e.update(data_type=["MS:1000523"], array_type={"a": 1}, unit=[1], transform=[1], context=[1],
                         buffer_priority=["primary"], data_processing_id={"x": 1})
            a["tables"][SD] = mf.set_array_index(a["tables"][SD], "spectrum", doc)
        rep = run(archive(tmp, f"types_{lay}", wrong_types, layout=lay))
        check(f"{lay}: CURIE fields as lists / objects -> findings, nothing raised",
              "array_index_valid" in rules(rep) and not raised(rep), raised(rep))

    print("== --quick keeps the footer-level conventions only ==")
    def renamed_and_doubled(a):
        c = a["tables"][SD].column("point").combine_chunks()
        doc = mf.array_index(a["tables"][SD], "spectrum")
        doc["entries"][1]["path"] = "point.mass"
        doc["entries"].append(dict(mf.entry("spectrum", "point.intensity_counts", "MS:1000515", "intensity array", "MS:1000519",
                                            "MS:1000131", "point"), buffer_priority="secondary"))
        t = pa.table({"point": pa.StructArray.from_arrays([c.field(0), c.field(1), c.field(2), pa.array([1] * len(c), pa.int32())],
                                                          names=["spectrum_index", "mass", "intensity", "intensity_counts"])})
        a["tables"][SD] = mf.set_array_index(t, "spectrum", doc)
    d = archive(tmp, "conventions", renamed_and_doubled)
    msgs = lambda rep: [f["message"] for f in rep["findings"] if f["ruleId"] == "signal_array_conventions"]
    full, quick = msgs(run(d)), msgs(run(d, quick=True))
    check("full run: short name and two values in one row", any("short name" in m for m in full) and any("both hold" in m for m in full), full)
    check("--quick: short name only", any("short name" in m for m in quick) and not any("both hold" in m for m in quick), quick)

    print("== data_type against the stored Arrow type ==")
    for dt, typ, want in (("MS:1000521", pa.float32(), True), ("MS:1000523", pa.float32(), False),
                          ("MS:1000523", pa.large_list(pa.float64()), True), ("MS:1000519", pa.int16(), True),
                          ("MS:1000519", pa.uint32(), True), ("MS:1000522", pa.int32(), False),
                          ("MS:1000519", pa.bool_(), True), ("MS:1001479", pa.large_string(), True),
                          ("MS:1000523", pa.string(), False), ("MS:1000521", pa.dictionary(pa.int32(), pa.float32()), True),
                          ("MS:9999999", pa.string(), True)):
        check(f"{dt} describes {typ}: {want}", core._type_fits(dt, typ) is want)

    print("== chunk points held only in encoded bytes are not counted ==")
    def numpress_rows(a):
        c = a["tables"][SD].column("chunk").combine_chunks()
        n = len(c)
        arrs = {f.name: c.field(f.name) for f in c.type}
        arrs["mz_chunk_values"] = pa.array([[]] * n, arrs["mz_chunk_values"].type)
        arrs["chunk_encoding"] = pa.array(["MS:1002312"] * n, pa.string())
        arrs["intensity"] = pa.array([[]] * n, arrs["intensity"].type)
        arrs["mz_numpress_linear_bytes"] = pa.array([[1, 2, 3]] * n, pa.large_list(pa.field("item", pa.uint8(), nullable=False)))
        arrs["intensity_numpress_slof_bytes"] = pa.array([[1, 2, 3]] * n, pa.large_list(pa.field("item", pa.uint8(), nullable=False)))
        doc = mf.array_index(a["tables"][SD], "spectrum")
        doc["entries"] += [mf.entry("spectrum", "chunk.mz_numpress_linear_bytes", "MS:1000514", "m/z array", "MS:1000523",
                                    "MS:1000040", "chunk_transform", transform="MS:1002312"),
                           mf.entry("spectrum", "chunk.intensity_numpress_slof_bytes", "MS:1000515", "intensity array",
                                    "MS:1000521", "MS:1000131", "chunk_transform", transform="MS:1002314")]
        a["tables"][SD] = mf.set_array_index(pa.table({"chunk": pa.StructArray.from_arrays(list(arrs.values()), names=list(arrs))}),
                                             "spectrum", doc)
    d = archive(tmp, "numpress_only", numpress_rows, layout="chunk")
    ar = core.Archive(d)
    try:
        check("_points_per_entity is None", core._points_per_entity(ar, "spectra_data", "spectrum") is None)
    finally:
        ar.cleanup()
    check("per_spectrum_data_points stays quiet", "per_spectrum_data_points" not in rules(run(d)))

    print("== across the read-batch boundary ==")
    def zeros(a):                                      # spectrum 0: 0, 0, 0 in its intensity at rows 2-4
        a["tables"]["spectra_metadata.parquet"] = mf.col(a["tables"]["spectra_metadata.parquet"], "number_of_data_points",
                                                         pa.array([7, 4, 4], pa.uint64())).append_column(
            "polynomial_delta_coordinate_interpolation_parameters", pa.array([[0.0, 1e-6, 0.0]] * 3, pa.large_list(pa.float64())))
        a["tables"][SD] = mf.signal("spectrum", [0] * 7 + [1] * 4 + [2] * 4,
                                    [None, 100., 110., 120., 130., 140., None] + mf.MZ[4:],
                                    [None, 5., 0., 0., 0., 4., None] + mf.IN[4:], null_marked=True)
    d = archive(tmp, "zeros", zeros)
    def time_col(a):                                   # spectrum 1 changes its time in its last row (row 7)
        c = a["tables"][SD].column("point").combine_chunks()
        doc = mf.array_index(a["tables"][SD], "spectrum")
        doc["entries"].insert(1, mf.entry("spectrum", "point.spectrum_time", "MS:1000595", "time array", "MS:1000523",
                                          "UO:0000031", "index"))
        t = pa.table({"point": pa.StructArray.from_arrays(
            [c.field(0), pa.array([0.0] * 4 + [0.1] * 3 + [0.15] + [0.2] * 4), c.field(1), c.field(2)],
            names=["spectrum_index", "spectrum_time", "mz", "intensity"])})
        a["tables"][SD] = mf.set_array_index(t, "spectrum", doc)
    dt = archive(tmp, "time", time_col)
    old = core.BATCH_SIZE
    try:
        for size in (2, 3, 4, 7, 1000):
            core.BATCH_SIZE = size
            rep = run(d)
            check(f"batch size {size}: three zeros in a null-marked entity found",
                  any("three or more zeros" in f["message"] for f in rep["findings"]))
            rep = run(dt)
            check(f"batch size {size}: time varying inside an entity found",
                  any("varies within" in f["message"] for f in rep["findings"]))
    finally:
        core.BATCH_SIZE = old

    print(f"\nRESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
