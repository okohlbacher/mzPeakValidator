#!/usr/bin/env python
"""Signal checks make_fixtures.py cannot express: signal_arrays_ordered reads chunk_values only for
MS-Numpress / grid rows and then LIST_BATCH rows at a time; its null-marking and parallel-time passes
hold no per-entity Python sets or dicts (memory at 2e5 spectra); the null-pair, index-constancy and
ranked chunk-list checks see across the read-batch boundary; the null-pair rule on its own (what the
prose allows passes); the time comparison of an infinity.
Run: python test_fix_signal.py  (exit 0 = pass).
"""
import os, sys, tempfile, tracemalloc
import numpy as np, pyarrow as pa
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:200] if detail and not ok else ''}")

SD, RULE = "spectra_data.parquet", {"id": "signal_arrays_ordered", "severity": "error"}

class Rep:
    def __init__(self): self.f = []
    def add(self, rule, level, message, *a, **k): self.f.append((level, message))

def messages(d):
    return [f["message"] for f in run(d)["findings"] if f["ruleId"] == "signal_arrays_ordered"]

def write(tmp, name, a):
    d = os.path.join(tmp, name); mf.write(a, d)
    return d

def chunk_table(a, **cols):
    """spectra_data of base(layout="chunk") rebuilt from {column: values} (Arrow types kept, new columns: (values, type, entry))."""
    old = a["tables"][SD].column("chunk").combine_chunks()
    doc, arrs = mf.array_index(a["tables"][SD], "spectrum"), {f.name: f.type for f in old.type}
    for k, v in cols.items():
        if isinstance(v, tuple):
            v, arrs[k], e = v; doc["entries"].append(e)
        cols[k] = pa.array(v, arrs[k])
    a["tables"][SD] = mf.set_array_index(pa.table({"chunk": pa.StructArray.from_arrays(list(cols.values()), names=list(cols))}),
                                         "spectrum", doc)

def main():
    tmp = tempfile.mkdtemp(prefix="mzpeak_fs_")

    print("== chunk_values: read only for MS-Numpress / grid rows, LIST_BATCH rows at a time ==")
    for code, want in (("MS:1000576", False), ("MS:1003089", False), ("MS:1002312", True)):
        a = mf.base(layout="chunk")
        c = a["tables"][SD].column("chunk").combine_chunks()
        chunk_table(a, **{f.name: (c.field(f.name).to_pylist() if f.name != "chunk_encoding" else [code] * 3) for f in c.type})
        ar, calls = core.Archive(write(tmp, f"enc_{code[3:]}", a)), []
        orig = ar.iter_batches
        def spy(name, *cols, batch_size=None):
            calls.append((cols, batch_size)); return orig(name, *cols, batch_size=batch_size)
        ar.iter_batches = spy
        try:
            core.p_signal_order(ar, RULE, Rep(), {})
        finally:
            ar.cleanup()
        reads = [bs for cols, bs in calls if "chunk.mz_chunk_values" in cols]
        check(f"{code}: chunk_values {'read in LIST_BATCH rows' if want else 'not read'}",
              bool(reads) == want and all(bs == core.LIST_BATCH for bs in reads), reads)

    print("== null marking and the parallel time column at 2e5 spectra: no per-entity sets or dicts ==")
    n = 200_000
    a = mf.base(n=n)
    idx = [i for i in range(n) for _ in range(4)]
    t = mf.signal("spectrum", idx, [None, 200., 300., None] * n, [None, 4., 3., None] * n, null_marked=True)
    c, doc = t.column("point").combine_chunks(), mf.array_index(t, "spectrum")
    doc["entries"].insert(1, mf.entry("spectrum", "point.spectrum_time", "MS:1000595", "time array", "MS:1000523", "UO:0000031", "index"))
    a["tables"][SD] = mf.set_array_index(pa.table({"point": pa.StructArray.from_arrays(
        [c.field(0), pa.array([0.1 * i for i in idx]), c.field(1), c.field(2)],
        names=["spectrum_index", "spectrum_time", "mz", "intensity"])}), "spectrum", doc)
    ar = core.Archive(write(tmp, "scale", a))
    try:
        ar.fields("spectra_data"); ar.chunks("spectra_data")
        tracemalloc.start()
        rep = Rep(); core.p_signal_order(ar, RULE, rep, {})
        peak = tracemalloc.get_traced_memory()[1]; tracemalloc.stop()
    finally:
        ar.cleanup()
    check(f"peak {peak / 1e6:.0f} MB < 50 MB (Python sets / dicts per entity: ~90 MB)", peak < 50e6)
    check("no error", not [m for lvl, m in rep.f if lvl == "error"], rep.f)

    print("== across the read-batch boundary ==")
    a = mf.base()
    mz = [100., 200., None, None] + mf.MZ[4:]
    a["tables"][SD] = mf.signal("spectrum", mf.S, mz, [5., 4., None, None] + mf.IN[4:], null_marked=True)
    pair_end = write(tmp, "pair_end", a)
    a = mf.base()
    p, doc = a["tables"][SD].column("point").combine_chunks(), mf.array_index(a["tables"][SD], "spectrum")
    doc["entries"].append(mf.entry("spectrum", "point.frame", "MS:1000786", "frame", "MS:1000519", None, "index"))
    a["tables"][SD] = mf.set_array_index(pa.table({"point": pa.StructArray.from_arrays(
        [p.field(0), p.field(1), p.field(2), pa.array([0] * 4 + [1] * 3 + [2] + [3] * 4, pa.int32())],
        names=["spectrum_index", "mz", "intensity", "frame"])}), "spectrum", doc)
    frame = write(tmp, "frame", a)
    old = core.BATCH_SIZE
    try:
        for size in (2, 3, 5, 7, 1000):
            core.BATCH_SIZE = size
            check(f"batch size {size}: a null pair at the end of an entry found",
                  any("null pair at the start or end" in m for m in messages(pair_end)))
            check(f"batch size {size}: an index column varying in its entry's last row found",
                  any("(buffer_format index) varies within 1 spectrum entry (e.g. spectrum 1)" in m for m in messages(frame)))
    finally:
        core.BATCH_SIZE = old
    a = mf.base(layout="chunk")                        # spectrum 0 in two chunks; its rank-1 ion mobility drops at the boundary
    im = mf.entry("spectrum", "chunk.ion_mobility", "MS:1002893", "ion mobility array", "MS:1000523", None, "chunk_secondary", 1)
    chunk_table(a, spectrum_index=[0, 0, 1, 2], mz_chunk_start=[100., 300., 100., 100.], mz_chunk_end=[200., 400., 400., 400.],
                mz_chunk_values=[[200.], [400.], mf.MZ[1:4], mf.MZ[1:4]], chunk_encoding=["MS:1000576"] * 4,
                intensity=[[5., 4.], [3., 2.], mf.IN[:4], mf.IN[:4]],
                ion_mobility=([[2., 3.], [1., 2.], [1., 2., 3., 4.], [1., 2., 3., 4.]], pa.large_list(pa.float64()), im))
    ranked = write(tmp, "ranked", a)
    old = core.LIST_BATCH
    try:
        for size in (1, 2, 4096):
            core.LIST_BATCH = size
            check(f"LIST_BATCH {size}: a rank-1 chunk list decreasing across the chunks of its entry found",
                  any("chunk.ion_mobility (sorting rank 1) decreases within an entity: 1 row(s), first at row 1" in m
                      for m in messages(ranked)))
    finally:
        core.LIST_BATCH = old

    print("== null pairs (signal-data.md:412-414) ==")
    pairs = getattr(core, "_null_pairs", None)
    N = None
    for arr, bad in (([100, N, N, 400], False), ([N, 200, 300, N], False), ([100, 200, N, 400, 500, 600], False),
                     ([100, N, 300, N, N, 600], False), ([N, 200, N, N, 500, N], False),
                     ([100, N, N, 400, N, 600, N, N, 900], True), ([N, N, 300, 400], True), ([100, 200, N, N], True),
                     ([N, N], True), ([N], True), ([100, N, N, N, 500], False), ([100, 200], False)):
        n_ = np.array([v is None for v in arr])
        got = pairs(n_, np.array([0, len(arr)])) if pairs else None
        check(f"{arr}: {'error' if bad else 'passes'}", got is not None and bool(got[0]) == bad, got)

    print("== the parallel time column against the scan start time: infinities ==")
    close = getattr(core, "_close", None)
    inf = float("inf")
    for x, y, want in ((inf, 0.1, False), (0.1, inf, False), (-inf, 0.1, False), (inf, inf, True), (float("nan"), 0.1, False),
                       (0.1, 0.1 + 1e-9, True), (0.15, 0.1, False), (0.0, 1e-13, True)):
        check(f"close({x}, {y}) is {want}", close is not None and bool(close(np.array([x]), np.array([y]))[0]) is want)

    print(f"\nRESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
