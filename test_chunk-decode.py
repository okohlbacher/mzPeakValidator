#!/usr/bin/env python
"""Checks the chunk decoders of core.py (chunked-layout.md, Chunk encodings) against reference
implementations the fixtures cannot express: MS-Numpress linear against a line-by-line port of
MSNumpress.cpp decodeLinear (round trips, padding, every residual width, corrupt and random bytes),
the null-aware delta / plain decoding against the encoder of chunked-layout.md, the grid models, and
malformed chunk tables through run() (findings, never "raised"). With MZPEAK_SAMPLES=<dir of Draft-6
.mzpeak files>, the numpress chunks of the samples decode to their chunk_start / chunk_end.
Run: python test_chunk-decode.py  (exit 0 = pass).
"""
import glob, os, random, struct, sys, tempfile
import numpy as np, pyarrow as pa
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{'' if ok else ': ' + str(detail)[:200]}")

def np_encode(xs, fp):
    """MSNumpress.cpp encodeLinear."""
    ints, half = [int(x * fp + 0.5) for x in xs], []
    out = bytearray(struct.pack(">d", fp)) + b"".join(struct.pack("<I", v & 0xFFFFFFFF) for v in ints[:2])
    for k in range(2, len(ints)):
        d = (ints[k] - 2 * ints[k - 1] + ints[k - 2]) & 0xFFFFFFFF
        nib, ones = [(d >> 4 * i) & 15 for i in range(8)], d >> 28 == 15
        lead = next((i for i in range(8) if nib[7 - i] != (15 if ones else 0)), 7 if ones else 8)
        half += [lead + 8 * ones] + nib[:8 - lead]
    half += [0] * (len(half) % 2)
    return bytes(out + bytes(h << 4 | l for h, l in zip(half[0::2], half[1::2])))

def np_decode(buf, heads=None):
    """MSNumpress.cpp decodeLinear, value by value; ValueError on corrupt input."""
    if len(buf) == 8:
        return []
    if len(buf) < 8 or 8 < len(buf) < 12 or 12 < len(buf) < 16:
        raise ValueError("short")
    fp = struct.unpack(">d", buf[:8])[0]
    if not (fp > 0 and np.isfinite(fp)):
        raise ValueError("fixed point")
    y = [0, struct.unpack("<I", buf[8:12])[0], 0]
    out = [y[1] / fp]
    if len(buf) == 12:
        return out
    y[2] = struct.unpack("<I", buf[12:16])[0]; out.append(y[2] / fp)
    nib, i = [x for b in buf[16:] for x in (b >> 4, b & 15)], 0
    while i < len(nib):
        if i == len(nib) - 1 and nib[i] == 0:
            break
        h = nib[i]; i += 1
        if heads is not None: heads.add(h)
        n = h if h <= 8 else h - 8
        if 8 - n > len(nib) - i:
            raise ValueError("overrun")
        v = (0xFFFFFFFF << 4 * (8 - n)) & 0xFFFFFFFF if h > 8 else 0
        for k in range(8 - n):
            v |= nib[i + k] << 4 * k
        i += 8 - n
        y = [y[1], y[2], 2 * y[2] - y[1] + (v - (1 << 32) if v >= 1 << 31 else v)]
        out.append(y[2] / fp)
    return out

def numpress_rows(bufs):
    return core._decode_numpress(pa.array([list(b) for b in bufs], pa.large_list(pa.uint8())))

def same_as_reference(bufs):
    """core._decode_numpress agrees with np_decode on every row: n, first, last, order, corrupt."""
    got, bad = numpress_rows(bufs), []
    for k, b in enumerate(bufs):
        try:
            ref = np_decode(b)
        except ValueError:
            if not got["bad"][k]: bad.append((k, "corrupt not found"))
            continue
        if got["bad"][k]:
            bad.append((k, "decodable, flagged corrupt")); continue
        if got["n"][k] != len(ref) or (ref and (got["first"][k] != ref[0] or got["last"][k] != ref[-1])):
            bad.append((k, got["n"][k], len(ref), got["first"][k], ref[:1], got["last"][k], ref[-1:]))
        if bool(got["down"][k]) != any(b_ < a_ for a_, b_ in zip(ref, ref[1:])):
            bad.append((k, "order"))
    return bad

def main():
    rnd = random.Random(7)
    print("== MS-Numpress linear (MS:1002312)")
    seqs = [[], [100.], [100., 200.], [100., 200., 300.], [100., 100.5, 150.25, 160., 400., 640.]]
    seqs.append([1., 1., 20000.])                    # a residual of 8 significant half bytes (head 0)
    for _ in range(300):                               # sorted m/z-like, jumpy, descending and constant runs
        x, xs = rnd.uniform(50, 2000), []
        for _ in range(rnd.randrange(0, 60)):
            xs.append(x); x += rnd.choice((rnd.expovariate(50), rnd.uniform(-5, 5), rnd.uniform(0, 300), 0.0))
        seqs.append([max(v, 0.0) for v in xs])
    bufs = [np_encode(s, 1e5 if not s else min(1e5, 2 ** 31 / (max(s) + 1))) for s in seqs]
    check("round trips agree with MSNumpress decodeLinear (300 sequences, all residual widths)", not same_as_reference(bufs),
          same_as_reference(bufs)[:3])
    got = numpress_rows(bufs[:5])
    check("lengths 0, 1, 2, 3 and 6 decode to as many values", list(got["n"]) == [0, 1, 2, 3, 6], list(got["n"]))
    heads = set()
    for b in bufs: np_decode(b, heads)
    check("the residuals exercise every head half byte 0..15", heads == set(range(16)), sorted(heads))
    short = [b"", b"\x00" * 5, bufs[3][:10], bufs[3][:14], bufs[3][:16] + b"\x00"]   # last: a head 0 with one half byte left
    got = numpress_rows(short)
    check("too short headers and a cut residual stream are corrupt", list(got["bad"]) == [True, True, True, True, True], list(got["bad"]))
    fp = struct.pack(">d", 1e4)
    fuzz = [fp + bytes(rnd.randrange(256) for _ in range(rnd.randrange(8, 48))) for _ in range(500)]
    fuzz += [bytes(rnd.randrange(256) for _ in range(rnd.randrange(0, 40))) for _ in range(200)]
    with np.errstate(all="ignore"):
        check("random bytes: corrupt exactly where decodeLinear throws, else the same values", not same_as_reference(fuzz),
              same_as_reference(fuzz)[:3])

    print("== delta (MS:1003089) and no compression (MS:1000576), null-aware")
    def spec_delta(xs):                                # chunked-layout.md, null_delta_encode
        acc, last = ([None] if xs[0] is None else []), xs[0]
        for item in xs[1:]:
            acc.append(None if item is None else item if last is None else item - last); last = item
        return acc
    plain = lambda xs: list(xs) if xs[0] is None else list(xs[1:])
    cases = [[100., 110., None, None, 300., 310.], [None, 200., 300., 400.], [100., None, None, 300.], [100.], [100., 200.],
             [100., 110., None], [100., None], [None, 200.], [100., 100., 100.]]
    for name, enc, delta in (("delta", spec_delta, True), ("plain", plain, False)):
        start = np.array([next(v for v in xs if v is not None) for xs in cases])
        got = core._decode_values(pa.array([enc(xs) for xs in cases], pa.large_list(pa.float64())), start,
                                  np.ones(len(cases), bool), delta, np.finfo(np.float64).eps)
        want_last = [[v for v in xs if v is not None][-1] for xs in cases]
        check(f"{name}: decoded length, first and last non-null coordinate",
              list(got["n"]) == [len(xs) for xs in cases] and list(got["first"]) == list(start)
              and np.allclose(got["last"], want_last) and not got["down"].any() and not got["bad"].any(),
              (list(got["n"]), list(got["last"]), list(got["down"])))
    got = core._decode_values(pa.array([[10., -20., 30.], [None, None, None, 5.], [1., 2.]], pa.large_list(pa.float64())),
                              np.array([100., 100., np.nan]), np.array([True, True, False]), True, 2e-16)
    check("delta: a negative difference, a run of three nulls, a null chunk_start",
          list(got["down"][:1]) == [True] and list(got["nulls"][:2]) == [False, True] and list(got["bad"]) == [False, False, True],
          (got["down"], got["nulls"], got["bad"]))
    got = core._decode_values(pa.array([[150., 120.], [None, 200., None, None, 150.]], pa.large_list(pa.float64())),
                              np.array([100., 200.]), np.array([True, True]), False, 2e-16)
    check("plain: values below the previous one, also across a null pair", list(got["down"]) == [True, True], got["down"])

    print("== grid encoding (MS:1003826)")
    G = pa.struct([("grid_type", pa.string()), ("parameters", pa.large_list(pa.float64())), ("indices", pa.large_list(pa.uint32()))])
    rows = [{"grid_type": "MS:1003824", "parameters": [95.0, 3.75e-7, 1.0], "indices": [2190583200, 1000, 1000]},   # chunked-layout.md example
            {"grid_type": "MS:1003825", "parameters": [0.0, 0.001], "indices": [10000, 4142, 3179, 2679]},
            {"grid_type": "MS:1003824", "parameters": [1000.0, -1.0], "indices": [1, 1]},                                # decreasing
            {"grid_type": "MS:1004030", "parameters": [1.0, 2.0, 3.0, 4.0], "indices": [1, 2]},                          # no decoder
            {"grid_type": None, "parameters": [1.0, 1.0], "indices": [1]},
            {"grid_type": "MS:1003824", "parameters": [1.0], "indices": [1]},
            {"grid_type": "MS:1003824", "parameters": [0.0, 1.0, 0.0], "indices": [1, 1]}]                              # c = 0
    with np.errstate(all="ignore"):
        got = core._decode_grid(pa.array(rows + [None], G))
    check("linear grid: the worked example's index 2190583200 is 916.4687", abs(got["first"][0] - 916.4687) < 1e-4 and
          abs(got["last"][0] - (95.0 + 2190585200 * 3.75e-7)) < 1e-9, (got["first"][0], got["last"][0]))
    check("square root grid: (b + i a)^2 / c", np.allclose([got["first"][1], got["last"][1]], [100.0, 400.0]), (got["first"][1], got["last"][1]))
    check("a falling grid is reported as not sorted", list(got["down"][:3]) == [False, False, True], got["down"])
    check("a vendor model is skipped (info), null and short groups are not decodable",
          list(got["skip"]) == [False, False, False, True, False, False, False, False]
          and list(got["bad"]) == [False, False, False, False, True, True, False, True], (got["skip"], got["bad"]))

    print("== malformed chunk tables through run()")
    tmp = tempfile.mkdtemp(prefix="chunk_decode_")
    garbage = {"numpress random bytes": dict(chunk_encoding="MS:1002312", mz_numpress_linear_bytes=[[rnd.randrange(256) for _ in range(30)]] * 3),
               "numpress NaN fixed point": dict(chunk_encoding="MS:1002312", mz_numpress_linear_bytes=[[127, 248] + [0] * 14] * 3),
               "grid with c = 0 and null rows": dict(chunk_encoding="MS:1003826", mz_grid=[{"grid_type": "MS:1003824", "parameters": [0., 1., 0.],
                                                                                             "indices": [1, 2, 3, 4]}, None, None]),
               "delta with NaN and inf": dict(chunk_encoding="MS:1003089", mz_chunk_values=[[float("nan"), float("inf"), 1.]] * 3)}
    entries = {"mz_numpress_linear_bytes": ("MS:1002312", pa.large_list(pa.uint8())), "mz_grid": ("MS:1003826", G)}
    for label, over in garbage.items():
        a = mf.base(layout="chunk")
        t = a["tables"]["spectra_data.parquet"]
        c, doc = t.column("chunk").combine_chunks(), mf.array_index(t, "spectrum")
        cols = {f.name: c.field(f.name) for f in c.type}
        for k, v in over.items():
            if k in entries:
                tr, typ = entries[k]
                cols[k] = pa.array(v, typ)
                doc["entries"].append(mf.entry("spectrum", f"chunk.{k}", "MS:1000514", "m/z array", "MS:1000523", "MS:1000040",
                                               "chunk_transform", transform=tr))
                cols["mz_chunk_values"] = pa.array([[]] * 3, pa.large_list(pa.float64()))
            else:
                cols[k] = pa.array(v if isinstance(v, list) else [v] * 3, cols[k].type)
        a["tables"]["spectra_data.parquet"] = mf.set_array_index(
            pa.table({"chunk": pa.StructArray.from_arrays(list(cols.values()), names=list(cols))}), "spectrum", doc)
        d = os.path.join(tmp, label.replace(" ", "_")); mf.write(a, d)
        rep = run(d)
        raised = [f["message"] for f in rep["findings"] if "raised" in f["message"]]
        check(f"{label}: findings, no exception", not raised and "chunk_contents" in [f["ruleId"] for f in rep["findings"] if f["level"] == "error"],
              raised or [(f["ruleId"], f["message"][:90]) for f in rep["findings"] if f["level"] != "info"])

    samples = os.environ.get("MZPEAK_SAMPLES")
    if samples:
        print("== Draft-6 samples (MZPEAK_SAMPLES)")
        for p in sorted(glob.glob(os.path.join(samples, "*.chunked.mzpeak"))):
            ar = core.Archive(p)
            for t, name, fe in core._tables_of(ar, core.SIGNAL_KINDS):
                res = core._chunk_scan(ar, name, fe["entity_type"])
                if res is not None:
                    check(f"{os.path.basename(p)} {name}: decodes without findings", not res["issues"] and not res["undecoded"],
                          (res["issues"], res["undecoded"]))
            ar.cleanup()

    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
