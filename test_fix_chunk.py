#!/usr/bin/env python
"""Review-2 fixes of the chunk package that a fixture cannot express: no pandas import (pyarrow < 22
imports it in DataType.to_pandas_dtype), a provenance row naming an encrypted column chunk of a footer
the Thrift reader cannot follow (an abort, not a finding), the page-index and statistics checks on
footers rewritten field by field (a writer that leaves out a float column index or the minima and
maxima), the point counts kept as arrays, and the chunk scan's batches of wide chunks.
Run: python test_fix_chunk.py  (exit 0 = pass).
"""
import io, os, subprocess, struct, sys, tempfile
import numpy as np, pyarrow as pa, pyarrow.parquet as pq
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{'' if ok else ': ' + str(detail)[:300]}")

# ---- a Thrift compact-protocol walker over a Parquet footer (FileMetaData)
def _varint(b, p):
    r = sh = 0
    while True:
        c = b[p]; p += 1; r |= (c & 0x7F) << sh; sh += 7
        if not c & 0x80:
            return r, p

def _venc(v):
    out = bytearray()
    while v > 0x7F:
        out.append(v & 0x7F | 0x80); v >>= 7
    return bytes(out + bytes([v]))

def thrift_fields(b):
    """([(path, header position, header length, type)] of every field, end of the top-level struct)."""
    out = []
    def walk(p, path):
        fid = 0
        while True:
            pos, h = p, b[p]; p += 1
            if h == 0:
                return p
            d, t = h >> 4, h & 15
            if d:
                fid += d
            else:
                v, p = _varint(b, p); fid = (v >> 1) ^ -(v & 1)
            out.append((path + (fid,), pos, p - pos, t))
            p = value(p, t, path + (fid,))
    def value(p, t, path):
        if t in (1, 2): return p
        if t == 3: return p + 1
        if t in (4, 5, 6): return _varint(b, p)[1]
        if t == 7: return p + 8
        if t == 8:
            n, p = _varint(b, p); return p + n
        if t in (9, 10):
            h = b[p]; p += 1; n, et = h >> 4, h & 15
            if n == 15: n, p = _varint(b, p)
            for i in range(n):
                p = p + 1 if et in (1, 2) else value(p, et, path + (i,))
            return p
        if t == 12: return walk(p, path)
        raise ValueError(f"thrift type {t}")
    return out, walk(0, ())

def refooter(raw, edit):
    """raw Parquet bytes with the footer replaced by edit(footer, fields, end)."""
    n = struct.unpack("<I", raw[-8:-4])[0]
    footer = raw[-8 - n:-8]
    new = edit(footer, *thrift_fields(footer))
    return raw[:-8 - n] + new + struct.pack("<I", len(new)) + b"PAR1"

def renumber(where, ids):
    """Every field header of the structs at the paths `where` selects, in long form with id ids.get(fid, fid):
    a field moved to an unknown id is one the reader does not see."""
    def edit(footer, fields, end):
        out, last = bytearray(), 0
        for path, pos, hl, t in fields:
            if where(path[:-1]):
                fid = ids.get(path[-1], path[-1])
                out += footer[last:pos] + bytes([t]) + _venc(fid << 1)     # long form: type, then the zigzag id
                last = pos + hl
        return bytes(out + footer[last:])
    return edit

def dup_row_groups(footer, fields, end):
    """FileMetaData with its row_groups list (field 4) written twice: pyarrow keeps the second, a strict reader stops."""
    top = [(p[0], pos, hl) for p, pos, hl, t in fields if len(p) == 1] + [(None, end - 1, 0)]
    i = next(i for i, (fid, _, _) in enumerate(top) if fid == 4)
    s, e = top[i][1] + top[i][2], top[i + 1][1]
    return footer[:end - 1] + b"\x09\x08" + footer[s:e] + b"\x00" + footer[end:]

def archive(tmp, label, a, member=None, raw=None):
    if raw is not None:
        a["tables"].pop(member); a["members"][member] = raw
    d = os.path.join(tmp, label); mf.write(a, d)
    return d

def table_bytes(tbl, **kw):
    buf = io.BytesIO(); pq.write_table(tbl, buf, write_page_index=True, **kw); return buf.getvalue()

def findings(rep, level=None):
    return [(f["level"], f["ruleId"], f["message"]) for f in rep["findings"] if level is None or f["level"] == level]

def main():
    tmp = tempfile.mkdtemp(prefix="fix_chunk_")
    SD = "spectra_data.parquet"

    print("== no pandas (R011): pyarrow 17-21 import it in DataType.to_pandas_dtype ==")
    src = open(core.__file__).read()
    check("core.py does not call to_pandas*", "to_pandas" not in src)
    d = archive(tmp, "chunk", mf.base(layout="chunk"))
    out = subprocess.run([sys.executable, "-W", "ignore", "-c",
                          "import sys\nclass Block:\n def find_spec(self, name, path, target=None):\n"
                          "  if name.split('.')[0] == 'pandas': raise ImportError('pandas blocked')\n"
                          "sys.meta_path.insert(0, Block()); sys.path.insert(0, sys.argv[1]); from mzpeak_validator import run; "
                          "r = run(sys.argv[2]); print(r['verdict'], [f['message'] for f in r['findings'] if 'raised' in f['message']])",
                          HERE, d], capture_output=True, text=True)
    check("a chunked archive validates with pandas unimportable", out.stdout.strip() == "PASS []", out.stdout + out.stderr)

    print("== provenance row on a footer the Thrift reader cannot follow (R012) ==")
    try:
        import base64, datetime, pyarrow.parquet.encryption as pe
        class Kms(pe.KmsClient):
            def __init__(self, cfg): super().__init__()
            def wrap_key(self, key, master): return base64.b64encode(key)
            def unwrap_key(self, wrapped, master): return base64.b64decode(wrapped)
        cfg = pe.EncryptionConfiguration(footer_key="k", plaintext_footer=True, column_keys={"k": ["point.intensity"]},
                                         cache_lifetime=datetime.timedelta(minutes=1), data_key_length_bits=128)
        props = pe.CryptoFactory(lambda c: Kms(c)).file_encryption_properties(pe.KmsConnectionConfig(), cfg)
        a = mf.base()
        raw = refooter(table_bytes(a["tables"][SD], encryption_properties=props), dup_row_groups)
        rows = [(SD, None, None), (SD, 0, 2), ("*", None, None)]          # column 2: the encrypted point.intensity
        a["tables"]["provenance.parquet"] = pa.table({
            "index": pa.array(range(3), pa.uint64()), "filename": pa.array([r[0] for r in rows], pa.string()),
            "row_group": pa.array([r[1] for r in rows], pa.uint64()), "column": pa.array([r[2] for r in rows], pa.uint64()),
            "offset": pa.array([None] * 3, pa.uint64()), "length": pa.array([None] * 3, pa.uint64()),
            "signature": pa.array([b"\x30\x00"] * 3, pa.binary())})
        a["files"]["provenance.parquet"] = {"entity_type": "provenance", "data_kind": "signature"}
        d = archive(tmp, "prov_dup_footer", a, SD, raw)
        for quick in ([], ["--quick"]):
            p = subprocess.run([sys.executable, "-W", "ignore", "-m", "mzpeak_validator", d, *quick], capture_output=True,
                               text=True, cwd=HERE)
            check(f"no abort, findings instead {quick}", p.returncode in (0, 1) and "raised" not in p.stdout,
                  (p.returncode, p.stdout[-300:], p.stderr[-300:]))
    except ImportError:
        print("  (pyarrow without Parquet encryption: skipped)")

    print("== page index and statistics (R015) ==")
    base_raw = table_bytes(mf.base()["tables"][SD])            # point.spectrum_index INT64, point.mz DOUBLE, point.intensity FLOAT
    col_chunk = lambda cols: lambda s: len(s) == 4 and s[0] == 4 and s[2] == 1 and s[3] in cols
    stats_of = lambda cols: lambda s: len(s) == 6 and s[0] == 4 and s[2] == 1 and s[3] in cols and s[4:] == (3, 12)
    cases = {"float_no_column_index": refooter(base_raw, renumber(col_chunk({1, 2}), {6: 106, 7: 107})),
             "empty_statistics": refooter(base_raw, renumber(stats_of({0, 1, 2}), {k: 100 + k for k in range(1, 9)})),
             "int64_null_count_only": refooter(base_raw, renumber(stats_of({0}), {1: 101, 2: 102, 5: 105, 6: 106}))}
    for label, raw in cases.items():
        md = pq.ParquetFile(io.BytesIO(raw)).metadata.row_group(0)
        shape = [(md.column(i).path_in_schema, md.column(i).statistics.has_min_max, md.column(i).statistics.has_null_count,
                  md.column(i).has_column_index) for i in range(md.num_columns)]
        d = archive(tmp, label, mf.base(), SD, raw)
        errs = [f for f in findings(run(d), "error")]
        check(f"{label}: parquet_page_index error {shape}", [r for _, r, _ in errs] == ["parquet_page_index"], errs)
    d = os.path.join(tmp, "float_no_column_index")
    rep = run(d, quick=True)
    check("float_no_column_index under --quick: info, no error (the NaN exemption is not read)",
          rep["verdict"] == "PASS" and any(r == "parquet_page_index" for l, r, _ in findings(rep, "info")), findings(rep))
    try:                                                       # parquet-cpp drops the column index for an all-NaN page
        tbl = mf.signal("spectrum", mf.S, mf.MZ, mf.IN[:8] + [float("nan")] * 4)
        raw = table_bytes(tbl, max_rows_per_page=1)
        ci = [pq.ParquetFile(io.BytesIO(raw)).metadata.row_group(0).column(i).has_column_index for i in range(3)]
        d = archive(tmp, "all_nan_page", mf.base(), SD, raw)
        rep = run(d)
        check(f"a float column with an all-NaN page and no column index {ci} passes", rep["verdict"] == "PASS" and
              not any(r == "parquet_page_index" for _, r, _ in findings(rep)), findings(rep))
    except TypeError:
        print("  (pyarrow without max_rows_per_page: all-NaN page case skipped)")

    print("== point counts as arrays (R089) ==")
    for layout in ("point", "chunk"):
        d = archive(tmp, f"counts_{layout}", mf.base(layout=layout))
        ar = core.Archive(d)
        try:
            ids, n = core._points_per_entity(ar, "spectra_data", "spectrum")
            check(f"{layout}: (keys, counts) arrays", isinstance(ids, np.ndarray) and list(ids) == [0, 1, 2] and list(n) == [4, 4, 4], (ids, n))
        except Exception as e:
            check(f"{layout}: (keys, counts) arrays", False, repr(e))
        finally:
            ar.cleanup()
    ids, n = core._key_sums([np.array([2 ** 62, 0])], [np.array([3.0, 1.0])])
    check("a sparse huge key costs no dense array", list(ids) == [0, 2 ** 62] and list(n) == [1, 3], (ids, n))
    a = mf.base(layout="chunk")
    a["tables"]["spectra_metadata.parquet"] = mf.col(a["tables"]["spectra_metadata.parquet"], "number_of_data_points",
                                                     pa.array([4, None, 7], pa.uint64()))
    rep = run(archive(tmp, "counts_wrong", a))
    msg = [m for l, r, m in findings(rep, "error") if r == "per_spectrum_data_points"]
    check("a null count is 0 and the first wrong index is named", len(msg) == 1 and "2 spectrum entries" in msg[0] and "index 1 declares 0" in msg[0], msg)

    print("== chunk scan batches of wide chunks (R091) ==")
    rows, width = 300, 20000
    rng = np.random.default_rng(1)
    vals = pa.LargeListArray.from_arrays(pa.array(np.arange(rows + 1) * width, pa.int64()), pa.array(np.sort(rng.random(rows * width)) * 1000 + 100))
    inten = pa.LargeListArray.from_arrays(pa.array(np.arange(rows + 1) * (width + 1), pa.int64()), pa.array(rng.random(rows * (width + 1)), pa.float32()))
    base_tbl = mf.base(layout="chunk")["tables"][SD]
    wide = pa.table({"chunk": pa.StructArray.from_arrays(
        [pa.array(range(rows), pa.uint64()), pa.array([100.0] * rows), pa.array([1100.0] * rows), vals,
         pa.array(["MS:1000576"] * rows), inten], names=[f.name for f in base_tbl.schema.field("chunk").type])}).replace_schema_metadata(base_tbl.schema.metadata)
    a = mf.base(layout="chunk", n=rows); a["tables"][SD] = wide
    d = archive(tmp, "wide", a)
    seen, orig = [], core._rowgroup_batches
    def spy(*args):
        for b in orig(*args):
            seen.append(len(b[0])); yield b
    core._rowgroup_batches = spy
    ar = core.Archive(d)
    try:
        res = core._chunk_scan(ar, "spectra_data", "spectrum")
        per_row = ar.pf("spectra_data").metadata.row_group(0).total_byte_size / rows
    finally:
        core._rowgroup_batches = orig; ar.cleanup()
    check(f"~32 MB per batch, not >= 4096 rows: {len(seen)} batches of <= {max(seen)} rows ({per_row / 1e3:.0f} kB per row)",
          max(seen) <= max(1, (32 << 20) / per_row) and sum(seen) == rows and res is not None and int(res["points"][1].sum()) == rows * (width + 1),
          (seen, per_row))

    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
