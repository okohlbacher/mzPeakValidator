#!/usr/bin/env python
"""Engine robustness and scale — the checks fixtures cannot express:
- the Parquet footer reader that keeps pyarrow from aborting the process on encrypted column chunks, over
  writer options and over re-serialised footers pyarrow reads (run in a subprocess: an abort kills it);
- memory: a scan holds a row group, not the table (no pre-buffer cache, no memory map); a column read is
  that column alone; ZIP member lookups do not rebuild the name list; point counts are computed once;
- Arrow type variants (string_view / list_view, dictionary strings) give every fixture the verdict and
  the rules of its plain form;
- the row-group advice for any number of oversized row groups; untrusted shapes give findings.
Run: python test_engine-scale.py  (exit 0 = pass).
"""
import copy, glob, hashlib, io, itertools, json, os, random, shutil, struct, subprocess, sys, tempfile, zipfile
import pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:200] if detail and not ok else ''}")

def rules(rep, level="error"):
    return sorted({f["ruleId"] for f in rep["findings"] if f["level"] == level})

def raised(rep):
    return [f["message"][:120] for f in rep["findings"] if " raised " in f["message"]]

def rehash(d, old=None):
    """Recompute the checksum of every files[] entry (of those whose checksum matched `old`, if given)."""
    idx = json.load(open(os.path.join(d, "mzpeak_index.json")))
    for fe in idx["files"]:
        p = os.path.join(d, fe["name"])
        if os.path.isfile(p) and (old is None or fe["name"] in old):
            fe["checksum"] = hashlib.sha512(open(p, "rb").read()).hexdigest()
    json.dump(idx, open(os.path.join(d, "mzpeak_index.json"), "w"))

# ------------------------------------------------------------------ Thrift compact protocol, enough for a footer
def t_parse(buf):
    """A struct as [[field id, type, value]]; a list as (element type, [values])."""
    pos = 0
    def varint():
        nonlocal pos
        v = shift = 0
        while True:
            b = buf[pos]; pos += 1; v |= (b & 0x7F) << shift; shift += 7
            if not b & 0x80: return v
    zz = lambda v: (v >> 1) ^ -(v & 1)
    def value(t, in_list=False):
        nonlocal pos
        if t in (1, 2):
            if in_list: pos += 1; return buf[pos - 1]
            return t == 1
        if t == 3: pos += 1; return buf[pos - 1]
        if t in (4, 5, 6): return zz(varint())
        if t == 7: pos += 8; return buf[pos - 8:pos]
        if t == 8: n = varint(); pos += n; return bytes(buf[pos - n:pos])
        if t in (9, 10):
            b = buf[pos]; pos += 1
            n = varint() if b >> 4 == 15 else b >> 4
            return (b & 0x0F, [value(b & 0x0F, True) for _ in range(n)])
        if t == 11:
            n = varint(); kv = buf[pos] if n else 0; pos += bool(n)
            return ("map", kv, [(value(kv >> 4, True), value(kv & 0x0F, True)) for _ in range(n)])
        if t == 12: return struct_()
        raise ValueError(t)
    def struct_():
        nonlocal pos
        out, fid = [], 0
        while True:
            b = buf[pos]; pos += 1
            if b == 0: return out
            fid = fid + (b >> 4) if b >> 4 else zz(varint())
            out.append([fid, b & 0x0F, value(b & 0x0F)])
    return struct_()

def t_dump(fields):
    out = bytearray()
    def varint(v):
        while True:
            b = v & 0x7F; v >>= 7
            out.append(b | 0x80 if v else b)
            if not v: return
    zz = lambda v: (v << 1) ^ (v >> 63)
    def value(t, v, in_list=False):
        if t in (1, 2):
            if in_list: out.append(v)
        elif t == 3: out.append(v)
        elif t in (4, 5, 6): varint(zz(v))
        elif t == 7: out.extend(v)
        elif t == 8: varint(len(v)); out.extend(v)
        elif t in (9, 10):
            et, items = v
            out.append(len(items) << 4 | et) if len(items) < 15 else (out.append(0xF0 | et), varint(len(items)))
            for x in items: value(et, x, True)
        elif t == 11:
            _, kv, items = v; varint(len(items))
            if items: out.append(kv)
            for k, x in items: value(kv >> 4, k, True); value(kv & 0x0F, x, True)
        elif t == 12: struct_(v)
    def struct_(fields):
        last = 0
        for fid, t, v in fields:
            if t in (1, 2): t = 1 if v else 2
            d = fid - last
            if 0 < d <= 15: out.append(d << 4 | t)
            else: out.append(t); varint(zz(fid))
            value(t, v); last = fid
        out.append(0)
    struct_(fields)
    return bytes(out)

def split(raw):
    n = struct.unpack("<I", raw[-8:-4])[0]
    return raw[:-8 - n], t_parse(raw[-8 - n:-8])

def join(body, footer):
    f = t_dump(footer)
    return body + f + struct.pack("<I", len(f)) + b"PAR1"

field = lambda fields, fid: next(f for f in fields if f[0] == fid)

def leaves_of(raw):
    md = pq.ParquetFile(io.BytesIO(raw)).metadata
    n = struct.unpack("<I", raw[-8:-4])[0]
    return core._encrypted_leaves(raw[-8 - n:-8], md.num_row_groups, md.num_columns)

def main():
    tmp = tempfile.mkdtemp(prefix="mzpeak_engine_")
    try:
        import base64, datetime, pyarrow.parquet.encryption as pe
        class Kms(pe.KmsClient):
            def __init__(self, cfg): super().__init__()
            def wrap_key(self, key, master): return base64.b64encode(key)
            def unwrap_key(self, wrapped, master): return base64.b64decode(wrapped)
        def encrypted_bytes(tbl, cols, **kw):
            cfg = pe.EncryptionConfiguration(footer_key="k", plaintext_footer=True, column_keys={"k": cols},
                                             cache_lifetime=datetime.timedelta(minutes=1), data_key_length_bits=128)
            buf = io.BytesIO()
            pq.write_table(tbl, buf, encryption_properties=pe.CryptoFactory(lambda c: Kms(c)).file_encryption_properties(
                pe.KmsConnectionConfig(), cfg), **kw)
            return buf.getvalue()
    except ImportError:
        encrypted_bytes = None

    print("== the footer reader agrees with pyarrow over writer options ==")
    def table(n):
        r = range(n)
        return pa.table({
            "i": pa.array(list(r), pa.uint64()), "f": pa.array([float(i) if i % 3 else None for i in r]),
            "s": pa.array([f"s{i % 5}" for i in r], pa.large_string()), "b": pa.array([i % 2 == 0 for i in r]),
            "l": pa.array([[float(i)] * (i % 4) for i in r], pa.large_list(pa.float32())),
            "st": pa.array([{"x": i, "y": {"z": str(i), "w": [i, i]}} for i in r],
                           pa.struct([("x", pa.int32()), ("y", pa.struct([("z", pa.string()), ("w", pa.list_(pa.int64()))]))])),
            "m": pa.array([[(f"k{i}", i)] for i in r], pa.map_(pa.string(), pa.int64())),
            "ls": pa.array([[{"a": i, "b": None}] * (i % 3) for i in r], pa.list_(pa.struct([("a", pa.int16()), ("b", pa.binary())]))),
            "d": pa.array([f"d{i % 3}" for i in r]).dictionary_encode(),
            "fsb": pa.array([bytes([i % 256]) * 4 for i in r], pa.binary(4)),
            "dec": pa.array(list(r), pa.decimal128(12, 0)), "ts": pa.array(list(r), pa.timestamp("us", tz="UTC"))})
    rnd, bad, n_enc = random.Random(7), [], 0
    opts = dict(compression=["none", "snappy", "zstd"], use_dictionary=[True, False], write_statistics=[True, False],
                write_page_index=[True, False], data_page_version=["1.0", "2.0"], version=["1.0", "2.4", "2.6"],
                row_group_size=[None, 1, 3, 1000], n=[0, 1, 7, 60], store_schema=[True, False], sorting=[False, True])
    for trial in range(60):
        o = {k: rnd.choice(v) for k, v in opts.items()}
        t = table(o.pop("n"))
        if o.pop("sorting"): o["sorting_columns"] = [pq.SortingColumn(0)]
        buf = io.BytesIO(); pq.write_table(t, buf, **o); raw = buf.getvalue()
        s = pq.ParquetFile(io.BytesIO(raw)).schema
        paths = [s.column(j).path for j in range(len(s))]
        cases = [(raw, set())]
        if encrypted_bytes:
            chosen = rnd.sample(paths, rnd.randint(1, len(paths)))
            cases.append((encrypted_bytes(t, chosen, **o), {paths.index(p) for p in chosen})); n_enc += 1
        for data, want in cases:
            if not pq.ParquetFile(io.BytesIO(data)).metadata.num_row_groups:
                want = set()                       # no row group, no column chunk to ask pyarrow for
            try:
                got = leaves_of(data)
            except Exception as e:
                got = f"{type(e).__name__}: {e}"
            if got != want:
                bad.append((o, sorted(want), got))
    check(f"60 writer configurations, {n_enc} of them encrypted: the encrypted leaves are found exactly", not bad, bad[:2])

    if encrypted_bytes:
        print("== re-serialised footers pyarrow reads: no abort, no error ==")
        a = mf.base()
        tbl = a["tables"]["spectra_metadata.parquet"]
        raw = encrypted_bytes(tbl, ["spectrum_type"], row_group_size=2, write_page_index=True)
        body, footer = split(raw)
        def crafted(edit):
            f = copy.deepcopy(footer); edit(f); return join(body, f)
        def groups(f): return field(f, 4)[2][1]
        def reorder(f):
            for rg in groups(f): rg.sort(key=lambda x: (x[0] == 1, x[0]))          # columns last
        def first_group_plain(f):
            for cc in field(groups(f)[0], 1)[2][1]: cc[:] = [x for x in cc if x[0] not in (8, 9)]
        def descending(f):
            for rg in groups(f): rg.sort(key=lambda x: -x[0])                      # long-form field headers
        def columns_twice(f):
            rg = groups(f)[0]; rg.append(copy.deepcopy(field(rg, 1))); rg.sort(key=lambda x: x[0])
        def unknown_field(f):
            f.append([30, 12, [[1, 7, b"\x00" * 8], [2, 9, (5, [1, 2, 3])], [3, 11, ("map", 0x88, [(b"k", b"v")])]]])
        variants = {"row-group fields reordered": reorder, "crypto metadata in the second row group only": first_group_plain,
                    "descending field ids": descending, "columns list written twice": columns_twice,
                    "an unknown FileMetaData field": unknown_field}
        for label, edit in variants.items():
            data = crafted(edit)
            try:
                got = leaves_of(data)
            except Exception as e:
                got = f"fallback ({type(e).__name__})"
            d = os.path.join(tmp, "craft"); mf.write(a, d)
            open(os.path.join(d, "spectra_metadata.parquet"), "wb").write(data); rehash(d)
            r = subprocess.run([sys.executable, "-W", "ignore", "-m", "mzpeak_validator", d], cwd=HERE, capture_output=True, text=True)
            ok = r.returncode == 0 and " raised " not in r.stdout and (got == {6} or str(got).startswith("fallback"))
            check(f"{label}: encrypted leaves {got}, the run passes", ok, f"exit {r.returncode} {r.stdout[-300:]} {r.stderr[-200:]}")
        # a footer the reader cannot follow: no column chunk metadata is asked of pyarrow, one info finding
        d = os.path.join(tmp, "craft"); mf.write(a, d)
        open(os.path.join(d, "spectra_metadata.parquet"), "wb").write(crafted(columns_twice)); rehash(d)
        rep = run(d)
        info = [f["message"] for f in rep["findings"] if f["level"] == "info" and "could not be inspected" in f["message"]]
        check("an unreadable footer: an info finding, verdict PASS", rep["verdict"] == "PASS" and info, rules(rep))
        ar = core.Archive(d)
        check("... and chunks() asks pyarrow for nothing", ar.chunks("spectra_metadata") == [] and ar._footer_unread)
        ar.cleanup()
        fb = raw[-8 - struct.unpack("<I", raw[-8:-4])[0]:-8]
        try:
            core._encrypted_leaves(fb, 3, 99)
            check("counts other than pyarrow's raise ValueError", False)
        except ValueError:
            check("counts other than pyarrow's raise ValueError", True)

    print("== memory: a scan holds a row group, not the table ==")
    rows, per = 20000, 400                          # 8 M doubles = 64 MB, in 40 row groups
    import numpy as np
    vals = pa.array(np.random.default_rng(1).random(rows * per))
    big = pa.table({"chunk": pa.StructArray.from_arrays(
        [pa.array([i // 10 for i in range(rows)], pa.uint64()),
         pa.LargeListArray.from_arrays(pa.array(range(0, rows * per + 1, per), pa.int64()), vals)],
        names=["spectrum_index", "intensity"])})
    del vals
    d = os.path.join(tmp, "big"); os.makedirs(d)
    pq.write_table(big, os.path.join(d, "x.parquet"), row_group_size=rows // 40, compression="none")
    del big
    json.dump({"files": [{"name": "x.parquet", "entity_type": "other", "data_kind": "other"}], "metadata": {}},
              open(os.path.join(d, "mzpeak_index.json"), "w"))
    z = d + ".mzpeak"
    with zipfile.ZipFile(z, "w", zipfile.ZIP_STORED) as zf:
        for fn in ("x.parquet", "mzpeak_index.json"): zf.write(os.path.join(d, fn), fn)
    for label, path in (("unpacked directory", d), ("stored ZIP", z)):
        ar = core.Archive(path)
        base_alloc, peak = pa.total_allocated_bytes(), 0
        for (arr,) in ar.iter_batches("x.parquet", "chunk.intensity", batch_size=core.LIST_BATCH):
            peak = max(peak, pa.total_allocated_bytes() - base_alloc)
        del arr
        after = pa.total_allocated_bytes() - base_alloc
        check(f"{label}: a 64 MB list column streams in {peak >> 20} MB and leaves {after >> 20} MB",
              peak < (24 << 20) and after < (4 << 20), (peak, after))
        col = ar.column("x.parquet", "chunk.spectrum_index")
        check(f"{label}: one struct member is read alone", len(col) == rows and pa.total_allocated_bytes() - base_alloc < (8 << 20),
              pa.total_allocated_bytes() - base_alloc)
        ar.cleanup()
    check("no memory map of the archive", not hasattr(core, "_mmap"))

    print("== scale: member lookups and repeated scans ==")
    v = os.path.join(tmp, "valid"); mf.write(mf.base(), v)
    idx = json.load(open(os.path.join(v, "mzpeak_index.json")))
    zm = os.path.join(tmp, "many.mzpeak")
    with zipfile.ZipFile(zm, "w", zipfile.ZIP_STORED) as zf:
        for fe in idx["files"]: zf.write(os.path.join(v, fe["name"]), fe["name"])
        for i in range(3000):
            zf.writestr(f"vendor/p{i}.bin", b"%d" % i)
            idx["files"].append({"name": f"vendor/p{i}.bin", "entity_type": "other", "data_kind": "proprietary",
                                 "checksum": hashlib.sha512(b"%d" % i).hexdigest()})
        zf.writestr("mzpeak_index.json", json.dumps(idx))
    calls, orig = [0], zipfile.ZipFile.namelist
    def counting(self): calls[0] += 1; return orig(self)
    zipfile.ZipFile.namelist = counting
    try:
        rep = run(zm, quick=True)
    finally:
        zipfile.ZipFile.namelist = orig
    check(f"3000 members: the name list is built {calls[0]} times, not once per lookup",
          rep["verdict"] == "PASS" and calls[0] < 20, (rep["verdict"], calls[0]))
    a = mf.base(layout="chunk")
    sd = a["tables"]["spectra_data.parquet"]
    a["tables"]["spectra_data.parquet"] = sd.replace_schema_metadata({**sd.schema.metadata, b"spectrum_data_point_count": b"12"})
    c = os.path.join(tmp, "chunk"); mf.write(a, c)
    n, orig_ppe = [0], core._points_per_entity
    def counted(*args): n[0] += 1; return orig_ppe(*args)
    core._points_per_entity = counted
    try:
        rep = run(c)
    finally:
        core._points_per_entity = orig_ppe
    check(f"the points per entity of a chunked table are counted once for two rules ({n[0]})", rep["verdict"] == "PASS" and n[0] == 1)

    print("== Arrow type variants: every fixture keeps its verdict and rules ==")
    def xf(arr, how):
        t, mask = arr.type, (pc.is_null(arr) if arr.null_count else None)
        if pa.types.is_struct(t):
            kids = [xf(arr.field(i), how) for i in range(t.num_fields)]
            return pa.StructArray.from_arrays(kids, fields=[pa.field(f.name, k.type, f.nullable, f.metadata)
                                                            for f, k in zip(t, kids)], mask=mask)
        if pa.types.is_list(t) or pa.types.is_large_list(t):
            offs = arr.offsets
            if how == "list_view":
                cls = pa.ListViewArray if pa.types.is_list(t) else pa.LargeListViewArray
                return cls.from_arrays(offs[:-1], pc.subtract(offs[1:], offs[:-1]), xf(arr.values, how), mask=mask)
            return pa.LargeListArray.from_arrays(offs.cast(pa.int64()), xf(arr.values, how), mask=mask)
        if pa.types.is_string(t) or pa.types.is_large_string(t):
            return arr.cast(pa.string_view()) if how == "view" else arr.dictionary_encode()
        if (pa.types.is_binary(t) or pa.types.is_large_binary(t)) and how == "view":
            return arr.cast(pa.binary_view())
        return arr
    fx = os.path.join(tmp, "fixtures"); mf.build_all(fx)
    diffs, n_cases, skipped = [], 0, 0
    for exp in sorted(glob.glob(f"{fx}/*/*.expected.json")):
        src = exp[:-len(".expected.json")]
        if not os.path.isdir(src):
            continue                                # a ZIP fixture: its members are not rewritten here
        try:
            idx = json.load(open(os.path.join(src, "mzpeak_index.json")))
        except ValueError:
            idx = None
        if not isinstance(idx, dict) or not isinstance(idx.get("files"), list):
            continue                                # a broken index is the case itself
        if any(isinstance(fe, dict) and fe.get("data_kind") == "signature" for fe in idx["files"]):
            continue                                # rewriting a signed member breaks its signature digest (provenance.md)
        plain = run(src)
        old = {fe.get("name"): fe.get("checksum") for fe in idx.get("files", []) if isinstance(fe, dict)}
        old = {k: v for k, v in old.items() if isinstance(k, str) and os.path.isfile(os.path.join(src, k))
               and v == hashlib.sha512(open(os.path.join(src, k), "rb").read()).hexdigest()}
        for how in ("view", "list_view", "dictionary"):
            d = os.path.join(tmp, "variant"); shutil.rmtree(d, ignore_errors=True); shutil.copytree(src, d)
            for name in old:
                p = os.path.join(d, name)
                try:
                    pf = pq.ParquetFile(p); t = pf.read()
                except Exception:
                    continue                        # not Parquet, or encrypted
                page_index = pf.metadata.num_row_groups == 0 or pf.metadata.row_group(0).column(0).has_offset_index
                try:
                    cols = [xf(cc.combine_chunks(), how) for cc in t.columns]
                    t = pa.Table.from_arrays(cols, schema=pa.schema([pa.field(f.name, cc.type, f.nullable, f.metadata)
                                                                     for f, cc in zip(t.schema, cols)], metadata=t.schema.metadata))
                    rg = pf.metadata.row_group(0).num_rows if pf.metadata.num_row_groups > 1 else None   # keep row groups
                    pq.write_table(t, p, write_page_index=page_index, row_group_size=rg)
                except pa.ArrowNotImplementedError:   # this pyarrow cannot build or write the type (views: < 18, or nested)
                    skipped += 1; break
            else:
                rehash(d, old)
                got = run(d); n_cases += 1
                want_rules = (plain["verdict"], rules(plain), rules(plain, "warning"))
                got_rules = (got["verdict"], rules(got), rules(got, "warning"))
                if got_rules != want_rules or raised(got):
                    diffs.append(f"{os.path.relpath(src, fx)} [{how}]: {want_rules} -> {got_rules} {raised(got)}")
    check(f"{n_cases} fixture variants (string_view, list_view, dictionary strings; {skipped} not writable) as their "
          f"plain form", not diffs and n_cases > 150, diffs[:3])

    print("== row-group advice, untrusted shapes ==")
    a = mf.base(); g = os.path.join(tmp, "rg"); mf.write(a, g)
    pq.write_table(a["tables"]["spectra_data.parquet"], os.path.join(g, "spectra_data.parquet"), write_page_index=True,
                   row_group_size=4)
    rehash(g)
    rep_ = core.Report(core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9")), g)
    ar = core.Archive(g)
    core.p_parquet_row_group_health(ar, {"id": "t"}, rep_, {"max_bytes": 10})
    ar.cleanup()
    msgs = [f["message"] for f in rep_.findings if f["level"] == "info"]
    check("three row groups above max_bytes -> one info finding (parquet.md: an upper bound per row group, no keyword)",
          len(msgs) == 1 and "3 of 3" in msgs[0], msgs)
    a = mf.base()
    item = mf.PARAM
    a["tables"]["spectra_metadata.parquet"] = mf.col(a["tables"]["spectra_metadata.parquet"], "parameters",
                                                     pa.array([[[mf.param("MS:1000285", "total ion current", float=1.0)]]] * 3,
                                                              pa.large_list(pa.large_list(item))))
    p = os.path.join(tmp, "nested"); mf.write(a, p)
    rep = run(p)
    check("a parameters list of lists: nothing raises", not raised(rep), raised(rep))
    rep = run(os.path.join(fx, "fail", "array_index_nested_too_deeply"))
    check("an array index nested 100000 deep: a finding, nothing raises", "array_index_valid" in rules(rep) and not raised(rep),
          raised(rep))

    shutil.rmtree(tmp, ignore_errors=True)
    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
