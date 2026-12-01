#!/usr/bin/env python
"""Container and engine robustness (review 2, package container) where a directory fixture cannot say it:
damaged, unsupported and hostile ZIP members and Parquet pages give findings, never "rule … raised …" or an
abort; local and remote runs agree (CRC, bounded inflation, 'version needed to extract'); a remote unpacked
prefix is "not validated"; offsets wrapped at 4 GiB; a newer minor metadata.version; no pandas; the linear
joins of _param_entries and entity_keys.
Run: python test_fix_container.py  (exit 0 = pass).
"""
import builtins, copy, http.server, importlib.util, io, os, re, struct, subprocess, sys, tempfile, threading
import tracemalloc, types, zipfile, zlib
import numpy as np, pyarrow as pa, pyarrow.parquet as pq
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf
from test_container import archive, zipped, set_flag

def _module(fn):
    spec = importlib.util.spec_from_file_location(fn[:-3].replace("-", "_"), os.path.join(HERE, fn))
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:300] if detail and not ok else ''}")

def raised(rep):
    return [f["message"][:160] for f in rep["findings"] if " raised " in f["message"]]

def msgs(rep, rule, level=None):
    return [f["message"] for f in rep["findings"] if f["ruleId"] == rule and (level is None or f["level"] == level)]

def sig(rep):
    return sorted((f["level"], f["ruleId"]) for f in rep["findings"] if f["level"] in ("error", "warning"))

class Host(http.server.ThreadingHTTPServer):
    """Byte ranges of `files`; `pages`: path -> (status, body, headers) answered as they are."""
    daemon_threads = True
    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.files, self.pages = {}, {}
        threading.Thread(target=self.serve_forever, daemon=True).start()
    def url(self, name):
        return f"http://127.0.0.1:{self.server_address[1]}/{name}"

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def reply(self, status, body=b"", **headers):
        self.send_response(status)
        for k, v in {**headers, "Content-Length": str(len(body))}.items():
            self.send_header(k.replace("_", "-"), v)
        self.end_headers(); self.wfile.write(body)
    def do_GET(self):
        path = self.path.lstrip("/")
        if path in self.server.pages:
            status, body, headers = self.server.pages[path]
            return self.reply(status, body, **headers)
        data = self.server.files.get(path)
        if data is None:
            return self.reply(404)
        m = re.fullmatch(r"bytes=([0-9]+)-([0-9]*)", self.headers.get("Range", ""))
        if not m:
            return self.reply(200, data)
        start, end = int(m.group(1)), min(int(m.group(2) or len(data) - 1), len(data) - 1)
        if start >= len(data):
            return self.reply(416, Content_Range=f"bytes */{len(data)}")
        self.reply(206, data[start:end + 1], Content_Range=f"bytes {start}-{end}/{len(data)}")

def zip_entries(path):
    """{name: (local header position, central record position)} of a ZIP file."""
    b = open(path, "rb").read()
    with zipfile.ZipFile(path) as z:
        at = z.start_dir
        out = {zi.filename: [zi.header_offset, None] for zi in z.infolist()}
    i = b.find(b"PK\x01\x02", at)
    while i >= 0:
        n = struct.unpack_from("<H", b, i + 28)[0]
        out[b[i + 46:i + 46 + n].decode()][1] = i
        i = b.find(b"PK\x01\x02", i + 46 + n)
    return out

def patch(path, name, **fields):
    """Set ZIP header fields of member `name` in its local header and central record: crc, size (uncompressed),
    method; local_sig / data_xor damage the local header signature / the first data byte."""
    b = bytearray(open(path, "rb").read())
    lh, cd = zip_entries(path)[name]
    for k, v in fields.items():
        if k == "crc": struct.pack_into("<I", b, lh + 14, v); struct.pack_into("<I", b, cd + 16, v)
        elif k == "size": struct.pack_into("<I", b, lh + 22, v); struct.pack_into("<I", b, cd + 24, v)
        elif k == "method": struct.pack_into("<H", b, lh + 8, v); struct.pack_into("<H", b, cd + 10, v)
        elif k == "local_sig": b[lh:lh + 4] = b"XX\x03\x04"
        elif k == "data_xor":
            n, m = struct.unpack_from("<HH", b, lh + 26); b[lh + 30 + n + m] ^= v
    open(path, "wb").write(bytes(b))

REAL = _module("test_imaging-provenance.py").REAL        # a real CMS signature (its digest is of b"mzPeak")

def signed(rows):
    """Edit: a provenance/signature table over rows (filename, offset, length), every signature REAL — each row's
    digest mismatches, so a mismatch finding proves the row was digested."""
    def edit(a):
        a["tables"]["provenance.parquet"] = pa.table({
            "index": pa.array(range(len(rows)), pa.uint64()), "filename": pa.array([r[0] for r in rows]),
            "offset": pa.array([r[1] for r in rows], pa.uint64()), "length": pa.array([r[2] for r in rows], pa.uint64()),
            "signature": pa.array([REAL] * len(rows), pa.binary())})
        a["files"]["provenance.parquet"] = {"entity_type": "provenance", "data_kind": "signature"}
    return edit

def main():
    tmp = tempfile.mkdtemp(prefix="mzpeak_fix_container_")
    core._Http.PAUSE = 0.01
    host = Host()
    def serve(path):
        name = os.path.basename(path); host.files[name] = open(path, "rb").read(); return host.url(name)
    SM, SD = "spectra_metadata.parquet", "spectra_data.parquet"

    print("== R010 / R082: provenance digests of members that cannot be read ==")
    d = archive(tmp, "prov_big", signed([(SD, None, None), (SD, 2 ** 63, None), ("*", None, None)]))
    rep = run(d)
    glob = [m for m in msgs(rep, "provenance_signatures", "error") if "row 2's message-digest" in m]
    check("an offset of 2^63 with a null length is digested (no bytes), and the glob row after it is still checked",
          not raised(rep) and glob and any("row 1's message-digest" in m for m in msgs(rep, "provenance_signatures")),
          (raised(rep), msgs(rep, "provenance_signatures")))
    rep = run(zipped(d))
    check("... the same as a stored ZIP", not raised(rep) and any("row 2's message-digest" in m for m in msgs(rep, "provenance_signatures")),
          raised(rep))
    for label, kw, deflate in (("a damaged local header", dict(local_sig=True), ()), ("a bad CRC-32 of a deflated member", {}, (SM,)),
                               ("a ZIP-encrypted deflated member", {}, (SM,)), ("a damaged deflate stream", dict(data_xor=0xFF), (SM,))):
        z = zipped(archive(tmp, "prov_" + str(len(label)), signed([(SM, None, None), ("*", None, None)])), deflate=deflate)
        if "CRC" in label:
            patch(z, SM, crc=zipfile.ZipFile(z).getinfo(SM).CRC ^ 1)
        elif "encrypted" in label:
            set_flag(z, SM, 0x1)
        else:
            patch(z, SM, **kw)
        rep = run(z)
        fails = msgs(rep, "provenance_signatures") + msgs(rep, "provenance_table_structure")
        check(f"{label}: a finding about the row, no 'raised', the glob row still checked",
              not raised(rep) and any("cannot be read" in m for m in fails) and any("row 1's message-digest" in m for m in fails),
              (raised(rep), fails))

    print("== R082 / R020: zipfile and pyarrow failures are findings ==")
    z = zipped(archive(tmp, "method9", lambda a: a["files"].update({"absent.parquet": {"entity_type": "other", "data_kind": "other",
                                                                                     "checksum": "0" * 128}})), deflate={SM})
    patch(z, SM, method=9)
    rep = run(z)
    check("a member of compression method 9: no 'raised', the later files[] entries still checked",
          not raised(rep) and any("missing file: absent.parquet" in m for m in msgs(rep, "index_files_present")), raised(rep))
    sdrf = lambda a: [a["members"].update({"run.sdrf.tsv": b"source name\tcomment[data file]\nliver\trun.raw\n"}),
                      a["files"].update({"run.sdrf.tsv": {"entity_type": "other", "data_kind": "sdrf"}}),
                      a["metadata"].update(sample_list=[{"id": "s1", "name": "liver"}])]
    for label, damage in (("ZIP-encrypted", lambda z: set_flag(z, "run.sdrf.tsv", 0x1)),
                          ("CRC-32 wrong", lambda z: patch(z, "run.sdrf.tsv", data_xor=0x20))):
        z = zipped(archive(tmp, "sdrf_" + label[:3], sdrf)); damage(z)
        rep = run(z)
        check(f"an SDRF member {label}: no 'raised'", not raised(rep), raised(rep))
    def bad_utf8(a):
        vals = [b"MS:1000128", b"MS:10\xa80128", b"MS:1000128"]
        a["tables"][SM] = mf.col(a["tables"][SM], "spectrum_representation", pa.array(vals, pa.binary()).view(pa.string()))
    rep = run(archive(tmp, "utf8", bad_utf8))
    check("a STRING value that is not UTF-8: FAIL with findings, no 'raised'", rep["verdict"] == "FAIL" and not raised(rep), raised(rep))
    a = mf.base(layout="chunk", n=1); d = os.path.join(tmp, "rowsplit")
    orig = mf.pq.write_table
    try:                                               # pyarrow < 18 has no max_rows_per_page
        orig(pa.table({"x": [1]}), io.BytesIO(), max_rows_per_page=1); tiny = {"max_rows_per_page": 1, "data_page_size": 1}
    except TypeError:
        tiny = {"data_page_size": 1}
    mf.pq.write_table = lambda t, where, **kw: orig(t, where, **{**kw, **tiny})
    try:
        mf.write(a, d)
    finally:
        mf.pq.write_table = orig
    try:
        pq.read_table(os.path.join(d, SD)); unreadable = False
    except pa.ArrowInvalid:
        unreadable = True
    rep = run(d)
    check(f"a table pyarrow reads only with ArrowInvalid ({'reproduced' if unreadable else 'not reproduced by this pyarrow'}): "
          f"'could not read', no 'raised'", not raised(rep) and (not unreadable or any(
              "could not read" in f["message"] for f in rep["findings"])), raised(rep))
    ar = core.Archive(d)
    try:
        if unreadable:
            next(ar.pf(SD).iter_batches()); check("ArrowInvalid from a read is DamagedMember", False)
    except core.DamagedMember:
        check("ArrowInvalid from a read is DamagedMember (an OSError)", issubclass(core.DamagedMember, OSError))
    finally:
        ar.cleanup()

    print("== R011: no pandas ==")
    src = open(core.__file__).read()
    check("the engine calls no to_pandas* and imports no pandas", not re.search(r"^[^#\n]*(\.to_pandas|import pandas)", src, re.M))
    d = archive(tmp, "chunk", layout="chunk")
    code = ("import sys, importlib.abc\n"                 # an install without pandas: importing it fails
            "class Block(importlib.abc.MetaPathFinder):\n"
            "    def find_spec(self, name, path, target=None):\n"
            "        if name.split('.')[0] == 'pandas': raise ModuleNotFoundError(\"No module named 'pandas'\")\n"
            "sys.meta_path.insert(0, Block())\n"
            "from mzpeak_validator import run; r = run(sys.argv[1])\n"
            "print(r['verdict'], [f['message'] for f in r['findings'] if ' raised ' in f['message']])")
    p = subprocess.run([sys.executable, "-W", "ignore", "-c", code, d], cwd=HERE, capture_output=True, text=True)
    check("a chunked archive with float chunk values passes with pandas unimportable", p.stdout.strip() == "PASS []", p.stdout + p.stderr[-300:])

    print("== R012: provenance chunk rows never ask pyarrow for encrypted column chunk metadata ==")
    es = _module("test_engine-scale.py")
    try:
        import base64, datetime, pyarrow.parquet.encryption as pe
        class Kms(pe.KmsClient):
            def __init__(self, cfg): super().__init__()
            def wrap_key(self, key, master): return base64.b64encode(key)
            def unwrap_key(self, wrapped, master): return base64.b64decode(wrapped)
        a = mf.base(); sd = a["tables"].pop(SD)
        cfg = pe.EncryptionConfiguration(footer_key="k", plaintext_footer=True, column_keys={"k": ["point.intensity"]},
                                         cache_lifetime=datetime.timedelta(minutes=1), data_key_length_bits=128)
        buf = io.BytesIO()
        pq.write_table(sd, buf, write_page_index=True, encryption_properties=pe.CryptoFactory(lambda c: Kms(c)).file_encryption_properties(
            pe.KmsConnectionConfig(), cfg))
        body, footer = es.split(buf.getvalue())
        footer.append(copy.deepcopy(es.field(footer, 4)))   # row_groups twice: a footer _encrypted_leaves cannot follow
        a["members"][SD] = es.join(body, footer)
        a["tables"]["provenance.parquet"] = pa.table({
            "index": pa.array([0, 1, 2], pa.uint64()), "filename": pa.array([SD, SD, "*"]),
            "row_group": pa.array([None, 0, None], pa.uint64()), "column": pa.array([None, 2, None], pa.uint64()),
            "offset": pa.array([None] * 3, pa.uint64()), "length": pa.array([None] * 3, pa.uint64()),
            "signature": pa.array([REAL] * 3, pa.binary())})
        a["files"]["provenance.parquet"] = {"entity_type": "provenance", "data_kind": "signature"}
        d = os.path.join(tmp, "enc_dup"); mf.write(a, d)
        for quick in ([], ["--quick"]):
            p = subprocess.run([sys.executable, "-W", "ignore", "-m", "mzpeak_validator", d, *quick], cwd=HERE, capture_output=True, text=True)
            check(f"a row naming an encrypted column chunk of a footer the reader cannot follow: no abort {quick}",
                  p.returncode in (0, 1) and " raised " not in p.stdout, (p.returncode, p.stdout[-200:], p.stderr[-200:]))
    except ImportError:
        print("  (pyarrow without Parquet encryption: skipped)")

    print("== R013: 'version needed to extract' above 6.3, locally and remotely ==")
    z = zipped(archive(tmp, "v64"))
    for name, (lh, cd) in zip_entries(z).items():
        b = bytearray(open(z, "rb").read()); b[cd + 6] = 64; open(z, "wb").write(bytes(b))
    local, remote = run(z), run(serve(z))
    check("local and remote: PASS with the same findings, an info naming the version", local["verdict"] == remote["verdict"] == "PASS"
          and sig(local) == sig(remote) and msgs(local, "zip_member_flags", "info"), (sig(local), sig(remote)))

    print("== R022: a remote unpacked prefix is not validated ==")
    d = archive(tmp, "prefix")
    for fn in os.listdir(d):
        host.files["run.mzpeak/" + fn] = open(os.path.join(d, fn), "rb").read()
    for label, page in (("an empty folder object (416, bytes */0)", (416, b"", {"Content_Range": "bytes */0"})),
                        ("an index page served with Range (206)", (206, b"<html>index</html>", {"Content_Range": "bytes 0-17/18"}))):
        host.pages["run.mzpeak/"] = page
        try:
            run(host.url("run.mzpeak/")); check(f"{label}: RemoteError", False, "no exception")
        except core.RemoteError as e:
            check(f"{label}: RemoteError (not validated), not FAIL", "unpacked mzPeak prefix" in str(e), e)
        p = subprocess.run([sys.executable, "-W", "ignore", "-m", "mzpeak_validator", host.url("run.mzpeak/")], capture_output=True, text=True)
        check(f"{label}: the CLI exits 2", p.returncode == 2, p.stdout[-200:] + p.stderr[-200:])
    host.files["trunc.mzpeak"] = open(zipped(archive(tmp, "trunc")), "rb").read()[:-200]
    rep = run(host.url("trunc.mzpeak"))
    check("a truncated remote ZIP (no index below it) stays a finding", rep["verdict"] == "FAIL" and "index_files_present" in
          [r for _, r in sig(rep)], sig(rep))

    print("== R085: member reads bounded by the declared size, CRC-checked remotely too ==")
    z = zipped(archive(tmp, "badcrc"))
    patch(z, "mzpeak_index.json", crc=zipfile.ZipFile(z).getinfo("mzpeak_index.json").CRC ^ 0xFFFFFFFF)
    local, remote = run(z), run(serve(z))
    check("a stored index with a wrong CRC-32: FAIL locally and remotely", local["verdict"] == remote["verdict"] == "FAIL"
          and sig(local) == sig(remote), (sig(local), sig(remote)))
    d = archive(tmp, "bomb")
    text = open(os.path.join(d, "mzpeak_index.json"), "rb").read()
    open(os.path.join(d, "mzpeak_index.json"), "wb").write(text + b" " * (64 << 20))
    z = zipped(d, deflate={"mzpeak_index.json"})
    patch(z, "mzpeak_index.json", size=len(text), crc=zlib.crc32(text))
    for label, target in (("locally", z), ("remotely", serve(z))):
        tracemalloc.start()
        ar = core.Archive(target)
        peak = tracemalloc.get_traced_memory()[1]; tracemalloc.stop()
        ok = isinstance(ar.index, dict); ar.cleanup()
        check(f"an index inflating 64 MiB past its declared size is read {label} without inflating it (peak "
              f"{peak >> 20} MiB)", ok and peak < 32 << 20)
    check("... and both runs agree", sig(run(z)) == sig(run(serve(z))))

    print("== R046: a newer minor metadata.version may define a column ==")
    def future(version, name="future_column", mapped=True):
        def edit(a):
            a["metadata"]["version"] = version
            a["tables"][SM] = a["tables"][SM].append_column(name, pa.array([1.0, 2.0, 3.0]))
            if mapped:
                a["files"][SM]["column_mapping"].append({"name": "future", "path": name, "accession": None})
        return edit
    rep = run(archive(tmp, "v0100", future("0.10.0")))
    check("0.10.0 with an unprefixed column: PASS, a warning naming the version", rep["verdict"] == "PASS"
          and any("0.10.0" in m for m in msgs(rep, "columns_spectra_metadata", "warning")), sig(rep))
    for v in ("0.9.0", "0.9.7"):
        rep = run(archive(tmp, "v" + v, future(v)))
        check(f"{v} with the same column: FAIL (columns_spectra_metadata)", "columns_spectra_metadata" in
              [r for lv, r in sig(rep) if lv == "error"], sig(rep))
    rep = run(archive(tmp, "v0100opt", future("0.10.0", "opt_x", mapped=False)))
    check("0.10.0 with an opt_ column without a mapping: still an error", "columns_spectra_metadata" in
          [r for lv, r in sig(rep) if lv == "error"], sig(rep))

    print("== R052: a ZIP without ZIP64 records whose offsets wrapped at 4 GiB ==")
    d = archive(tmp, "wrap", lambda a: [a["members"].update({"big.bin": b"B" * 64}),
                                        a["files"].update({"big.bin": {"entity_type": "other", "data_kind": "other"}})])
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_STORED) as zf:
        zf.write(os.path.join(d, "big.bin"), "big.bin")         # first: its data grows by 4 GiB below
        for fn in sorted(os.listdir(d)):
            if fn != "big.bin": zf.write(os.path.join(d, fn), fn)
    Z = buf.getvalue(); cut = 30 + len("big.bin") + 64          # end of big.bin's data
    size = len(Z) + (1 << 32)
    def read(a, b):                                             # the file a writer without ZIP64 leaves: 4 GiB more data,
        out = Z[a:min(b, cut)] if a < cut else b""              # every 32-bit field as it was (wrapped)
        lo, hi = max(a, cut), min(b, cut + (1 << 32))
        out += b"\0" * max(0, hi - lo)
        return out + (Z[max(a, cut + (1 << 32)) - (1 << 32):max(0, b - (1 << 32))] if b > cut + (1 << 32) else b"")
    entries, cd_start = core._central_directory(read, size)
    offs = {e.filename: e.header_offset for e in entries}
    want = {zi.filename: zi.header_offset + (zi.header_offset >= cut) * (1 << 32) for zi in zipfile.ZipFile(io.BytesIO(Z)).infolist()}
    check("each entry's local header is found past the wrap", offs == want, (offs, want))
    fake = types.SimpleNamespace(_cd=entries, _cd_start=cd_start, _raw=read)
    rep = core.Report(core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9")), "x")
    core.p_zip_flags(fake, {"id": "zip_member_flags", "severity": "error"}, rep, {})
    check("zip_member_flags names the ZIP64 MUST for the member whose size wrapped",
          any("ZIP64" in f["message"] and "big.bin" in f["message"] and f["level"] == "error" for f in rep.findings), rep.findings)

    print("== R087 / R090: linear joins ==")
    def in_params(a):
        t = a["tables"][SM].drop(["spectrum_representation"])
        a["tables"][SM] = mf.col(t, "parameters", pa.array([[mf.param("MS:1000128", "profile spectrum")]] * 3, mf.PARAMS))
        a["files"][SM]["column_mapping"] = [m for m in a["files"][SM]["column_mapping"] if m["path"] != "spectrum_representation"]
    ar = core.Archive(archive(tmp, "params", in_params))
    calls = []
    core.sum = lambda it, *start: calls.append(start) or builtins.sum(it, *start)   # shadows the builtin in core
    saved, core.LIST_BATCH = core.LIST_BATCH, 1                # one batch per row
    try:
        rows, accs, _, _ = core._param_entries(ar, "spectra_metadata", {"MS:1000128"})
    finally:
        del core.sum; core.LIST_BATCH = saved; ar.cleanup()
    check("_param_entries joins its batches without sum(lists, [])", rows.tolist() == [0, 1, 2]
          and accs.tolist() == ["MS:1000128"] * 3 and not any(s and isinstance(s[0], list) for s in calls), calls)
    ar = core.Archive(archive(tmp, "keys", chromatograms=True))
    seen = {"unique": 0, "isin": 0}
    real_unique, real_isin = np.unique, np.isin
    np.unique = lambda x, *a, **k: seen.__setitem__("unique", seen["unique"] + np.size(x)) or real_unique(x, *a, **k)
    np.isin = lambda *a, **k: seen.__setitem__("isin", seen["isin"] + 1) or real_isin(*a, **k)
    rep = core.Report(core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9")), "x")
    try:
        core.p_entity_keys(ar, {"id": "entity_keys", "severity": "error"}, rep, {})
    finally:
        np.unique, np.isin = real_unique, real_isin; ar.cleanup()
    check("entity_keys on resolving keys: a range test, no np.unique / np.isin over the key columns",
          not rep.findings and seen == {"unique": 0, "isin": 0}, (seen, rep.findings))

    print(f"\nRESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
