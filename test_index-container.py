#!/usr/bin/env python
"""Checks of the index and the container that directory fixtures cannot express. Remote mode against a
local HTTP server started here (Range requests; stored and deflated members, two members of one name,
ZIP encryption and non-UTF-8 names remotely, a server that ignores Range, transient and persistent HTTP
errors); local ZIPs (a name flagged UTF-8 that is not UTF-8, files that are no ZIP, a damaged index, a
ZIP-encrypted table, a zip bomb, ZIP64 headers); the column index; --profile against metadata.version;
the console encoding. Validates through run() and the CLI.
Run: python test_index-container.py  (exit 0 = pass).
"""
import http.server, io, os, re, struct, subprocess, sys, tarfile, tempfile, threading, types, zipfile
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf
from test_container import archive, rules, set_flag, zipped

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:200] if detail and not ok else ''}")

def sig(rep):
    """The error and warning rule ids of a report, sorted: what a local and a remote run must share."""
    return sorted((f["level"], f["ruleId"]) for f in rep["findings"] if f["level"] in ("error", "warning"))

def raised(rep):
    return [f["message"] for f in rep["findings"] if " raised " in f["message"]]

class Host(http.server.ThreadingHTTPServer):
    """A local HTTP server for byte ranges. ignore_range: answer 200 with the whole file; fail: answer
    503 to that many requests (-1: to every request)."""
    daemon_threads = True
    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.files, self.ignore_range, self.fail = {}, False, 0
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
        s, data = self.server, self.server.files.get(self.path.lstrip("/"))
        if s.fail:
            s.fail -= s.fail > 0
            return self.reply(503)
        if data is None:
            return self.reply(404)
        m = re.fullmatch(r"bytes=([0-9]*)-([0-9]*)", self.headers.get("Range", ""))
        if s.ignore_range or not m:
            return self.reply(200, data)
        a, b = m.groups()
        start, end = (max(0, len(data) - int(b)), len(data) - 1) if a == "" else (int(a), min(int(b or len(data) - 1), len(data) - 1))
        if start >= len(data):
            return self.reply(416, Content_Range=f"bytes */{len(data)}")
        self.reply(206, data[start:end + 1], Content_Range=f"bytes {start}-{end}/{len(data)}")

def flag_raw(path, raw_name, bit):
    """Set a general-purpose flag bit of the member whose name bytes are `raw_name` (local and central header)."""
    b = bytearray(open(path, "rb").read())
    for sig_, off, nlen, at in ((b"PK\x03\x04", 6, 26, 30), (b"PK\x01\x02", 8, 28, 46)):
        i = b.find(sig_)
        while i >= 0:
            n = struct.unpack_from("<H", b, i + nlen)[0]
            if bytes(b[i + at:i + at + n]) == raw_name:
                struct.pack_into("<H", b, i + off, struct.unpack_from("<H", b, i + off)[0] | bit)
            i = b.find(sig_, i + 4)
    open(path, "wb").write(bytes(b))

def named(name, payload=b"x"):
    def edit(a):
        a["members"][name] = payload; a["files"][name] = {"entity_type": "other", "data_kind": "other"}
    return edit

def main():
    tmp = tempfile.mkdtemp(prefix="mzpeak_index_container_")
    core._Http.PAUSE = 0.01
    host = Host()
    def serve(path):
        name = os.path.basename(path); host.files[name] = open(path, "rb").read(); return host.url(name)

    print("== remote mode (HTTP Range requests) ==")
    z = zipped(archive(tmp, "plain"))
    rep = run(serve(z))
    check("a stored ZIP passes remotely", rep["verdict"] == "PASS", sig(rep))
    for label, kw, want in (("deflated index", dict(deflate={"mzpeak_index.json"}), "members_stored"),
                            ("deflated table", dict(deflate={"spectra_data.parquet"}), "members_stored")):
        z = zipped(archive(tmp, label.replace(" ", "_")), **kw)
        local, remote = run(z), run(serve(z))
        check(f"{label}: the remote findings equal the local ones ({want})",
              sig(local) == sig(remote) and want in rules(remote) and not raised(remote), (sig(local), sig(remote)))
    z = zipped(archive(tmp, "twice", named("notes.txt")), twice={"notes.txt"})
    check("two members of one name remotely -> members_listed", "members_listed" in rules(run(serve(z))))
    z = zipped(archive(tmp, "renc", named("notes.txt")))
    set_flag(z, "notes.txt", 0x1)
    rep = run(serve(z))
    check("a ZIP-encrypted member remotely -> zip_member_flags only", rules(rep) == ["zip_member_flags"], sig(rep))
    utf = "résumé.txt"
    z = zipped(archive(tmp, "rlatin1", named(utf)), raw_names={utf: utf.encode("latin-1")})
    check("a name that is not UTF-8 remotely -> zip_member_flags", "zip_member_flags" in rules(run(serve(z))))
    host.files["nozip.mzpeak"] = b"hello, not a zip"
    rep = run(host.url("nozip.mzpeak"))
    check("a resource that is no ZIP -> index_files_present, no engine error", rules(rep) == ["index_files_present"], sig(rep))
    url = serve(zipped(archive(tmp, "transient")))
    host.fail = 2
    rep = run(url)
    check("two transient 503 answers are retried: PASS", rep["verdict"] == "PASS" and host.fail == 0, sig(rep))
    for label, setup in (("a server that ignores Range", lambda: setattr(host, "ignore_range", True)),
                         ("a server that answers 503 to every request", lambda: setattr(host, "fail", -1))):
        setup()
        try:
            run(url); check(f"{label} -> engine error (RemoteError)", False, "no exception")
        except core.RemoteError as e:
            check(f"{label} -> engine error (RemoteError)", True)
        p = subprocess.run([sys.executable, "-W", "ignore", "-m", "mzpeak_validator", url], capture_output=True, text=True)
        check(f"{label}: the CLI exits 2", p.returncode == 2, p.stdout[-300:] + p.stderr[-300:])
        host.ignore_range, host.fail = False, 0
    def fail_later(p):                         # the host fails once the rules run: no finding, an engine error
        if p.get("n") == 1:
            host.fail = -1
    try:
        run(url, progress_cb=fail_later); check("a host failing during the rules -> engine error", False, "no exception")
    except core.RemoteError:
        check("a host failing during the rules -> engine error", True)
    host.fail = 0
    try:
        run("http://127.0.0.1:9/none.mzpeak"); check("connection refused -> engine error", False, "no exception")
    except core.RemoteError:
        check("connection refused -> engine error", True)
    size = len(host.files["transient.mzpeak"])
    check("a range past the end reads as empty (HTTP 416)", core._Http(url).get(size + 10, size + 20) == b"")

    print("== local ZIP: names, damage, encryption, bombs ==")
    z = zipped(archive(tmp, "flagged", named(utf)), raw_names={utf: utf.encode("latin-1")})
    flag_raw(z, utf.encode("latin-1"), 0x800)
    try:
        rep = run(z)
        check("a name flagged UTF-8 that is not UTF-8 -> zip_member_flags, no engine error",
              "zip_member_flags" in rules(rep) and not raised(rep), sig(rep))
    except Exception as e:
        check("a name flagged UTF-8 that is not UTF-8 -> zip_member_flags, no engine error", False, e)
    ok = "données.txt"
    z = zipped(archive(tmp, "mixed", lambda a: [named(utf)(a), named(ok)(a)]),
               raw_names={utf: utf.encode("latin-1"), ok: ok.encode("utf-8")})
    rep = run(z)
    missing = [f["message"] for f in rep["findings"] if ok in f["message"]]
    check("beside a name that is not UTF-8, an unflagged UTF-8 name is still found", not missing, missing)
    d = archive(tmp, "nozip")
    cut = open(zipped(d), "rb").read()
    tarred = os.path.join(tmp, "tar.mzpeak")
    with tarfile.open(tarred, "w") as t:
        t.add(d, arcname=".")
    for label, payload in (("an empty file", b""), ("a ZIP cut short", cut[:len(cut) // 2]), ("a TAR", None)):
        p = tarred if payload is None else os.path.join(tmp, label.split()[-1] + ".mzpeak")
        if payload is not None:
            open(p, "wb").write(payload)
        rep = run(p)
        check(f"{label} -> index_files_present, no engine error", rules(rep) == ["index_files_present"], sig(rep))
    q = subprocess.run([sys.executable, "-W", "ignore", "-m", "mzpeak_validator", os.path.join(tmp, "file.mzpeak")],
                       capture_output=True, text=True)
    check("an empty file: the CLI exits 1 with a report", q.returncode == 1 and "FAIL" in q.stdout, q.stderr[-300:])
    z = zipped(archive(tmp, "crc"))
    b = bytearray(open(z, "rb").read()); i = b.find(b'"files"', b.rfind(b"mzpeak_index.json", 0, b.find(b"PK\x01\x02")))
    b[i + 1:i + 6] = b"FILES"; open(z, "wb").write(bytes(b))            # still JSON, CRC-32 no longer matches
    rep = run(z)
    check("an index with a bad CRC-32 -> index_files_present, no engine error", "index_files_present" in rules(rep), sig(rep))
    z = zipped(archive(tmp, "enctable"))
    set_flag(z, "spectra_data.parquet", 0x1)
    rep = run(z)
    check("a ZIP-encrypted table -> zip_member_flags alone (not opened, not rehashed)",
          rules(rep) == ["zip_member_flags"], sig(rep))
    bomb = os.path.join(tmp, "bomb.mzpeak")
    with zipfile.ZipFile(bomb, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("mzpeak_index.json", b"{}"); zf.writestr("zeros.bin", bytes(101_000_000))
    rep = run(bomb)
    check("a zip bomb is refused with a finding, not an engine error",
          "index_files_present" in rules(rep) and any("refusing" in f["message"] for f in rep["findings"]), sig(rep))
    z = zipped(archive(tmp, "unstored", named("notes.txt")))
    b = bytearray(open(z, "rb").read()); i = b.find(b"PK\x01\x02")
    while b[i + 46:i + 46 + 9] != b"notes.txt":
        i = b.find(b"PK\x01\x02", i + 4)
    struct.pack_into("<I", b, i + 20, 0xFFFFFFFF); open(z, "wb").write(bytes(b))   # says ZIP64, no ZIP64 extra field
    rep = run(z)
    check("a size field that says ZIP64 without a ZIP64 value -> zip_member_flags", "zip_member_flags" in rules(rep)
          and not raised(rep), sig(rep))
    d = archive(tmp, "indexdir"); os.remove(os.path.join(d, "mzpeak_index.json")); os.mkdir(os.path.join(d, "mzpeak_index.json"))
    rep = run(d)
    check("mzpeak_index.json is a directory -> index_files_present, no engine error",
          any("not a file" in f["message"] for f in rep["findings"]), sig(rep))
    d = archive(tmp, "nested")                 # zip -r of the folder rather than of its contents
    z = os.path.join(tmp, "nested.mzpeak")
    with zipfile.ZipFile(z, "w") as zf:
        for fn in sorted(os.listdir(d)):
            zf.write(os.path.join(d, fn), "run/" + fn)
    rep = run(z)
    check("mzpeak_index.json below the root -> index_files_present names where it is",
          any("run/mzpeak_index.json is below it" in f["message"] for f in rep["findings"] if f["level"] == "error"), sig(rep))

    print("== ZIP64 headers of members of 4 GB and more (central directory model) ==")
    G = 5 << 30
    def entry(name, off, size, flags=0, **kw):
        return types.SimpleNamespace(filename=name, not_utf8=False, flag_bits=flags, compress_type=0, name_len=len(name),
                                     file_size=size, compress_size=size, header_offset=off, unstored=False, **kw)
    def zip64(local_extra):                    # the archive's first bytes: the member's local header and extra field
        blob = b"PK\x03\x04" + bytes(22) + struct.pack("<HH", 4, len(local_extra)) + b"big." + local_extra
        return lambda a, b: blob[a:b]
    with_zip64 = struct.pack("<HHQQ", 1, 16, G, G)
    for label, cd, local, want in (
            ("a 5 GiB member with ZIP64 in both headers", [entry("big.", 0, G)], with_zip64, False),
            ("a 5 GiB member whose local header has no ZIP64 field", [entry("big.", 0, G)], b"", True),
            ("... that defers its sizes to a data descriptor", [entry("big.", 0, G, flags=0x8)], b"", False),
            ("a member whose sizes wrapped at 4 GiB", [entry("big.", 0, G - (4 << 30))], with_zip64, True)):
        ar = types.SimpleNamespace(_cd=cd, _cd_start=G + 34, _raw=zip64(local))
        rep_ = core.Report(core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9")), "x")
        core.p_zip_flags(ar, {"id": "zip_member_flags"}, rep_, {})
        check(f"{label} -> {'zip_member_flags' if want else 'no finding'}", bool(rep_.findings) == want, rep_.findings)

    print("== the column index (page index) ==")
    d = archive(tmp, "colidx")
    ar = core.Archive(d)
    real = ar.chunks
    def without(name):
        out = []
        for c in real(name):
            out.append(types.SimpleNamespace(**{k: getattr(c, k) for k in ("path_in_schema", "physical_type", "is_stats_set",
                                                                             "statistics", "has_offset_index", "num_values")},
                                             has_column_index=c.path_in_schema not in ("index", "time", "data_processing_id")))
        return out
    ar.chunks = without
    rep_ = core.Report(core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9")), d)
    core.p_parquet_page_index(ar, {"id": "parquet_page_index"}, rep_, {})
    msgs = [f["message"] for f in rep_.findings]
    check("an integer and a float column (no NaN) without a column index -> parquet_page_index; one of nulls only passes",
          len(msgs) == 1 and "'index'" in msgs[0] and "'time'" in msgs[0] and "data_processing_id" not in msgs[0], msgs)
    ar.cleanup()

    print("== --profile against metadata.version ==")
    prof = str(core.PROFILES_ROOT / "mzpeak-0.9")
    for version, want in (("0.9.0", None), ("0.8.0", "warning"), ("7.0.0", "error")):
        d = archive(tmp, "v" + version.replace(".", ""), lambda a: a["metadata"].update(version=version))
        got = [f["level"] for f in run(d, profile=prof)["findings"] if f["ruleId"] == "profile_resolution"]
        check(f"--profile mzpeak-0.9, metadata.version {version} -> {want or 'no finding'}", got == ([want] if want else []), got)

    print("== the console encoding ==")
    d = archive(tmp, "cjk", named("数据/信号.txt"))
    p = subprocess.run([sys.executable, "-W", "ignore", "-m", "mzpeak_validator", d, "--log", os.path.join(tmp, "f.log")],
                       capture_output=True, text=True, env={**os.environ, "PYTHONIOENCODING": "ascii"})
    check("a non-ASCII member name on an ASCII console: exit 0, no traceback", p.returncode == 0 and "Traceback" not in p.stderr,
          p.stderr[-300:])

    host.shutdown()
    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
