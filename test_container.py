#!/usr/bin/env python
"""Checks the directory fixtures of make_fixtures.py cannot express: the ZIP container (stored
members, encryption flag, UTF-8 names, duplicate and unlisted members, extraction of large members),
encrypted Parquet, --quick, and the row-group advice. Validates through run().
Run: python test_container.py  (exit 0 = pass).
"""
import json, os, struct, sys, tempfile, zipfile
import pyarrow as pa, pyarrow.parquet as pq
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:160] if detail and not ok else ''}")

def rules(rep, level="error"):
    return [f["ruleId"] for f in rep["findings"] if f["level"] == level]

def zipped(d, deflate=(), raw_names=None, twice=()):
    """The unpacked archive d as d.mzpeak. raw_names: {member: name bytes} — the member is written
    under those bytes with the language-encoding flag unset (zipfile itself always sets it)."""
    out, patch = d + ".mzpeak", {}
    with zipfile.ZipFile(out, "w", zipfile.ZIP_STORED) as z:
        for root, _, fns in os.walk(d):
            for fn in sorted(fns):
                rel = os.path.relpath(os.path.join(root, fn), d).replace(os.sep, "/")
                name = rel
                if raw_names and rel in raw_names:
                    name = "~" * len(raw_names[rel]); patch[name.encode()] = raw_names[rel]
                zi = zipfile.ZipInfo(name)
                zi.compress_type = zipfile.ZIP_DEFLATED if rel in deflate else zipfile.ZIP_STORED
                data = open(os.path.join(root, fn), "rb").read()
                for _ in range(2 if rel in twice else 1):
                    z.writestr(zi, data)
    if patch:
        b = open(out, "rb").read()
        for k, v in patch.items(): b = b.replace(k, v)
        open(out, "wb").write(b)
    return out

def set_flag(path, member, bit):
    """Set a general-purpose flag bit of `member` in its local and central ZIP headers."""
    b = bytearray(open(path, "rb").read())
    name = member.encode()
    for sig, off in ((b"PK\x03\x04", 6), (b"PK\x01\x02", 8)):
        i = b.find(sig)
        while i >= 0:
            n = struct.unpack_from("<H", b, i + (26 if off == 6 else 28))[0]
            if bytes(b[i + (30 if off == 6 else 46):][:n]) == name:
                struct.pack_into("<H", b, i + off, struct.unpack_from("<H", b, i + off)[0] | bit)
            i = b.find(sig, i + 4)
    open(path, "wb").write(bytes(b))

def archive(tmp, name, edit=None, **kw):
    a = mf.base(**kw)
    if edit: edit(a)
    d = os.path.join(tmp, name); mf.write(a, d)
    return d

def main():
    tmp = tempfile.mkdtemp(prefix="mzpeak_container_")
    print("== ZIP container ==")
    d = archive(tmp, "plain")
    rep = run(zipped(d))
    check("a stored ZIP of the valid archive passes", rep["verdict"] == "PASS", rules(rep))
    rep = run(zipped(archive(tmp, "deflated"), deflate={"spectra_data.parquet"}))
    check("a deflated member -> members_stored", "members_stored" in rules(rep))
    z = zipped(archive(tmp, "twice", lambda a: [a["members"].update({"notes.txt": b"x"}),
                                                 a["files"].update({"notes.txt": {"entity_type": "other", "data_kind": "other"}})]),
               twice={"notes.txt"})
    check("two members of one name -> members_listed", "members_listed" in rules(run(z)))
    z = zipped(archive(tmp, "enc", lambda a: [a["members"].update({"notes.txt": b"x"}),
                                               a["files"].update({"notes.txt": {"entity_type": "other", "data_kind": "other"}})]))
    set_flag(z, "notes.txt", 0x1)
    check("ZIP encryption flag -> zip_member_flags", "zip_member_flags" in rules(run(z)))

    def named(a, name):
        a["members"][name] = b"x"; a["files"][name] = {"entity_type": "other", "data_kind": "other"}
    utf = "résumé.txt"
    z = zipped(archive(tmp, "utf8", lambda a: named(a, utf)), raw_names={utf: utf.encode("utf-8")})
    rep = run(z)
    if sys.version_info >= (3, 11):       # names are read as UTF-8 whether or not the flag is set
        check("UTF-8 member name without the language flag passes", rep["verdict"] == "PASS", rules(rep))
    z = zipped(archive(tmp, "latin1", lambda a: named(a, utf)), raw_names={utf: utf.encode("latin-1")})
    check("a member name that is not UTF-8 -> zip_member_flags", "zip_member_flags" in rules(run(z)))

    print("== a compressed member is inflated, not read as Parquet bytes ==")
    rep = run(zipped(archive(tmp, "large", lambda a: a["files"]["spectra_metadata.parquet"].update(checksum="0" * 128)),
                     deflate={"spectra_data.parquet", "spectra_metadata.parquet"}))
    raised = [f["message"] for f in rep["findings"] if " raised " in f["message"]]
    check("deflated tables: members_stored, the other checks still run, nothing raises",
          set(rules(rep)) == {"members_stored", "member_checksum_sha512"} and not raised, raised or rules(rep))

    print("== --quick ==")
    rep = run(d, quick=True)
    check("the valid archive passes under --quick", rep["verdict"] == "PASS", rules(rep))
    bad = archive(tmp, "sum", lambda a: a["files"]["spectra_data.parquet"].update(checksum="0" * 128))
    check("--quick still rehashes small members", "member_checksum_sha512" in rules(run(bad, quick=True)))
    rep_ = core.Report(core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9")), bad)
    core.p_member_checksum(core.Archive(bad), {"id": "t"}, rep_, {"_quick": True, "quick_max_bytes": 10})
    check("members above quick_max_bytes are counted, not rehashed",
          [f["level"] for f in rep_.findings] == ["info"], rep_.findings)

    print("== encrypted Parquet (container.md, Encryption) ==")
    try:
        import base64, datetime, pyarrow.parquet.encryption as pe
        class Kms(pe.KmsClient):
            def __init__(self, cfg): super().__init__()
            def wrap_key(self, key, master): return base64.b64encode(key)
            def unwrap_key(self, wrapped, master): return base64.b64decode(wrapped)
        factory = pe.CryptoFactory(lambda cfg: Kms(cfg))
        def encrypt(tbl, path, cols):
            if not cols:                          # every leaf, encrypted footer (pyarrow 17 has no uniform_encryption)
                pq.write_table(tbl, path)
                s = pq.ParquetFile(path).schema
                cols = [s.column(i).path for i in range(len(s))]
                plain = False
            else:
                plain = True
            cfg = pe.EncryptionConfiguration(footer_key="k", plaintext_footer=plain, column_keys={"k": cols},
                                             cache_lifetime=datetime.timedelta(minutes=1), data_key_length_bits=128)
            pq.write_table(tbl, path, write_page_index=True,
                           encryption_properties=factory.file_encryption_properties(pe.KmsConnectionConfig(), cfg))
        cases = (("one encrypted signal column, plaintext footer", "spectra_data.parquet", ["point.intensity"]),
                 ("encrypted footer", "spectra_data.parquet", None),
                 ("encrypted metadata column (index)", "spectra_metadata.parquet", ["index"]),
                 ("encrypted metadata column (spectrum_type)", "spectra_metadata.parquet", ["spectrum_type"]))
        for label, member, cols in cases:
            a = mf.base()
            e = os.path.join(tmp, "enc_" + label.split()[1] + str(len(label))); mf.write(a, e)
            encrypt(a["tables"][member], os.path.join(e, member), cols)
            idx = json.load(open(os.path.join(e, "mzpeak_index.json")))
            import hashlib
            for fe in idx["files"]:
                fe["checksum"] = hashlib.sha512(open(os.path.join(e, fe["name"]), "rb").read()).hexdigest()
            json.dump(idx, open(os.path.join(e, "mzpeak_index.json"), "w"))
            for quick in (False, True):
                rep = run(e, quick=quick)
                info = [f["message"] for f in rep["findings"] if f["level"] == "info" and "ncrypted" in f["message"]]
                check(f"{label}{' --quick' if quick else ''}: no error, an info finding",
                      rep["verdict"] == "PASS" and info, rules(rep) + rules(rep, "warning") + info[:1])
    except ImportError:
        print("  (pyarrow built without Parquet encryption: skipped)")

    print("== damaged and ZIP-encrypted members, statistics per column ==")
    z = zipped(archive(tmp, "rot"))
    b = bytearray(open(z, "rb").read()); i = b.find(b"PAR1", b.find(b"spectra_data.parquet")) + 40
    b[i] ^= 0xFF; open(z, "wb").write(bytes(b))                       # one flipped byte inside a stored member
    rep = run(z)
    raised = [f["message"] for f in rep["findings"] if " raised " in f["message"]]
    check("a damaged member -> member_checksum_sha512, nothing raises",
          "member_checksum_sha512" in rules(rep) and not raised, raised or rules(rep))
    z = zipped(archive(tmp, "encidx"))
    set_flag(z, "mzpeak_index.json", 0x1)
    try:
        rep = run(z)
        check("a ZIP-encrypted index -> index_files_present, no engine error", "index_files_present" in rules(rep), rules(rep))
    except Exception as e:
        check("a ZIP-encrypted index -> index_files_present, no engine error", False, e)
    a = mf.base(); st = os.path.join(tmp, "stats"); mf.write(a, st)
    pq.write_table(a["tables"]["spectra_metadata.parquet"], os.path.join(st, "spectra_metadata.parquet"),
                   write_page_index=True, write_statistics=["index"])
    import hashlib
    idx = json.load(open(os.path.join(st, "mzpeak_index.json")))
    for fe in idx["files"]:
        fe["checksum"] = hashlib.sha512(open(os.path.join(st, fe["name"]), "rb").read()).hexdigest()
    json.dump(idx, open(os.path.join(st, "mzpeak_index.json"), "w"))
    check("statistics on one column only -> parquet_page_index", "parquet_page_index" in rules(run(st)))

    print("== a run of three nulls across the read-batch boundary ==")
    a = mf.base()
    mz = [100., None, None, None, 300., 400.] + mf.MZ[6:]          # rows 1-3 null in spectrum 0..1 boundary-free run
    a["tables"]["spectra_data.parquet"] = mf.signal("spectrum", [0] * 6 + [1] * 2 + [2] * 4, mz,
                                                    [5., None, None, None, 3., 2.] + mf.IN[6:], null_marked=True)
    a["tables"]["spectra_metadata.parquet"] = mf.col(a["tables"]["spectra_metadata.parquet"], "number_of_data_points",
                                                     pa.array([6, 2, 4], pa.uint64()))
    a["tables"]["spectra_metadata.parquet"] = a["tables"]["spectra_metadata.parquet"].append_column(
        "polynomial_delta_coordinate_interpolation_parameters", pa.array([[0.0, 1e-6, 0.0]] * 3, pa.large_list(pa.float64())))
    nr = os.path.join(tmp, "nullrun"); mf.write(a, nr)
    old = core.BATCH_SIZE
    try:
        for size in (2, 3, 4, 1000):                                   # the boundary falls inside the run, or none at all
            core.BATCH_SIZE = size
            check(f"batch size {size}: null run found", "signal_arrays_ordered" in rules(run(nr)))
    finally:
        core.BATCH_SIZE = old

    print("== row groups (advisory) ==")
    a = mf.base()
    tbl = a["tables"]["spectra_data.parquet"]
    rg = os.path.join(tmp, "rg"); mf.write(a, rg)
    def rewrite(row_group_size):
        import hashlib
        pq.write_table(tbl, os.path.join(rg, "spectra_data.parquet"), write_page_index=True, row_group_size=row_group_size)
        idx = json.load(open(os.path.join(rg, "mzpeak_index.json")))
        for fe in idx["files"]:
            fe["checksum"] = hashlib.sha512(open(os.path.join(rg, fe["name"]), "rb").read()).hexdigest()
        json.dump(idx, open(os.path.join(rg, "mzpeak_index.json"), "w"))
    rewrite(4)                            # 4 points per spectrum: each spectrum in its own row group
    check("one entity per row group: no advice", "row_groups_fit_entities" not in rules(run(rg), "warning"))
    rewrite(6)                            # spectrum 1 spans two row groups
    rep = run(rg)
    check("an entity across two row groups -> warning, verdict PASS",
          rep["verdict"] == "PASS" and "row_groups_fit_entities" in rules(rep, "warning"), rules(rep, "warning"))
    rep_ = core.Report(core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9")), d)
    core.p_parquet_row_group_health(core.Archive(d), {"id": "t"}, rep_, {"max_bytes": 10})
    check("a single row group above max_bytes -> info (lowercase guidance, no keyword)",
          [f["level"] for f in rep_.findings] == ["info"], rep_.findings)
    prof = core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9"))   # the profile's two rules, each with its own check
    for rid, level in (("row_group_size", "info"), ("row_groups_fit_entities", "warning")):
        rule = next(r for r in prof.rules if r["id"] == rid)
        rep_ = core.Report(prof, rg)                                   # rg: too large at 10 bytes, spectrum 1 split
        core.p_parquet_row_group_health(core.Archive(rg), rule, rep_, {**rule["params"], "max_bytes": 10})
        check(f"profile rule {rid}: exactly one {level} finding, not the other check's",
              [(f["ruleId"], f["level"]) for f in rep_.findings] == [(rid, level)], rep_.findings)

    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
